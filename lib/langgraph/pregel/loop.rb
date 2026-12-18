# frozen_string_literal: true

require "set"
require "time"

module LangGraph
  class Pregel
    # Synchronous Pregel execution loop. Runs supersteps (tick / runner /
    # after_tick) until no more tasks remain, persisting checkpoints and
    # pending writes along the way.
    class PregelLoop
      attr_reader :status, :step, :stop, :checkpoint, :checkpoint_config, :checkpoint_metadata,
                  :checkpoint_pending_writes, :tasks, :channels, :managed, :config, :output,
                  :checkpoint_ns, :updated_channels, :prev_checkpoint_config, :control

      def initialize(input:, emit:, stream_modes:, config:, store:, cache:, checkpointer:,
                     nodes:, specs:, input_keys:, output_keys:, stream_keys:,
                     trigger_to_nodes:, durability:, interrupt_after: [], interrupt_before: [],
                     migrate_checkpoint: nil, retry_policy: [], cache_policy: nil)
        @input = input
        @emit = emit
        @stream_modes = stream_modes.map(&:to_s).to_set
        @config = config
        @store = store
        @cache = cache
        @checkpointer = checkpointer
        @nodes = nodes
        @specs = specs
        @input_keys = input_keys
        @output_keys = output_keys
        @stream_keys = stream_keys
        @trigger_to_nodes = trigger_to_nodes || {}
        @durability = durability
        @interrupt_before = interrupt_before || []
        @interrupt_after = interrupt_after || []
        @migrate_checkpoint = migrate_checkpoint
        @retry_policy = retry_policy || []
        @cache_policy = cache_policy

        @step = 0
        @stop = 0
        @status = "input"
        @tasks = {}
        @output = nil
        @updated_channels = nil
        @checkpoint_pending_writes = []
        @written_task_ids = Set.new
        @is_replaying = false
        @addressed_checkpoint_superseded = false
        @prev_checkpoint_config = nil
        @checkpoint_id_saved = nil
        @dead = false

        conf = @config[Constants::CONF] ||= {}
        @is_nested = conf.key?(Constants::CONFIG_KEY_TASK_ID)
        @has_untracked_channels = @specs.values.any? { |s| s.is_a?(Channels::UntrackedValue) }

        # Subgraph namespace disambiguation counter.
        scratchpad = conf[Constants::CONFIG_KEY_SCRATCHPAD]
        if scratchpad.is_a?(PregelScratchpad)
          cnt = scratchpad.subgraph_counter
          if cnt.positive?
            existing_ns = conf[Constants::CONFIG_KEY_CHECKPOINT_NS].to_s
            @config = ConfigUtil.patch_configurable(
              @config,
              Constants::CONFIG_KEY_CHECKPOINT_NS => [existing_ns, cnt.to_s].join(Constants::NS_SEP)
            )
            conf = @config[Constants::CONF]
          end
        end

        if !@is_nested && conf[Constants::CONFIG_KEY_CHECKPOINT_NS] && !conf[Constants::CONFIG_KEY_CHECKPOINT_NS].to_s.empty?
          @config = ConfigUtil.patch_configurable(
            @config,
            Constants::CONFIG_KEY_CHECKPOINT_NS => "",
            Constants::CONFIG_KEY_CHECKPOINT_ID => nil
          )
          conf = @config[Constants::CONF]
        end

        checkpoint_map = conf[Constants::CONFIG_KEY_CHECKPOINT_MAP]
        if checkpoint_map.is_a?(Hash) && checkpoint_map.key?(conf[Constants::CONFIG_KEY_CHECKPOINT_NS])
          @checkpoint_config = ConfigUtil.patch_configurable(
            @config,
            Constants::CONFIG_KEY_CHECKPOINT_ID => checkpoint_map[conf[Constants::CONFIG_KEY_CHECKPOINT_NS]]
          )
        else
          @checkpoint_config = @config
        end
        thread_id = @checkpoint_config[Constants::CONF][Constants::CONFIG_KEY_THREAD_ID]
        if thread_id && !thread_id.is_a?(String)
          @checkpoint_config = ConfigUtil.patch_configurable(
            @checkpoint_config, Constants::CONFIG_KEY_THREAD_ID => thread_id.to_s
          )
        end
        ns_val = @config[Constants::CONF][Constants::CONFIG_KEY_CHECKPOINT_NS]
        @checkpoint_ns = ns_val && !ns_val.to_s.empty? ? ns_val.to_s.split(Constants::NS_SEP) : []
        @addressed = !!@checkpoint_config[Constants::CONF][Constants::CONFIG_KEY_CHECKPOINT_ID]
        runtime = @config[Constants::CONF][Constants::CONFIG_KEY_RUNTIME]
        @control = runtime.is_a?(Runtime) ? runtime.control : nil
        @get_next_version = lambda do |current, channel = nil|
          if @checkpointer
            @checkpointer.get_next_version(current, channel)
          else
            current.nil? ? 1 : current + 1
          end
        end
        @load_saved = nil
      end

      def config=(cfg)
        @config = cfg
      end

      # Load checkpoint, initialize channels and apply input / resume state.
      def open
        saved = nil
        if @checkpointer
          if @checkpoint_config[Constants::CONF][Constants::CONFIG_KEY_CHECKPOINT_ID]
            saved = @checkpointer.get_tuple(@checkpoint_config)
          else
            saved = @checkpointer.get_tuple(@checkpoint_config)
            @loaded_latest = true
          end
        end
        if saved.nil?
          saved = Checkpoint::CheckpointTuple.new(
            config: @checkpoint_config,
            checkpoint: CheckpointUtil.empty_checkpoint,
            metadata: { step: -2 },
            parent_config: nil,
            pending_writes: []
          )
        elsif @migrate_checkpoint
          @migrate_checkpoint.call(saved.checkpoint)
        end

        saved_config = saved.config || {}
        merged_conf = {}
        merged_conf[Constants::CONFIG_KEY_CHECKPOINT_NS] = ""
        merged_conf.merge!(@checkpoint_config[Constants::CONF] || {})
        merged_conf.merge!(saved_config[Constants::CONF] || {})
        merged_top = @checkpoint_config.merge(saved_config)
        merged_top[Constants::CONF] = merged_conf
        @checkpoint_config = merged_top
        if @checkpoint_config[Constants::CONF][Constants::CONFIG_KEY_THREAD_ID] &&
           !@checkpoint_config[Constants::CONF][Constants::CONFIG_KEY_THREAD_ID].is_a?(String)
          @checkpoint_config = ConfigUtil.patch_configurable(
            @checkpoint_config,
            Constants::CONFIG_KEY_THREAD_ID => @checkpoint_config[Constants::CONF][Constants::CONFIG_KEY_THREAD_ID].to_s
          )
        end

        @prev_checkpoint_config = saved.parent_config
        @checkpoint_id_saved = saved.checkpoint[:id]
        @checkpoint = LangGraph.deep_copy(saved.checkpoint)
        @checkpoint_metadata = saved.metadata || {}
        @checkpoint_pending_writes = (saved.pending_writes || []).map { |tid, k, v| [tid.to_s, k, v] }
        @channels, @managed = CheckpointUtil.channels_from_checkpoint(@specs, @checkpoint)
        @status = "input"
        @step = (@checkpoint_metadata[:step] || -2) + 1
        @stop = @step + (@config[:recursion_limit] || ConfigUtil.default_recursion_limit) + 1
        @checkpoint_previous_versions = (@checkpoint[:channel_versions] || {}).dup
        @written_task_ids = Set.new
        @updated_channels = first(
          input_keys: @input_keys,
          updated_channels: @checkpoint[:updated_channels] && !@checkpoint[:updated_channels].empty? ? Set.new(@checkpoint[:updated_channels]) : nil
        )
        self
      end

      # Handle interrupt suppression and final output on loop exit.
      # Returns true when the error was suppressed (root GraphInterrupt).
      def close(error = nil)
        if @durability == "exit" && @checkpointer &&
           (!@is_nested || !error.nil? || @checkpoint_ns.none? { |part| part.to_s.include?(Constants::NS_END) })
          _put_checkpoint(@checkpoint_metadata, exiting: true)
          _put_pending_writes
        end
        if error.is_a?(GraphInterrupt) && !@is_nested
          if !@tasks.empty? && !@checkpoint_pending_writes.empty? &&
             @tasks.values.any? { |t| !t.writes.empty? }
            updated = Algo.apply_writes(@checkpoint, @channels, @tasks.values, @get_next_version, @trigger_to_nodes)
            output_set = output_key_set
            unless (updated & output_set).empty?
              _emit("values", IO.map_output_values(@output_keys, @tasks.values.flat_map(&:writes), @channels))
            end
          end
          if error.interrupts.nil? || error.interrupts.empty?
            _emit("updates", [{ Constants::INTERRUPT => (error.interrupts || []) }])
          end
          @output = IO.read_channels(@channels, @output_keys)
          return true
        elsif error.nil?
          @output = IO.read_channels(@channels, @output_keys)
        end
        false
      end

      def tick
        if @step > @stop
          @status = "out_of_steps"
          prepare_tasks_and_emit_checkpoint
          return false
        end

        prepare_tasks_and_emit_checkpoint

        if @tasks.empty?
          @status = "done"
          return false
        end

        # Re-apply pending writes to tasks that already finished in this step
        # (on resume from a checkpoint whose superstep was incomplete).
        if !@is_replaying && !@checkpoint_pending_writes.empty?
          reapply_writes_to_succeeded_nodes(@tasks)
        end

        if present_nodes?(@interrupt_before) &&
           !Algo.should_interrupt(@checkpoint, @interrupt_before, @tasks.values).empty?
          @status = "interrupt_before"
          raise GraphInterrupt.new([])
        end

        if @control && @control.drain_requested? &&
           !(@is_nested && (@checkpointer.nil? || @durability == "exit"))
          @status = "draining"
          return false
        end

        _emit("tasks", Debug.map_debug_tasks(@tasks.values))

        @tasks.each_value do |task|
          output_writes(task.id, task.writes, cached: true) unless task.writes.empty?
        end

        true
      end

      def after_tick
        writes = @tasks.values.flat_map(&:writes)
        @updated_channels = Algo.apply_writes(@checkpoint, @channels, @tasks.values, @get_next_version, @trigger_to_nodes)
        output_set = output_key_set
        unless (@updated_channels & output_set).empty?
          _emit("values", IO.map_output_values(@output_keys, writes, @channels))
        end
        @checkpoint_pending_writes.clear
        @is_replaying = false
        _put_checkpoint({ source: "loop" })
        if present_nodes?(@interrupt_after) &&
           !Algo.should_interrupt(@checkpoint, @interrupt_after, @tasks.values).empty?
          @status = "interrupt_after"
          prepare_tasks_and_emit_checkpoint
          raise GraphInterrupt.new([])
        end
        @config[Constants::CONF].delete(Constants::CONFIG_KEY_RESUMING)
      end

      def put_writes(task_id, writes, cached: false)
        return if writes.nil? || writes.empty?

        @written_task_ids.add(task_id)
        if writes.all? { |w| Constants::WRITES_IDX_MAP.key?(w[0]) }
          dedup = {}
          writes.each { |w| dedup[w[0]] = w }
          writes = dedup.values
        end

        if task_id == Constants::NULL_TASK_ID
          @checkpoint_pending_writes = @checkpoint_pending_writes.reject do |w|
            w[0] == task_id && Constants::WRITES_IDX_MAP.key?(w[1])
          end
          writes = writes.sort_by { |w| Constants::WRITES_IDX_MAP.key?(w[0]) ? 1 : 0 }
          writes_to_save = @checkpoint_pending_writes.select { |w| w[0] == task_id }.map { |w| w[1..] } + writes
        else
          @checkpoint_pending_writes = @checkpoint_pending_writes.reject { |w| w[0] == task_id }
          writes_to_save = writes
        end

        if @has_untracked_channels
          writes_to_save = writes_to_save.filter_map do |c, v|
            next if @specs[c].is_a?(Channels::UntrackedValue)

            if c == Constants::TASKS && v.is_a?(Send)
              [c, sanitize_untracked_values_in_send(v)]
            else
              [c, v]
            end
          end
        end

        @checkpoint_pending_writes.concat(writes.map { |c, v| [task_id, c, v] })

        if @durability != "exit" && @checkpointer
          cfg = ConfigUtil.patch_configurable(
            @checkpoint_config,
            Constants::CONFIG_KEY_CHECKPOINT_NS => @config[Constants::CONF][Constants::CONFIG_KEY_CHECKPOINT_NS] || "",
            Constants::CONFIG_KEY_CHECKPOINT_ID => @checkpoint[:id]
          )
          task = @tasks[task_id]
          @checkpointer.put_writes(
            cfg, writes_to_save, task_id,
            task_path: task ? Algo.task_path_str(task.path) : ""
          )
        end

        output_writes(task_id, writes, cached: cached)

        if !cached && @cache && !writes.empty?
          task = @tasks[task_id]
          if task && task.cache_key && cacheable?(writes)
            @cache.set({ [task.cache_key.ns, task.cache_key.key] => [task.writes.dup, task.cache_key.ttl] })
          end
        end
      end

      def _put_pending_writes
        return if @checkpointer.nil? || @checkpoint_pending_writes.empty?

        cfg = ConfigUtil.patch_configurable(
          @checkpoint_config,
          Constants::CONFIG_KEY_CHECKPOINT_NS => @config[Constants::CONF][Constants::CONFIG_KEY_CHECKPOINT_NS] || "",
          Constants::CONFIG_KEY_CHECKPOINT_ID => @checkpoint[:id]
        )
        by_task = Hash.new { |h, k| h[k] = [] }
        @checkpoint_pending_writes.each do |task_id, channel, value|
          next unless @written_task_ids.include?(task_id)

          by_task[task_id] << [channel, value]
        end
        by_task.each do |task_id, writes|
          task = @tasks[task_id]
          @checkpointer.put_writes(
            cfg, writes, task_id,
            task_path: task ? Algo.task_path_str(task.path) : ""
          )
        end
      end

      def accept_push(task, write_idx, call = nil)
        cid_bytes = Algo.checkpoint_id_bytes(@checkpoint)
        null_version = Algo.checkpoint_null_version(@checkpoint)
        pushed = Algo.prepare_single_task(
          [Constants::PUSH, task.path, write_idx, task.id, call], nil,
          checkpoint: @checkpoint, checkpoint_id_bytes: cid_bytes,
          checkpoint_null_version: null_version, pending_writes: @checkpoint_pending_writes,
          processes: @nodes, channels: @channels, managed: @managed, config: task.config,
          step: @step, stop: @stop, for_execution: true, store: @store,
          checkpointer: @checkpointer, retry_policy: @retry_policy, cache_policy: @cache_policy
        )
        return nil unless pushed

        _emit("tasks", Debug.map_debug_tasks([pushed]))
        @tasks[pushed.id] = pushed
        match_cached_writes.each { |t| put_writes(t.id, t.writes, cached: true) }
        pushed
      end

      def schedule_error_handler(failed_task, error)
        handler_node = @nodes[failed_task.name]&.error_handler_node
        return nil unless handler_node

        handler_task = Algo.prepare_node_error_handler_task(
          failed_task,
          handler_node_name: handler_node, failed_error: error,
          checkpoint: @checkpoint, pending_writes: @checkpoint_pending_writes,
          processes: @nodes, channels: @channels, managed: @managed,
          config: failed_task.config, step: @step, stop: @stop, store: @store,
          checkpointer: @checkpointer, retry_policy: @retry_policy, cache_policy: @cache_policy
        )
        return nil if handler_task.nil?

        @tasks[handler_task.id] = handler_task
        match_cached_writes.each { |t| put_writes(t.id, t.writes, cached: true) }
        handler_task
      end

      def match_cached_writes
        return [] if @cache.nil?

        cached = {}
        @tasks.each_value do |t|
          next unless t.cache_key && t.writes.empty?

          cached[[t.cache_key.ns, t.cache_key.key]] = t
        end
        return [] if cached.empty?

        matched = []
        @cache.get(cached.keys).each do |key, values|
          task = cached[key]
          next unless task

          writes_value = values.is_a?(Array) && values.size == 2 && values[0].is_a?(Array) ? values[0] : values
          task.writes.concat(writes_value)
          matched << task
        end
        matched
      end

      private

      def present_nodes?(nodes)
        nodes == ALL || nodes == "*" || (nodes.is_a?(Array) && !nodes.empty?)
      end

      def output_key_set
        if @output_keys.is_a?(Symbol) || @output_keys.is_a?(String)
          [@output_keys.to_sym]
        else
          Array(@output_keys).map(&:to_sym)
        end
      end

      def cacheable?(writes)
        writes.none? { |c, _| c == Constants::INTERRUPT || c == Constants::ERROR }
      end

      def sanitize_untracked_values_in_send(packet)
        return packet unless packet.arg.is_a?(Hash)

        sanitized = packet.arg.reject do |k, _|
          key = k.respond_to?(:to_sym) ? k.to_sym : k
          @specs[key].is_a?(Channels::UntrackedValue)
        end
        Send.new(packet.node, sanitized, timeout: packet.timeout)
      end

      def pending_interrupts
        TaskStatusReader.read_task_statuses(@checkpoint_pending_writes).values.flat_map(&:pending_interrupts).map(&:id).to_set
      end

      def reapply_writes_to_succeeded_nodes(tasks)
        writes = @checkpoint_pending_writes.select { |w| tasks.key?(w[0]) }
        TaskStatusReader.read_task_statuses(writes).each do |tid, status|
          next unless tasks.key?(tid)

          tasks[tid].writes.concat(status.output)
          @reapplied_task_ids.add(tid) if @reapplied_task_ids
        end
      end

      def prepare_tasks_and_emit_checkpoint
        @tasks = Algo.prepare_next_tasks(
          checkpoint: @checkpoint, pending_writes: @checkpoint_pending_writes,
          processes: @nodes, channels: @channels, managed: @managed, config: @config,
          step: @step, stop: @stop, for_execution: true, store: @store,
          checkpointer: @checkpointer, trigger_to_nodes: @trigger_to_nodes,
          updated_channels: @updated_channels, retry_policy: @retry_policy,
          cache_policy: @cache_policy
        )
        if @checkpointer && (@stream_modes.include?("checkpoints") || @stream_modes.include?("debug"))
          cfg = ConfigUtil.patch_configurable(
            @checkpoint_config,
            Constants::CONFIG_KEY_CHECKPOINT_ID => @checkpoint[:id]
          )
          payloads = Debug.map_debug_checkpoint(
            cfg, @channels, @stream_keys, @checkpoint_metadata, @tasks.values,
            @checkpoint_pending_writes, @prev_checkpoint_config, @output_keys
          )
          _emit("checkpoints", payloads)
        end
      end

      def first(input_keys:, updated_channels:)
        configurable = @config[Constants::CONF] ||= {}
        input_is_command = @input.is_a?(Command)
        resuming_flag =
          if configurable.key?(Constants::CONFIG_KEY_RESUMING)
            !!configurable[Constants::CONFIG_KEY_RESUMING]
          else
            @input.nil? || input_is_command ||
              (!@is_nested && @config[:metadata].is_a?(Hash) &&
                @config[:metadata][:run_id] &&
                @config[:metadata][:run_id] == @checkpoint_metadata[:run_id])
          end
        is_resuming = !(@checkpoint[:channel_versions] || {}).empty? && resuming_flag

        is_time_traveling = @addressed && !(
          (input_is_command && !@input.resume.nil?) ||
          configurable[Constants::CONFIG_KEY_RESUMING] == true
        )
        @is_replaying = is_time_traveling || @addressed_checkpoint_superseded
        if is_time_traveling
          @checkpoint_pending_writes = @checkpoint_pending_writes.reject { |w| w[1] == Constants::RESUME }
        end

        resume_is_map = false
        if input_is_command
          resume = @input.resume
          unless resume.nil?
            raise RuntimeError, "Cannot use Command(resume=...) without checkpointer" unless @checkpointer

            strict = !!configurable[Constants::CONFIG_KEY_STRICT_RESUME] && !@is_nested
            if resume.is_a?(Hash) && !resume.empty? &&
               resume.keys.all? { |k| k.to_s.match?(/\A[0-9a-f]{32}\z/) }
              resume_is_map = true
              resume_map = resume.transform_keys(&:to_s)
              if strict
                pending = pending_interrupts
                if resume_map.empty?
                  raise UnknownInterruptError.new("The resume map names no interrupt",
                                                  reason: "empty_map", pending_ids: pending.to_a.sort)
                end
                unknown = (resume_map.keys.to_set - pending).to_a.sort
                unless unknown.empty?
                  raise UnknownInterruptError.new(
                    "Unknown or already-consumed interrupt: #{unknown[0]}",
                    reason: "not_pending", interrupt_ids: unknown, pending_ids: pending.to_a.sort
                  )
                end
              end
              @config = ConfigUtil.patch_configurable(@config, Constants::CONFIG_KEY_RESUME_MAP => resume_map)
            else
              pending = pending_interrupts
              if pending.size > 1
                message = "When there are multiple pending interrupts, you must specify the interrupt id when resuming. " \
                          "Docs: https://docs.langchain.com/oss/python/langgraph/interrupts#handling-multiple-interrupts."
                raise UnknownInterruptError.new(message, reason: "ambiguous", pending_ids: pending.to_a.sort) if strict

                raise RuntimeError, message
              end
            end
          end
          writes = Hash.new { |h, k| h[k] = [] }
          IO.map_command(@input).each do |tid, c, v|
            next if c == Constants::RESUME && resume_is_map

            writes[tid] << [c, v]
          end
          raise EmptyInputError, "Received empty Command input" if writes.empty? && !resume_is_map

          writes.each { |tid, ws| put_writes(tid, ws) }
        end

        null_writes = @checkpoint_pending_writes.select { |w| w[0] == Constants::NULL_TASK_ID }.map { |w| w[1..] }
        unless null_writes.empty?
          null_updated = Algo.apply_writes(
            @checkpoint, @channels,
            [PregelTaskWrites.new(path: [], name: Constants::INPUT, writes: null_writes, triggers: [])],
            @get_next_version, @trigger_to_nodes
          )
          updated_channels&.merge(null_updated)
        end

        if is_resuming
          @checkpoint[:versions_seen] ||= {}
          @checkpoint[:versions_seen][Constants::INTERRUPT] ||= {}
          @channels.each_key do |k|
            next unless @checkpoint[:channel_versions]&.key?(k)

            @checkpoint[:versions_seen][Constants::INTERRUPT][k] = @checkpoint[:channel_versions][k]
          end
          _emit("values", IO.map_output_values(@output_keys, true, @channels))
        elsif !(input_writes = IO.map_input(input_keys, @input)).empty?
          discard_tasks = Algo.prepare_next_tasks(
            checkpoint: @checkpoint, pending_writes: @checkpoint_pending_writes,
            processes: @nodes, channels: @channels, managed: @managed, config: @config,
            step: @step, stop: @stop, for_execution: true, store: nil,
            checkpointer: nil, updated_channels: updated_channels
          )
          updated_channels = Algo.apply_writes(
            @checkpoint, @channels,
            discard_tasks.values + [PregelTaskWrites.new(path: [], name: Constants::INPUT, writes: input_writes, triggers: [])],
            @get_next_version, @trigger_to_nodes
          )
          @updated_channels = updated_channels
          _put_checkpoint({ source: "input" })
        elsif !configurable.key?(Constants::CONFIG_KEY_RESUMING)
          raise EmptyInputError, "Received no input for #{input_keys.inspect}"
        end

        if !@is_nested
          @config = ConfigUtil.patch_configurable(@config, Constants::CONFIG_KEY_RESUMING => is_resuming)
        end

        @status = "pending"
        updated_channels
      end

      def _put_checkpoint(metadata, exiting: false)
        return if exiting && @checkpoint[:id] == @checkpoint_id_saved

        unless exiting
          metadata = metadata.dup
          metadata[:step] = @step
          metadata[:parents] = @config[Constants::CONF][Constants::CONFIG_KEY_CHECKPOINT_MAP] || {}
          @checkpoint_metadata = metadata
        end

        do_checkpoint = !@checkpointer.nil? && (exiting || @durability != "exit")
        @checkpoint = CheckpointUtil.create_checkpoint(
          @checkpoint,
          do_checkpoint ? @channels : nil,
          @step,
          id: exiting ? @checkpoint[:id] : nil,
          updated_channels: @updated_channels,
          get_next_version: do_checkpoint ? @get_next_version : nil,
          trigger_to_nodes: @trigger_to_nodes
        )

        if do_checkpoint
          if @checkpoint_config[Constants::CONF][Constants::CONFIG_KEY_CHECKPOINT_ID]
            @prev_checkpoint_config = @checkpoint_config
          end
          @checkpoint_config = ConfigUtil.patch_configurable(
            @checkpoint_config,
            Constants::CONFIG_KEY_CHECKPOINT_NS => @config[Constants::CONF][Constants::CONFIG_KEY_CHECKPOINT_NS] || ""
          )
          new_versions = CheckpointUtil.get_new_channel_versions(
            @checkpoint_previous_versions, @checkpoint[:channel_versions]
          )
          @checkpoint_previous_versions = @checkpoint[:channel_versions].dup
          @checkpointer.put(
            @checkpoint_config,
            CheckpointUtil.copy_checkpoint(@checkpoint),
            LangGraph.deep_copy(@checkpoint_metadata),
            new_versions
          )
          @checkpoint_config = ConfigUtil.patch_configurable(
            @checkpoint_config,
            Constants::CONFIG_KEY_CHECKPOINT_ID => @checkpoint[:id]
          )
        end

        @step += 1 unless exiting
      end

      def _emit(mode, payloads)
        return if @emit.nil?

        mode = mode.to_s
        debug_remap = %w[checkpoints tasks].include?(mode) && @stream_modes.include?("debug")
        return unless @stream_modes.include?(mode) || debug_remap

        ns = @checkpoint_ns.join(Constants::NS_SEP)
        Array(payloads).each do |v|
          @emit.call(ns, mode, v) if @stream_modes.include?(mode)
          next unless debug_remap

          type =
            if mode == "checkpoints"
              "checkpoint"
            elsif v.is_a?(Hash) && v.key?(:result)
              "task_result"
            else
              "task"
            end
          step = mode == "checkpoints" ? @step - 1 : @step
          @emit.call(ns, "debug", {
            step: step,
            timestamp: Time.now.utc.iso8601(6),
            type: type,
            payload: v
          })
        end
      end

      def output_writes(task_id, writes, cached: false)
        task = @tasks[task_id]
        return if task.nil?
        return if task.config && (task.config[:tags] || []).include?(Constants::TAG_HIDDEN)
        return if writes.nil? || writes.empty?

        first_chan = writes[0][0]
        if first_chan == Constants::INTERRUPT
          return if task.path[0] == Constants::PUSH && task.path[-1] == true

          ints = writes.select { |w| w[0] == Constants::INTERRUPT }.flat_map do |w|
            w[1].is_a?(Array) ? w[1] : [w[1]]
          end
          interrupts = [{ Constants::INTERRUPT => ints }]
          _emit("updates", interrupts) if @stream_modes.include?("updates")
          if @stream_modes.include?("values")
            current_values = IO.read_channels(@channels, @output_keys)
            if current_values.is_a?(Hash)
              current_values[Constants::INTERRUPT] = ints
              _emit("values", [current_values])
            else
              _emit("values", interrupts)
            end
          end
        elsif first_chan != Constants::ERROR
          _emit("updates", IO.map_output_updates(@output_keys, [[task, writes]], cached: cached))
        end
        unless cached
          _emit("tasks", [Debug.map_debug_task_results(task, writes, @stream_keys)])
        end
      end
    end
  end
end
