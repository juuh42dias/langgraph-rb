# frozen_string_literal: true

require "set"

module LangGraph
  class Pregel
    PUSH_TRIGGER = [Constants::PUSH].freeze

    # Simplest WritesProtocol implementation, for writes that don't originate
    # from a runnable task (graph input, update_state, etc.).
    PregelTaskWrites = Struct.new(:path, :name, :writes, :triggers, keyword_init: true)

    # A pending functional-API task call.
    Call = Struct.new(:func, :input, :retry_policy, :cache_policy, :timeout, keyword_init: true)

    module Algo
      module_function

      def task_path_str(tup)
        if tup.is_a?(Array)
          "~#{tup.map { |x| task_path_str(x) }.join(', ')}"
        elsif tup.is_a?(Integer)
          format("%010d", tup)
        else
          tup.to_s
        end
      end

      def checkpoint_id_bytes(checkpoint)
        [checkpoint[:id].to_s.delete("-")].pack("H*")
      end

      def task_id_for(namespace_bytes, *parts)
        data = namespace_bytes.b + parts.map { |p| p.to_s.b }.join
        LangGraph.digest128(data)
      end

      def checkpoint_null_version(checkpoint)
        versions = checkpoint[:channel_versions] || {}
        return nil if versions.empty?

        value = versions.values.first
        case value
        when Integer then 0
        when Float then 0.0
        when String then ""
        else 0
        end
      end

      def callable_identifier(callable)
        if callable.is_a?(Proc)
          loc = callable.source_location
          loc ? "proc:#{loc.join(':')}" : "proc:#{callable.object_id}"
        elsif callable.respond_to?(:name) && callable.name
          "callable:#{callable.name}"
        else
          "callable:#{callable.class.name}"
        end
      end

      # Check if the graph should be interrupted based on current state.
      def should_interrupt(checkpoint, interrupt_nodes, tasks)
        versions = checkpoint[:channel_versions] || {}
        return [] if versions.empty?

        seen = (checkpoint[:versions_seen] || {})[Constants::INTERRUPT] || {}
        value = versions.values.first
        null_version = value.is_a?(Integer) ? 0 : (value.is_a?(String) ? "" : 0)
        any_updates = versions.any? { |chan, version| version > (seen[chan] || null_version) }
        return [] unless any_updates

        nodes = interrupt_nodes == ALL || interrupt_nodes == "*" ? ALL : Array(interrupt_nodes).map { |n| LangGraph.name_to_sym(n) }
        tasks.select do |task|
          tags = (task.config && task.config[:tags]) || []
          if nodes == ALL
            !tags.include?(Constants::TAG_HIDDEN)
          else
            nodes.include?(task.name)
          end
        end
      end

      # Read current state as seen by a node (applying its own writes if fresh).
      def local_read(scratchpad, channels, managed, task, select, fresh = false)
        updated = Hash.new { |h, k| h[k] = [] }
        managed_keys = []
        if select.is_a?(Symbol) || select.is_a?(String)
          sel = select.to_sym
          task.writes.each { |c, v| updated[c] << v if c == sel }
        else
          sel = Array(select).map(&:to_sym)
          managed_keys = sel.select { |k| managed.key?(k) }
          sel = sel - managed_keys
          task.writes.each { |c, v| updated[c] << v if sel.include?(c) }
        end
        values =
          if fresh
            local_channels = {}
            channels.each do |k, ch|
              cc = ch.copy
              cc.update(updated[k])
              local_channels[k] = cc
            end
            IO.read_channels(local_channels, sel)
          else
            IO.read_channels(channels, sel)
          end
        if !managed_keys.empty?
          values = {} unless values.is_a?(Hash)
          managed_keys.each { |k| values[k] = managed[k].get(scratchpad) }
        end
        values
      end

      # Apply writes from a set of tasks to the checkpoint and channels.
      # Returns the set of channel names that were updated.
      def apply_writes(checkpoint, channels, tasks, get_next_version, trigger_to_nodes)
        tasks = tasks.to_a.sort_by { |t| task_path_str(t.path) }
        bump_step = tasks.any? { |t| !t.triggers.nil? && !t.triggers.empty? }
        checkpoint[:versions_seen] ||= {}
        channel_versions = (checkpoint[:channel_versions] ||= {})

        # update seen versions
        tasks.each do |task|
          seen = (checkpoint[:versions_seen][task.name] ||= {})
          (task.triggers || []).each do |chan|
            seen[chan] = channel_versions[chan] if channel_versions.key?(chan)
          end
        end

        # find the highest version of all channels
        next_version =
          if get_next_version
            maxv = channel_versions.empty? ? nil : channel_versions.values.max
            get_next_version.call(maxv, nil)
          end

        # consume all channels that were read
        consumed = Set.new
        tasks.each do |task|
          (task.triggers || []).each do |chan|
            consumed.add(chan) unless Constants::RESERVED.include?(chan) || !channels.key?(chan)
          end
        end
        consumed.each do |chan|
          if channels[chan].consume && next_version
            channel_versions[chan] = next_version
          end
        end

        # group writes by channel
        pending = Hash.new { |h, k| h[k] = [] }
        skip_channels = [
          Constants::NO_WRITES, Constants::PUSH, Constants::RESUME, Constants::INTERRUPT,
          Constants::RETURN, Constants::ERROR, Constants::ERROR_SOURCE_NODE
        ]
        tasks.each do |task|
          task.writes.each do |chan, val|
            next if skip_channels.include?(chan)

            if channels.key?(chan)
              pending[chan] << val
            else
              LangGraph.logger.warn(
                "Task #{task.name} with path #{task.path.inspect} wrote to unknown channel #{chan}, ignoring it."
              )
            end
          end
        end

        # apply writes to channels
        updated_channels = Set.new
        pending.each do |chan, vals|
          next unless channels.key?(chan)

          if channels[chan].update(vals) && next_version
            channel_versions[chan] = next_version
            updated_channels.add(chan) if channels[chan].is_available?
          end
        end

        # notify channels that weren't updated in this step of a new step
        if bump_step
          channels.each do |chan, ch|
            next unless ch.is_available? && !updated_channels.include?(chan)

            if ch.update([]) && next_version
              channel_versions[chan] = next_version
              updated_channels.add(chan) if ch.is_available?
            end
          end
        end

        # if this is (tentatively) the last superstep, notify all channels of finish
        if bump_step && (updated_channels & trigger_to_nodes.keys).empty?
          channels.each do |chan, ch|
            if ch.finish && next_version
              channel_versions[chan] = next_version
              updated_channels.add(chan) if ch.is_available?
            end
          end
        end

        updated_channels
      end

      # Prepare tasks for the next Pregel step.
      # Returns a Hash of task_id => PregelExecutableTask (or PregelTask when for_execution is false).
      def prepare_next_tasks(checkpoint:, pending_writes:, processes:, channels:, managed:, config:,
                             step:, stop:, for_execution:, store: nil, checkpointer: nil,
                             trigger_to_nodes: nil, updated_channels: nil,
                             retry_policy: nil, cache_policy: nil)
        input_cache = {}
        cid_bytes = checkpoint_id_bytes(checkpoint)
        null_version = checkpoint_null_version(checkpoint)
        tasks = []

        tasks_channel = channels[Constants::TASKS]
        if tasks_channel && tasks_channel.is_available?
          tasks_channel.get.each_with_index do |_packet, idx|
            task = prepare_single_task(
              [Constants::PUSH, idx], nil,
              checkpoint: checkpoint, checkpoint_id_bytes: cid_bytes,
              checkpoint_null_version: null_version, pending_writes: pending_writes,
              processes: processes, channels: channels, managed: managed, config: config,
              step: step, stop: stop, for_execution: for_execution, store: store,
              checkpointer: checkpointer, input_cache: input_cache,
              cache_policy: cache_policy, retry_policy: retry_policy
            )
            tasks << task if task
          end
        end

        candidate_nodes =
          if updated_channels && !updated_channels.empty? && trigger_to_nodes && !trigger_to_nodes.empty?
            triggered = Set.new
            updated_channels.each do |channel|
              (trigger_to_nodes[channel] || []).each { |n| triggered.add(n) }
            end
            triggered.to_a.sort_by(&:to_s)
          elsif (checkpoint[:channel_versions] || {}).empty?
            []
          else
            processes.keys
          end

        candidate_nodes.each do |name|
          task = prepare_single_task(
            [Constants::PULL, name], nil,
            checkpoint: checkpoint, checkpoint_id_bytes: cid_bytes,
            checkpoint_null_version: null_version, pending_writes: pending_writes,
            processes: processes, channels: channels, managed: managed, config: config,
            step: step, stop: stop, for_execution: for_execution, store: store,
            checkpointer: checkpointer, input_cache: input_cache,
            cache_policy: cache_policy, retry_policy: retry_policy
          )
          tasks << task if task
        end

        tasks.each_with_object({}) { |t, h| h[t.id] = t }
      end

      def triggers?(channels, versions, seen, null_version, proc)
        if seen.nil?
          proc.triggers.any? { |chan| channels[chan].is_available? }
        else
          proc.triggers.any? do |chan|
            channels[chan].is_available? &&
              (versions[chan] || null_version) > (seen[chan] || null_version)
          end
        end
      end

      def build_scratchpad(parent_scratchpad, pending_writes, task_id, task_checkpoint_ns,
                           resume_map, step, stop)
        null_resume_write = nil
        task_resume_write = []
        if pending_writes && !pending_writes.empty?
          null_resume_write = pending_writes.find do |w|
            w[0] == Constants::NULL_TASK_ID && w[1] == Constants::RESUME
          end
          found = pending_writes.find { |w| w[0] == task_id && w[1] == Constants::RESUME }
          if found
            val = found[2]
            task_resume_write = val.is_a?(Array) ? val.dup : [val]
          end
          if resume_map && !resume_map.empty?
            next_id = LangGraph.interrupt_id(task_checkpoint_ns, task_resume_write.size)
            first_id = LangGraph.interrupt_id(task_checkpoint_ns, 0)
            if resume_map.key?(next_id)
              task_resume_write << resume_map[next_id]
            elsif resume_map.key?(first_id)
              task_resume_write << resume_map[first_id]
            end
          end
        end

        get_null_resume = lambda do |consume = false|
          if null_resume_write.nil?
            parent_scratchpad ? parent_scratchpad.get_null_resume(consume) : nil
          elsif consume
            removed = pending_writes.reject! { |w| w.equal?(null_resume_write) }
            removed ? null_resume_write[2] : nil
          else
            null_resume_write[2]
          end
        end

        PregelScratchpad.new(
          step: step, stop: stop,
          call_counter: AtomicCounter.new,
          interrupt_counter: AtomicCounter.new,
          resume: task_resume_write,
          get_null_resume: get_null_resume,
          subgraph_counter: AtomicCounter.new
        )
      end

      def proc_input(proc, managed, channels, for_execution:, scratchpad:, input_cache:)
        cache_key = proc.input_cache_key
        if input_cache && input_cache.key?(cache_key)
          cached = input_cache[cache_key]
          return cached.is_a?(Hash) ? cached.dup : cached
        end

        if proc.channels.is_a?(Array)
          val = {}
          proc.channels.each do |chan|
            chan = chan.to_sym
            if channels.key?(chan)
              val[chan] = channels[chan].get if channels[chan].is_available?
            elsif managed.key?(chan)
              val[chan] = managed[chan].get(scratchpad)
            end
          end
        elsif proc.channels.is_a?(Symbol) || proc.channels.is_a?(String)
          chan = proc.channels.to_sym
          return MISSING unless channels.key?(chan)
          return MISSING unless channels[chan].is_available?

          val = channels[chan].get
        else
          raise RuntimeError, "Invalid channels type, expected array or symbol, got #{proc.channels.inspect}"
        end

        val = proc.mapper.call(val) if for_execution && proc.mapper
        input_cache[cache_key] = val if input_cache
        val
      end

      # Prepare a single task for the next Pregel step.
      def prepare_single_task(task_path, task_id_checksum, checkpoint:, checkpoint_id_bytes:,
                               checkpoint_null_version:, pending_writes:, processes:, channels:,
                               managed:, config:, step:, stop:, for_execution:, store: nil,
                               checkpointer: nil, input_cache: nil, cache_policy: nil,
                               retry_policy: nil)
        configurable = config[Constants::CONF] || {}
        parent_ns = configurable[Constants::CONFIG_KEY_CHECKPOINT_NS] || ""
        parent_ns = parent_ns.to_s

        if task_path[0] == Constants::PUSH
          last = task_path[-1]
          if last.is_a?(Call)
            return prepare_push_task_functional(
              task_path, task_id_checksum, checkpoint: checkpoint,
              checkpoint_id_bytes: checkpoint_id_bytes, pending_writes: pending_writes,
              channels: channels, managed: managed, config: config, step: step, stop: stop,
              for_execution: for_execution, store: store, checkpointer: checkpointer,
              cache_policy: cache_policy, retry_policy: retry_policy, parent_ns: parent_ns
            )
          end
          return prepare_push_task_send(
            task_path, task_id_checksum, checkpoint: checkpoint,
            checkpoint_id_bytes: checkpoint_id_bytes, pending_writes: pending_writes,
            processes: processes, channels: channels, managed: managed, config: config,
            step: step, stop: stop, for_execution: for_execution, store: store,
            checkpointer: checkpointer, cache_policy: cache_policy,
            retry_policy: retry_policy, parent_ns: parent_ns
          )
        elsif task_path[0] == Constants::PULL
          name = task_path[1]
          return nil unless processes.key?(name)

          proc = processes[name]
          return nil if checkpoint_null_version.nil?
          return nil unless triggers?(channels, checkpoint[:channel_versions], checkpoint[:versions_seen][name], checkpoint_null_version, proc)

          triggers = proc.triggers.sort_by(&:to_s)
          checkpoint_ns = parent_ns.empty? ? name.to_s : "#{parent_ns}#{Constants::NS_SEP}#{name}"
          task_id = task_id_for(checkpoint_id_bytes, checkpoint_ns, step.to_s, name.to_s, Constants::PULL, *triggers)
          if task_id_checksum && task_id != task_id_checksum
            raise "Task ID mismatch: #{task_id} != #{task_id_checksum}"
          end

          task_checkpoint_ns = "#{checkpoint_ns}#{Constants::NS_END}#{task_id}"
          scratchpad = build_scratchpad(
            configurable[Constants::CONFIG_KEY_SCRATCHPAD], pending_writes, task_id,
            task_checkpoint_ns, configurable[Constants::CONFIG_KEY_RESUME_MAP], step, stop
          )
          val = proc_input(proc, managed, channels, for_execution: for_execution,
                                                 input_cache: input_cache, scratchpad: scratchpad)
          return nil if val.equal?(MISSING)

          metadata = {
            langgraph_step: step,
            langgraph_node: name,
            langgraph_triggers: triggers,
            langgraph_path: task_path[0, 3],
            langgraph_checkpoint_ns: task_checkpoint_ns
          }
          return PregelTask.new(task_id, name, task_path[0, 3]) unless for_execution

          node = proc.node
          return nil if node.nil?

          metadata.merge!(proc.metadata) if proc.metadata
          writes = []
          effective_cache_policy = proc.cache_policy || cache_policy
          cache_key = build_cache_key(effective_cache_policy, val, proc, name)
          task_config, runtime = build_task_config(
            config: config, configurable: configurable, parent_ns: parent_ns,
            checkpoint: checkpoint, task_id: task_id, task_checkpoint_ns: task_checkpoint_ns,
            step: step, stop: stop, name: name, metadata: metadata, tags: proc.tags,
            writes: writes, scratchpad: scratchpad, channels: channels, managed: managed,
            task_path: task_path, triggers: triggers, checkpointer: checkpointer, store: store
          )
          PregelExecutableTask.new(
            name: name, input: val, proc: proc, writes: writes, config: task_config,
            triggers: triggers,
            retry_policy: proc.retry_policy || retry_policy || [],
            cache_key: cache_key, id: task_id, path: task_path[0, 3],
            writers: proc.flat_writers, subgraphs: proc.subgraphs, timeout: proc.timeout
          )
        end
      end

      def build_cache_key(policy, args_val, proc, name)
        return nil unless policy

        args_key = policy.key(args_val)
        CacheKey.new(
          ns: [Constants::CACHE_NS_WRITES, callable_identifier(proc.bound), name],
          key: LangGraph.digest128(args_key.is_a?(String) ? args_key : args_key.to_s),
          ttl: policy.ttl
        )
      end

      # Shared task config assembly for PULL and PUSH(Send) tasks.
      def build_task_config(config:, configurable:, parent_ns:, checkpoint:, task_id:,
                            task_checkpoint_ns:, step:, stop:, name:, metadata:, tags:,
                            writes:, scratchpad:, channels:, managed:, task_path:, triggers:,
                            checkpointer:, store:, read_state: nil)
        send_fn = lambda do |tuples|
          tuples.each { |tuple| writes << tuple }
        end
        task_path_obj = PregelTaskWrites.new(
          path: task_path[0, 3], name: name, writes: writes, triggers: triggers
        )
        read_fn = lambda do |select, fresh = false|
          local_read(scratchpad, channels, managed, task_path_obj, select, fresh)
        end
        additional = { metadata: metadata, tags: tags }
        patched = ConfigUtil.merge_configs(config, additional)
        checkpoint_map = (configurable[Constants::CONFIG_KEY_CHECKPOINT_MAP] || {}).merge(
          parent_ns => checkpoint[:id]
        )
        patched = ConfigUtil.patch_config(
          patched, run_name: name
        )
        patched = ConfigUtil.patch_configurable(
          patched,
          Constants::CONFIG_KEY_TASK_ID => task_id,
          Constants::CONFIG_KEY_SEND => send_fn,
          Constants::CONFIG_KEY_READ => read_fn,
          Constants::CONFIG_KEY_READ_STATE => read_state,
          Constants::CONFIG_KEY_CHECKPOINTER => checkpointer || configurable[Constants::CONFIG_KEY_CHECKPOINTER],
          Constants::CONFIG_KEY_CHECKPOINT_MAP => checkpoint_map,
          Constants::CONFIG_KEY_CHECKPOINT_ID => nil,
          Constants::CONFIG_KEY_CHECKPOINT_NS => task_checkpoint_ns,
          Constants::CONFIG_KEY_SCRATCHPAD => scratchpad
        )
        rid = config[:run_id]
        runtime = (configurable[Constants::CONFIG_KEY_RUNTIME] || DEFAULT_RUNTIME).override(
          previous: (checkpoint[:channel_values] || {})[Constants::PREVIOUS],
          store: store,
          execution_info: ExecutionInfo.new(
            checkpoint_id: checkpoint[:id],
            checkpoint_ns: task_checkpoint_ns,
            task_id: task_id,
            thread_id: configurable[Constants::CONFIG_KEY_THREAD_ID],
            run_id: rid ? rid.to_s : nil
          ),
          config: patched
        )
        patched = ConfigUtil.patch_configurable(
          patched, Constants::CONFIG_KEY_RUNTIME => runtime
        )
        [patched, runtime]
      end

      def prepare_push_task_send(task_path, task_id_checksum, checkpoint:, checkpoint_id_bytes:,
                                 pending_writes:, processes:, channels:, managed:, config:,
                                 step:, stop:, for_execution:, store: nil, checkpointer: nil,
                                 cache_policy: nil, retry_policy: nil, parent_ns:)
        return nil unless task_path.size == 2

        idx = task_path[1]
        return nil unless channels[Constants::TASKS].is_available?

        sends = channels[Constants::TASKS].get
        return nil if idx.negative? || idx >= sends.size

        packet = sends[idx]
        unless packet.is_a?(Send)
          LangGraph.logger.warn("Ignoring invalid packet type #{packet.class} in pending sends")
          return nil
        end
        unless processes.key?(packet.node)
          LangGraph.logger.warn("Ignoring unknown node name #{packet.node} in pending sends")
          return nil
        end
        proc = processes[packet.node]
        return nil if proc.node.nil?

        triggers = PUSH_TRIGGER
        checkpoint_ns = parent_ns.empty? ? packet.node.to_s : "#{parent_ns}#{Constants::NS_SEP}#{packet.node}"
        task_id = task_id_for(checkpoint_id_bytes, checkpoint_ns, step.to_s, packet.node.to_s, Constants::PUSH, idx.to_s)
        if task_id_checksum && task_id != task_id_checksum
          raise "Task ID mismatch: #{task_id} != #{task_id_checksum}"
        end

        configurable = config[Constants::CONF] || {}
        task_checkpoint_ns = "#{checkpoint_ns}:#{task_id}"
        translated_path = task_path[0, 3] + [false]
        metadata = {
          langgraph_step: step,
          langgraph_node: packet.node,
          langgraph_triggers: triggers,
          langgraph_path: translated_path,
          langgraph_checkpoint_ns: task_checkpoint_ns
        }
        return PregelTask.new(task_id, packet.node, translated_path) unless for_execution

        metadata.merge!(proc.metadata) if proc.metadata
        writes = []
        effective_cache_policy = proc.cache_policy || cache_policy
        cache_key = build_cache_key(effective_cache_policy, packet.arg, proc, packet.node)
        scratchpad = build_scratchpad(
          configurable[Constants::CONFIG_KEY_SCRATCHPAD], pending_writes, task_id,
          task_checkpoint_ns, configurable[Constants::CONFIG_KEY_RESUME_MAP], step, stop
        )
        read_state = lambda do
          proc_input(proc, managed, channels, for_execution: true, scratchpad: scratchpad, input_cache: nil)
        end
        task_config, = build_task_config(
          config: config, configurable: configurable, parent_ns: parent_ns,
          checkpoint: checkpoint, task_id: task_id, task_checkpoint_ns: task_checkpoint_ns,
          step: step, stop: stop, name: packet.node, metadata: metadata, tags: proc.tags,
          writes: writes, scratchpad: scratchpad, channels: channels, managed: managed,
          task_path: translated_path, triggers: triggers, checkpointer: checkpointer,
          store: store, read_state: read_state
        )
        PregelExecutableTask.new(
          name: packet.node, input: packet.arg, proc: proc, writes: writes, config: task_config,
          triggers: triggers,
          retry_policy: proc.retry_policy || retry_policy || [],
          cache_key: cache_key, id: task_id, path: translated_path,
          writers: proc.flat_writers, subgraphs: proc.subgraphs,
          timeout: packet.timeout || proc.timeout
        )
      end

      # Prepare a push task with an attached caller (functional API).
      def prepare_push_task_functional(task_path, task_id_checksum, checkpoint:,
                                       checkpoint_id_bytes:, pending_writes:, channels:,
                                       managed:, config:, step:, stop:, for_execution:,
                                       store: nil, checkpointer: nil, cache_policy: nil,
                                       retry_policy: nil, parent_ns:)
        call = task_path[-1]
        configurable = config[Constants::CONF] || {}
        proc_ = call.func.respond_to?(:to_pregel_node) ? call.func.to_pregel_node : Functional.runnable_for_task(call.func)
        name = proc_.name
        raise ArgumentError, "`call` functions must have a name" if name.nil?

        triggers = PUSH_TRIGGER
        checkpoint_ns = parent_ns.empty? ? name.to_s : "#{parent_ns}#{Constants::NS_SEP}#{name}"
        task_id = task_id_for(
          checkpoint_id_bytes, checkpoint_ns, step.to_s, name.to_s, Constants::PUSH,
          task_path_str(task_path[1]), task_path[2].to_s
        )
        if task_id_checksum && task_id != task_id_checksum
          raise "Task ID mismatch: #{task_id} != #{task_id_checksum}"
        end

        task_checkpoint_ns = "#{checkpoint_ns}:#{task_id}"
        in_progress_path = task_path[0, 3] + [true]
        metadata = {
          langgraph_step: step,
          langgraph_node: name,
          langgraph_triggers: triggers,
          langgraph_path: in_progress_path,
          langgraph_checkpoint_ns: task_checkpoint_ns
        }
        return PregelTask.new(task_id, name, in_progress_path) unless for_execution

        writes = []
        effective_cache_policy = call.cache_policy || cache_policy
        cache_key = nil
        if effective_cache_policy
          args, kwargs = call.input
          args_key = effective_cache_policy.key(*args, **kwargs)
          cache_key = CacheKey.new(
            ns: [Constants::CACHE_NS_WRITES, callable_identifier(call.func)],
            key: LangGraph.digest128(args_key.is_a?(String) ? args_key : args_key.to_s),
            ttl: effective_cache_policy.ttl
          )
        end
        scratchpad = build_scratchpad(
          configurable[Constants::CONFIG_KEY_SCRATCHPAD], pending_writes, task_id,
          task_checkpoint_ns, configurable[Constants::CONFIG_KEY_RESUME_MAP], step, stop
        )
        rid = config[:run_id]
        read_state = nil
        task_config, = build_task_config(
          config: config, configurable: configurable, parent_ns: parent_ns,
          checkpoint: checkpoint, task_id: task_id, task_checkpoint_ns: task_checkpoint_ns,
          step: step, stop: stop, name: name, metadata: metadata, tags: nil,
          writes: writes, scratchpad: scratchpad, channels: channels, managed: managed,
          task_path: in_progress_path, triggers: triggers, checkpointer: checkpointer,
          store: store, read_state: read_state
        )
        PregelExecutableTask.new(
          name: name, input: call.input, proc: proc_, writes: writes, config: task_config,
          triggers: triggers,
          retry_policy: RetryPolicy.coerce(call.retry_policy || retry_policy),
          cache_key: cache_key, id: task_id, path: in_progress_path,
          timeout: call.timeout
        )
      end

      # Prepare an immediate node-level error handler task for a failed task.
      def prepare_node_error_handler_task(failed_task, handler_node_name:, failed_error:,
                                          checkpoint:, pending_writes:, processes:, channels:,
                                          managed:, config:, step:, stop:, store: nil,
                                          checkpointer: nil, cache_policy: nil, retry_policy: nil)
        return nil unless processes.key?(handler_node_name)

        proc = processes[handler_node_name]
        return nil if proc.node.nil?

        cid_bytes = checkpoint_id_bytes(checkpoint)
        configurable = config[Constants::CONF] || {}
        parent_ns = (configurable[Constants::CONFIG_KEY_CHECKPOINT_NS] || "").to_s
        checkpoint_ns = parent_ns.empty? ? handler_node_name.to_s : "#{parent_ns}#{Constants::NS_SEP}#{handler_node_name}"
        task_id = task_id_for(
          cid_bytes, checkpoint_ns, step.to_s, handler_node_name.to_s,
          Constants::PUSH, "node_error_handler", failed_task.id.to_s
        )
        task_checkpoint_ns = "#{checkpoint_ns}:#{task_id}"
        translated_path = failed_task.path[0, 3] + ["node_error_handler", false]
        metadata = {
          langgraph_step: step,
          langgraph_node: handler_node_name,
          langgraph_triggers: PUSH_TRIGGER,
          langgraph_path: translated_path,
          langgraph_checkpoint_ns: task_checkpoint_ns
        }
        metadata.merge!(proc.metadata) if proc.metadata
        writes = []
        effective_retry = proc.retry_policy || retry_policy || []
        effective_cache = proc.cache_policy || cache_policy
        cache_key = build_cache_key(effective_cache, failed_task.input, proc, handler_node_name)
        scratchpad = build_scratchpad(
          configurable[Constants::CONFIG_KEY_SCRATCHPAD], pending_writes, task_id,
          task_checkpoint_ns, configurable[Constants::CONFIG_KEY_RESUME_MAP], step, stop
        )
        task_config, = build_task_config(
          config: config, configurable: configurable, parent_ns: parent_ns,
          checkpoint: checkpoint, task_id: task_id, task_checkpoint_ns: task_checkpoint_ns,
          step: step, stop: stop, name: handler_node_name, metadata: metadata, tags: proc.tags,
          writes: writes, scratchpad: scratchpad, channels: channels, managed: managed,
          task_path: translated_path, triggers: PUSH_TRIGGER, checkpointer: checkpointer,
          store: store
        )
        task_config = ConfigUtil.patch_configurable(
          task_config,
          Constants::CONFIG_KEY_NODE_ERROR => NodeError.new(node: failed_task.name, error: failed_error)
        )
        PregelExecutableTask.new(
          name: handler_node_name, input: failed_task.input, proc: proc, writes: writes,
          config: task_config, triggers: PUSH_TRIGGER, retry_policy: effective_retry,
          cache_key: cache_key, id: task_id, path: translated_path,
          writers: proc.flat_writers, subgraphs: proc.subgraphs, timeout: proc.timeout
        )
      end
    end

    Algo.extend(Algo)
  end
end
