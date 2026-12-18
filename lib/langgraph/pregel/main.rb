# frozen_string_literal: true

require "set"
require "time"

module LangGraph
  # Formats raw loop events into the stream chunks requested by the caller.
  # @api private
  class OutputFormatter
    def initialize(stream_mode:, version: "v1", subgraphs: false, print_mode: [], &sink)
      @modes = Array(stream_mode).map(&:to_s)
      @multiple = stream_mode.is_a?(Array)
      @version = version.to_s
      @subgraphs = subgraphs
      @print_mode = Array(print_mode).map(&:to_s)
      @sink = sink
    end

    def wants?(mode)
      @modes.include?(mode.to_s)
    end

    def emit(ns_str, mode, payload)
      mode = mode.to_s
      if @print_mode.include?(mode)
        ns_part = ns_str.to_s.empty? ? "" : " [graph=#{ns_str}]"
        $stdout.puts "[#{mode}]#{ns_part} #{payload.inspect}"
      end
      return unless @modes.include?(mode)

      ns_parts = ns_str.to_s.empty? ? [] : ns_str.split("|")
      if @version == "v2"
        if mode == "values"
          data = payload
          ints = []
          if data.is_a?(Hash) && data.key?(Constants::INTERRUPT)
            data = data.dup
            ints = data.delete(Constants::INTERRUPT)
            ints = ints.is_a?(Array) ? ints : [ints].compact
          end
          @sink.call({ type: mode, ns: ns_parts, data: data, interrupts: ints })
        else
          @sink.call({ type: mode, ns: ns_parts, data: payload })
        end
      elsif @subgraphs && @multiple
        @sink.call([ns_parts, mode, payload])
      elsif @multiple
        @sink.call([mode, payload])
      elsif @subgraphs
        @sink.call([ns_parts, payload])
      else
        @sink.call(payload)
      end
    end
  end

  # Pregel: the runtime that executes graph steps in supersteps
  # (Bulk Synchronous Parallel style). CompiledStateGraph is a subclass.
  class Pregel
    attr_reader :nodes, :channels, :stream_mode, :stream_eager, :output_channels,
                :stream_channels, :interrupt_after_nodes, :interrupt_before_nodes,
                :input_channels, :step_timeout, :debug, :checkpointer, :store, :cache,
                :retry_policy, :cache_policy, :context_schema, :config,
                :trigger_to_nodes, :node_error_handler_map, :name

    def initialize(nodes:, channels: nil, auto_validate: true, stream_mode: "values",
                   stream_eager: false, output_channels:, stream_channels: nil,
                   interrupt_after_nodes: [], interrupt_before_nodes: [],
                   input_channels:, step_timeout: nil, debug: nil, checkpointer: nil,
                   store: nil, cache: nil, retry_policy: [], cache_policy: nil,
                   context_schema: nil, config: nil, trigger_to_nodes: nil,
                   node_error_handler_map: nil, name: "LangGraph", **_kwargs)
      checkpointer = LangGraph.ensure_valid_checkpointer(checkpointer)

      @nodes = {}
      nodes.each { |k, v| @nodes[LangGraph.name_to_sym(k)] = v }
      @channels = {}
      (channels || {}).each { |k, v| @channels[LangGraph.name_to_sym(k)] = v }
      if @channels.key?(Constants::TASKS) && !@channels[Constants::TASKS].is_a?(Channels::Topic)
        raise ArgumentError, "Channel 'TASKS' is reserved and cannot be used in the graph."
      end
      @channels[Constants::TASKS] = Channels::Topic.new(key: Constants::TASKS, accumulate: false)

      @stream_mode = stream_mode
      @stream_eager = stream_eager
      @output_channels = normalize_channels(output_channels)
      @stream_channels = normalize_channels(stream_channels.nil? ? output_channels : stream_channels)
      @interrupt_after_nodes = normalize_interrupt_nodes(interrupt_after_nodes)
      @interrupt_before_nodes = normalize_interrupt_nodes(interrupt_before_nodes)
      @input_channels = normalize_channels(input_channels)
      @step_timeout = step_timeout
      @debug = debug.nil? ? false : debug
      @checkpointer = checkpointer
      @store = store
      @cache = cache
      @retry_policy = RetryPolicy.coerce(retry_policy)
      @cache_policy = cache_policy
      @context_schema = context_schema
      @config = config
      @trigger_to_nodes = trigger_to_nodes || {}
      @node_error_handler_map = (node_error_handler_map || {}).transform_keys { |k| LangGraph.name_to_sym(k) }
      @name = name
      validate if auto_validate
    end

    def validate
      @nodes.each do |name, node|
        node.triggers.each do |trigger|
          unless @channels.key?(trigger)
            raise InvalidUpdateError, "Node `#{name}` subscribes to unknown channel #{trigger.inspect}"
          end
        end
        if node.channels.is_a?(Array)
          node.channels.each do |chan|
            unless @channels.key?(LangGraph.name_to_sym(chan))
              raise InvalidUpdateError, "Node `#{name}` reads unknown channel #{chan.inspect}"
            end
          end
        elsif !@channels.key?(LangGraph.name_to_sym(node.channels))
          raise InvalidUpdateError, "Node `#{name}` reads unknown channel #{node.channels.inspect}"
        end
      end
      trig = {}
      @nodes.each do |name, node|
        node.triggers.each { |t| (trig[t] ||= []) << name }
      end
      @trigger_to_nodes = trig
      self
    end

    def get_name(suffix = nil)
      @name
    end

    def copy(update = {})
      attrs = {
        nodes: @nodes, channels: @channels, stream_mode: @stream_mode, stream_eager: @stream_eager,
        output_channels: @output_channels, stream_channels: @stream_channels,
        interrupt_after_nodes: @interrupt_after_nodes, interrupt_before_nodes: @interrupt_before_nodes,
        input_channels: @input_channels, step_timeout: @step_timeout, debug: @debug,
        checkpointer: @checkpointer, store: @store, cache: @cache, retry_policy: @retry_policy,
        cache_policy: @cache_policy, context_schema: @context_schema, config: @config,
        trigger_to_nodes: @trigger_to_nodes, node_error_handler_map: @node_error_handler_map,
        name: @name
      }.merge(update)
      attrs[:builder] = @builder if respond_to?(:builder) && @builder
      self.class.new(**attrs)
    end

    def with_config(config = nil, **kwargs)
      copy(config: ConfigUtil.merge_configs(@config, config, kwargs))
    end

    # ----- public execution API -----

    def stream(input, config = nil, context: nil, stream_mode: nil, print_mode: [],
               output_keys: nil, interrupt_before: nil, interrupt_after: nil,
               durability: nil, control: nil, subgraphs: false, debug: nil,
               version: "v1", &block)
      enum = Enumerator.new do |yielder|
        run_stream(input, config, context: context, stream_mode: stream_mode,
                   print_mode: print_mode, output_keys: output_keys,
                   interrupt_before: interrupt_before, interrupt_after: interrupt_after,
                   durability: durability, control: control, subgraphs: subgraphs,
                   debug: debug, version: version, yielder: yielder)
      end
      block_given? ? enum.each(&block) : enum
    end

    def invoke(input, config = nil, context: nil, stream_mode: "values", print_mode: [],
               output_keys: nil, interrupt_before: nil, interrupt_after: nil,
               durability: nil, control: nil, version: "v1", **kwargs)
      output_keys ||= @output_channels
      if version.to_s == "v2"
        latest = nil
        interrupts = []
        chunks = []
        stream(input, config, context: context, stream_mode: stream_mode,
               print_mode: print_mode, output_keys: output_keys,
               interrupt_before: interrupt_before, interrupt_after: interrupt_after,
               durability: durability, control: control, version: version, **kwargs) do |chunk|
          if stream_mode.to_s == "values"
            latest = chunk[:data]
            interrupts.concat(chunk[:interrupts] || [])
          else
            chunks << chunk
          end
        end
        return stream_mode.to_s == "values" ? GraphOutput.new(value: latest, interrupts: interrupts) : chunks
      end

      if stream_mode.to_s == "values"
        latest = nil
        interrupts = []
        stream(input, config, context: context, stream_mode: ["updates", "values"],
               print_mode: print_mode, output_keys: output_keys,
               interrupt_before: interrupt_before, interrupt_after: interrupt_after,
               durability: durability, control: control, version: "v1", **kwargs) do |chunk|
          mode, payload = chunk
          if mode == "updates" && payload.is_a?(Hash) && !payload[Constants::INTERRUPT].nil?
            interrupts.concat(Array(payload[Constants::INTERRUPT]))
          elsif mode == "values"
            latest = payload
          end
        end
        if !interrupts.empty?
          latest.is_a?(Hash) ? latest.merge(Constants::INTERRUPT => interrupts) : { Constants::INTERRUPT => interrupts }
        else
          latest
        end
      else
        chunks = []
        stream(input, config, context: context, stream_mode: stream_mode,
               print_mode: print_mode, output_keys: output_keys,
               interrupt_before: interrupt_before, interrupt_after: interrupt_after,
               durability: durability, control: control, version: "v1", **kwargs) do |chunk|
          chunks << chunk
        end
        chunks
      end
    end

    # ----- state inspection / update API -----

    def get_state(config, subgraphs: false)
      cfg = base_config(normalize_user_config(config))
      checkpointer = state_checkpointer(cfg)
      cfg = own_checkpoint_config(cfg)
      cfg[Constants::CONF][Constants::CONFIG_KEY_THREAD_ID] = cfg[Constants::CONF][Constants::CONFIG_KEY_THREAD_ID].to_s
      saved = checkpointer.get_tuple(cfg)
      live = !cfg[Constants::CONF].key?(Constants::CONFIG_KEY_CHECKPOINT_ID)
      prepare_state_snapshot(cfg, saved, saver: checkpointer, recurse: subgraphs, live: live)
    end

    def get_state_history(config, filter: nil, before: nil, limit: nil)
      cfg = base_config(normalize_user_config(config))
      checkpointer = state_checkpointer(cfg)
      cfg = own_checkpoint_config(cfg)
      cfg = ConfigUtil.patch_configurable(
        cfg,
        Constants::CONFIG_KEY_CHECKPOINT_NS => cfg[Constants::CONF][Constants::CONFIG_KEY_CHECKPOINT_NS] || "",
        Constants::CONFIG_KEY_THREAD_ID => cfg[Constants::CONF][Constants::CONFIG_KEY_THREAD_ID].to_s
      )
      before_cfg = before ? base_config(normalize_user_config(before)) : nil
      filter_sym = filter ? filter.transform_keys(&:to_sym) : nil
      tuples = checkpointer.list(cfg, filter: filter_sym, before: before_cfg, limit: limit)
      tuples.map { |t| prepare_state_snapshot(t.config, t, saver: checkpointer) }
    end

    def update_state(config, values, as_node: nil, task_id: nil)
      bulk_update_state(config, [[StateUpdate.new(values: values, as_node: as_node, task_id: task_id)]])
    end

    def bulk_update_state(config, supersteps)
      cfg = base_config(normalize_user_config(config))
      checkpointer = state_checkpointer(cfg)
      raise ArgumentError, "No supersteps provided" if supersteps.nil? || supersteps.empty?
      raise ArgumentError, "No updates provided" if supersteps.any? { |u| u.nil? || u.empty? }

      current_config = cfg
      supersteps.each_with_index do |superstep, idx|
        current_config = perform_update_superstep(current_config, superstep, checkpointer, is_first: idx.zero?)
      end
      current_config
    end

    def clear_cache(nodes = nil)
      return nil if @cache.nil?

      if nodes.nil?
        @cache.clear([[Constants::CACHE_NS_WRITES]])
      else
        Array(nodes).map(&:to_sym).each do |name|
          node = @nodes[name]
          next unless node
          @cache.clear([[Constants::CACHE_NS_WRITES, Algo.callable_identifier(node.bound), name]])
        end
      end
      nil
    end

    # Drawable representation of the graph.
    def get_graph(config: nil, xray: false)
      Graph.new(self)
    end

    private

    def normalize_channels(value)
      case value
      when Array then value.map { |v| LangGraph.name_to_sym(v) }
      when Symbol, String then LangGraph.name_to_sym(value)
      else value
      end
    end

    def normalize_interrupt_nodes(value)
      return value if value == ALL || value == "*"
      return [] if value.nil?
      return value unless value.is_a?(Array)

      value.map { |v| LangGraph.name_to_sym(v) }
    end

    def normalize_user_config(user_config)
      return {} if user_config.nil?

      cfg = {}
      user_config.each do |k, v|
        key = k.respond_to?(:to_sym) ? k.to_sym : k
        if key == Constants::CONF && v.is_a?(Hash)
          inner = {}
          v.each { |ck, cv| inner[ck.respond_to?(:to_sym) ? ck.to_sym : ck] = cv }
          cfg[key] = inner
        else
          cfg[key] = v
        end
      end
      cfg
    end

    def base_config(user_config)
      # Inherit the currently executing runnable context (e.g. a subgraph
      # invoked from inside a node without passing a config explicitly).
      inherited = LangGraph::Context.current_config
      merged = ConfigUtil.merge_configs(inherited, @config, user_config)
      merged = merged.dup
      merged[Constants::CONF] = (merged[Constants::CONF] || {}).dup
      merged[:recursion_limit] ||= ConfigUtil.default_recursion_limit
      merged[:metadata] ||= {}
      merged[:tags] ||= []
      merged
    end

    def resolve_checkpointer(cfg)
      return nil if @checkpointer == false

      conf = cfg[Constants::CONF] || {}
      if conf.key?(Constants::CONFIG_KEY_CHECKPOINTER) && !conf[Constants::CONFIG_KEY_CHECKPOINTER].nil?
        conf[Constants::CONFIG_KEY_CHECKPOINTER]
      elsif @checkpointer == true
        raise RuntimeError, "checkpointer=True cannot be used for root graphs."
      else
        @checkpointer
      end
    end

    def state_checkpointer(cfg)
      cp = resolve_checkpointer(cfg)
      raise ArgumentError, "No checkpointer set" unless cp.is_a?(Checkpoint::BaseCheckpointSaver)

      cp
    end

    def own_checkpoint_config(cfg)
      return cfg unless @checkpointer == true

      ns = (cfg[Constants::CONF][Constants::CONFIG_KEY_CHECKPOINT_NS] || "").to_s
      new_ns = ns.split(Constants::NS_SEP).map { |part| part.split(Constants::NS_END)[0] }.join(Constants::NS_SEP)
      ConfigUtil.patch_configurable(cfg, Constants::CONFIG_KEY_CHECKPOINT_NS => new_ns)
    end

    def run_stream(input, user_config, context:, stream_mode:, print_mode:, output_keys:,
                   interrupt_before:, interrupt_after:, durability:, control:, subgraphs:,
                   debug:, version:, yielder:)
      cfg = base_config(normalize_user_config(user_config))
      stream_mode_raw =
        if stream_mode.nil?
          cfg[Constants::CONF].key?(Constants::CONFIG_KEY_TASK_ID) ? "values" : @stream_mode
        else
          stream_mode
        end
      print_mode = ["updates", "values"] if debug || @debug
      raise ArgumentError, "recursion_limit must be at least 1" if cfg[:recursion_limit] < 1

      output_keys = @stream_channels if output_keys.nil?
      interrupt_before = @interrupt_before_nodes if interrupt_before.nil?
      interrupt_after = @interrupt_after_nodes if interrupt_after.nil?
      raise ArgumentError, "recursion_limit must be at least 1" if cfg[:recursion_limit] < 1

      checkpointer = resolve_checkpointer(cfg)
      if checkpointer && (cfg[Constants::CONF].nil? || cfg[Constants::CONF].empty?)
        raise ArgumentError,
              "Checkpointer requires one or more of the following 'configurable' keys: " \
              "thread_id, checkpoint_ns, checkpoint_id"
      end
      if checkpointer && !cfg[Constants::CONF].key?(Constants::CONFIG_KEY_THREAD_ID)
        raise ArgumentError, "Checkpointer requires a 'thread_id' in config[:configurable]"
      end

      store = if cfg[Constants::CONF].key?(Constants::CONFIG_KEY_RUNTIME)
                parent_rt = cfg[Constants::CONF][Constants::CONFIG_KEY_RUNTIME]
                parent_rt.is_a?(Runtime) ? parent_rt.store : @store
              else
                @store
              end
      cache = cfg[Constants::CONF].key?(Constants::CONFIG_KEY_CACHE) ? cfg[Constants::CONF][Constants::CONFIG_KEY_CACHE] : @cache
      if durability.nil?
        durability = cfg[Constants::CONF][Constants::CONFIG_KEY_DURABILITY] || "async"
      end
      durability = durability.to_s

      stream_modes = Array(stream_mode_raw).map(&:to_s)
      modes_set = (stream_modes + Array(print_mode).map(&:to_s)).to_set

      formatter = OutputFormatter.new(
        stream_mode: stream_mode_raw, version: version, subgraphs: subgraphs,
        print_mode: print_mode
      ) { |chunk| yielder << chunk }
      parent_stream = cfg[Constants::CONF][Constants::CONFIG_KEY_STREAM]
      parent_stream = nil unless parent_stream.respond_to?(:call)
      sink_proc = lambda do |ns_str, mode, payload|
        formatter.emit(ns_str, mode, payload)
        parent_stream.call(ns_str, mode, payload) if parent_stream
      end

      parent_runtime = cfg[Constants::CONF][Constants::CONFIG_KEY_RUNTIME].is_a?(Runtime) ? cfg[Constants::CONF][Constants::CONFIG_KEY_RUNTIME] : DEFAULT_RUNTIME
      stream_writer =
        if stream_modes.include?("custom")
          lambda do |chunk|
            c = LangGraph.get_config
            parts = (c[Constants::CONF][Constants::CONFIG_KEY_CHECKPOINT_NS] || "").to_s.split(Constants::NS_SEP)
            parts = parts[0...-1] || []
            sink_proc.call(parts.join(Constants::NS_SEP), "custom", chunk)
          end
        elsif cfg[Constants::CONF].key?(Constants::CONFIG_KEY_STREAM)
          parent_runtime.stream_writer
        else
          Runtime::NOOP_WRITER
        end

      runtime = Runtime.new(
        context: context, store: store, stream_writer: stream_writer, previous: nil,
        execution_info: nil, server_info: nil, control: control || parent_runtime.control || RunControl.new
      )
      runtime = parent_runtime.merge(runtime)
      cfg = ConfigUtil.patch_configurable(cfg, Constants::CONFIG_KEY_RUNTIME => runtime)
      cfg = ConfigUtil.patch_configurable(cfg, Constants::CONFIG_KEY_DURABILITY => durability)
      cfg = own_checkpoint_config(cfg)

      loop_obj = PregelLoop.new(
        input: input, emit: sink_proc, stream_modes: modes_set, config: cfg, store: store,
        cache: cache, checkpointer: checkpointer, nodes: @nodes, specs: @channels,
        input_keys: @input_channels, output_keys: output_keys, stream_keys: @stream_channels,
        trigger_to_nodes: @trigger_to_nodes, durability: durability,
        interrupt_before: interrupt_before, interrupt_after: interrupt_after,
        migrate_checkpoint: method(:_migrate_checkpoint), retry_policy: @retry_policy,
        cache_policy: @cache_policy
      )

      error = nil
      loop_obj.open
      if subgraphs
        loop_obj.config[Constants::CONF][Constants::CONFIG_KEY_STREAM] = sink_proc
      end

      runner = PregelRunner.new(
        put_writes: loop_obj.method(:put_writes),
        node_error_handler_map: @node_error_handler_map,
        schedule_error_handler: loop_obj.method(:schedule_error_handler),
        schedule_task: loop_obj.method(:accept_push),
        loop: loop_obj
      )

      begin
        while loop_obj.tick
          loop_obj.match_cached_writes.each { |task| loop_obj.put_writes(task.id, task.writes, cached: true) }
          runner.tick(loop_obj.tasks.values.reject { |t| !t.writes.empty? })
          loop_obj.after_tick
        end
      rescue Exception => e # rubocop:disable Lint/RescueException
        error = e
      end

      suppressed = loop_obj.close(error)
      raise error if error && !suppressed

      if loop_obj.status == "out_of_steps"
        raise GraphRecursionError,
              LangGraph.create_error_message(
                message: "Recursion limit of #{cfg[:recursion_limit]} reached without hitting a stop condition. " \
                         "You can increase the limit by setting the `recursion_limit` config key.",
                error_code: ErrorCode::GRAPH_RECURSION_LIMIT
              )
      elsif loop_obj.status == "draining"
        raise GraphDrained.new(loop_obj.control&.drain_reason || "shutdown")
      end
      nil
    end

    def _migrate_checkpoint(_checkpoint)
      nil
    end

    def subgraphs_map
      map = {}
      @nodes.each do |name, node|
        sub = node.subgraphs&.first
        map[name] = sub if sub.is_a?(LangGraph::Pregel)
      end
      map
    end

    def prepare_state_snapshot(cfg, saved, saver:, recurse: false, live: false)
      if saved.nil?
        return StateSnapshot.new(
          values: {}, next_nodes: [], config: cfg, metadata: nil, created_at: nil,
          parent_config: nil, tasks: [], interrupts: []
        )
      end

      checkpoint = saved.checkpoint
      step = (saved.metadata[:step] || -1) + 1
      stop = step + 2
      channels, managed = CheckpointUtil.channels_from_checkpoint(@channels, checkpoint)
      next_tasks = Algo.prepare_next_tasks(
        checkpoint: checkpoint, pending_writes: saved.pending_writes || [],
        processes: @nodes, channels: channels, managed: managed, config: saved.config,
        step: step, stop: stop, for_execution: true, store: @store, checkpointer: saver
      )

      subgraphs = subgraphs_map
      parent_ns = (saved.config[Constants::CONF] || {})[Constants::CONFIG_KEY_CHECKPOINT_NS] || ""
      task_states = {}
      next_tasks.each_value do |task|
        next unless subgraphs.key?(task.name)

        task_ns = "#{task.name}#{Constants::NS_END}#{task.id}"
        task_ns = "#{parent_ns}#{Constants::NS_SEP}#{task_ns}" unless parent_ns.empty?
        thread_id = saved.config[Constants::CONF][Constants::CONFIG_KEY_THREAD_ID]
        if recurse
          sub_cfg = {
            Constants::CONF => {
              Constants::CONFIG_KEY_CHECKPOINTER => saver,
              Constants::CONFIG_KEY_THREAD_ID => thread_id,
              Constants::CONFIG_KEY_CHECKPOINT_NS => task_ns
            }
          }
          task_states[task.id] = subgraphs[task.name].get_state(sub_cfg, subgraphs: true)
        else
          task_states[task.id] = {
            Constants::CONF => {
              Constants::CONFIG_KEY_THREAD_ID => thread_id,
              Constants::CONFIG_KEY_CHECKPOINT_NS => task_ns
            }
          }
        end
      end

      pending_writes = saved.pending_writes || []
      null_writes = pending_writes.select { |w| w[0] == Constants::NULL_TASK_ID }.map { |w| w[1..] }
      unless null_writes.empty?
        Algo.apply_writes(
          checkpoint, channels,
          [PregelTaskWrites.new(path: [], name: Constants::INPUT, writes: null_writes, triggers: [])],
          nil, @trigger_to_nodes
        )
      end

      if live && !pending_writes.empty?
        TaskStatusReader.read_task_statuses(pending_writes).each do |tid, status|
          next unless next_tasks.key?(tid)

          next_tasks[tid].writes.concat(status.output)
        end
        with_writes = next_tasks.values.reject { |t| t.writes.empty? }
        unless with_writes.empty?
          Algo.apply_writes(checkpoint, channels, with_writes, nil, @trigger_to_nodes)
        end
      end

      tasks_with_writes = Debug.tasks_w_writes(
        next_tasks.values, pending_writes, task_states, @stream_channels, live: live
      )
      StateSnapshot.new(
        values: IO.read_channels(channels, @stream_channels),
        next_nodes: next_tasks.values.select { |t| t.writes.empty? }.map(&:name),
        config: ConfigUtil.patch_checkpoint_map(saved.config, saved.metadata),
        metadata: saved.metadata,
        created_at: checkpoint[:ts],
        parent_config: ConfigUtil.patch_checkpoint_map(saved.parent_config, saved.metadata),
        tasks: tasks_with_writes,
        interrupts: tasks_with_writes.flat_map(&:interrupts)
      )
    end

    def infer_as_node(versions_seen)
      return @nodes.keys.first if @nodes.size == 1

      seen = versions_seen || {}
      unless seen.values.any? { |vv| vv.is_a?(Hash) && vv.values.any? }
        if (@input_channels.is_a?(Symbol) || @input_channels.is_a?(String)) && @nodes.key?(@input_channels.to_sym)
          return @input_channels.to_sym
        end
        return nil
      end
      last_seen = []
      seen.each do |node, s|
        next unless @nodes.key?(node)

        (s || {}).each_value { |v| last_seen << [v, node] }
      end
      last_seen.sort_by! { |v, n| [v, n.to_s] }
      if last_seen.size == 1 || (last_seen.size >= 2 && last_seen[-1][0] != last_seen[-2][0])
        last_seen[-1][1]
      end
    end

    def perform_update_superstep(input_config, updates, checkpointer, is_first: false)
      cfg = own_checkpoint_config(base_config(input_config))
      cfg = ConfigUtil.patch_configurable(
        cfg,
        Constants::CONFIG_KEY_CHECKPOINT_NS => cfg[Constants::CONF][Constants::CONFIG_KEY_CHECKPOINT_NS] || "",
        Constants::CONFIG_KEY_THREAD_ID => cfg[Constants::CONF][Constants::CONFIG_KEY_THREAD_ID].to_s
      )
      saved = checkpointer.get_tuple(cfg)
      checkpoint = saved ? CheckpointUtil.copy_checkpoint(saved.checkpoint) : CheckpointUtil.empty_checkpoint
      previous_versions = saved ? (saved.checkpoint[:channel_versions] || {}).dup : {}
      step = saved ? (saved.metadata[:step] || -1) : -1
      channels, managed = CheckpointUtil.channels_from_checkpoint(@channels, checkpoint)
      checkpoint_config =
        if saved
          ConfigUtil.patch_configurable(cfg, saved.config[Constants::CONF] || {})
        else
          cfg
        end
      checkpoint_config = ConfigUtil.patch_configurable(
        checkpoint_config, Constants::CONFIG_KEY_CHECKPOINT_NS => cfg[Constants::CONF][Constants::CONFIG_KEY_CHECKPOINT_NS] || ""
      )
      checkpoint_config = ConfigUtil.patch_configurable(
        checkpoint_config, Constants::CONFIG_KEY_CHECKPOINT_ID => nil
      )
      parents = saved ? (saved.metadata[:parents] || {}) : {}

      first_update = updates[0]
      values = first_update.values
      as_node = first_update.as_node
      as_node = LangGraph.name_to_sym(as_node) if as_node.is_a?(String) && as_node != Command::PARENT && as_node != "__copy__"

      # No values as END: clear all tasks.
      if values.nil? && as_node == LangGraph::END
        raise InvalidUpdateError, "Cannot apply multiple updates when clearing state" if updates.size > 1

        updated_channels = Set.new
        if saved
          next_tasks = Algo.prepare_next_tasks(
            checkpoint: checkpoint, pending_writes: saved.pending_writes || [],
            processes: @nodes, channels: channels, managed: managed, config: saved.config,
            step: step + 1, stop: step + 3, for_execution: true, store: @store,
            checkpointer: checkpointer
          )
          null_writes = (saved.pending_writes || []).select { |w| w[0] == Constants::NULL_TASK_ID }.map { |w| w[1..] }
          unless null_writes.empty?
            updated_channels.merge(Algo.apply_writes(
              checkpoint, channels,
              [PregelTaskWrites.new(path: [], name: Constants::INPUT, writes: null_writes, triggers: [])],
              checkpointer.method(:get_next_version), @trigger_to_nodes
            ))
          end
          TaskStatusReader.read_task_statuses(saved.pending_writes || []).each do |tid, status|
            next_tasks[tid].writes.concat(status.output) if next_tasks.key?(tid)
          end
          updated_channels.merge(Algo.apply_writes(
            checkpoint, channels, next_tasks.values, checkpointer.method(:get_next_version), @trigger_to_nodes
          ))
        end
        metadata = { source: "update", step: step + 1, parents: parents }
        next_checkpoint = CheckpointUtil.create_checkpoint(
          checkpoint, channels, step + 1,
          get_next_version: checkpointer.method(:get_next_version),
          trigger_to_nodes: @trigger_to_nodes
        )
        next_checkpoint[:updated_channels] = updated_channels.to_a.sort_by(&:to_s) unless updated_channels.empty?
        new_versions = CheckpointUtil.get_new_channel_versions(previous_versions, next_checkpoint[:channel_versions])
        put_cfg = ConfigUtil.patch_configurable(cfg, checkpoint_config[Constants::CONF].reject { |k, _| k == Constants::CONFIG_KEY_CHECKPOINT_ID })
        next_config = checkpointer.put(put_cfg, next_checkpoint, metadata, new_versions)
        return ConfigUtil.patch_checkpoint_map(next_config, saved&.metadata)
      end

      # Act as input.
      if as_node == Constants::INPUT || as_node == Constants::INPUT.to_s
        raise InvalidUpdateError, "Cannot apply multiple updates when updating as input" if updates.size > 1

        input_writes = IO.map_input(@input_channels, values)
        if input_writes.empty?
          raise InvalidUpdateError, "Received no input writes for #{@input_channels.inspect}"
        end

        Algo.apply_writes(
          checkpoint, channels,
          [PregelTaskWrites.new(path: [], name: Constants::INPUT, writes: input_writes, triggers: [])],
          checkpointer.method(:get_next_version), @trigger_to_nodes
        )
        next_step = saved && !saved.metadata[:step].nil? ? step + 1 : -1
        metadata = { source: "input", step: next_step, parents: parents }
        next_checkpoint = CheckpointUtil.create_checkpoint(
          checkpoint, channels, next_step,
          get_next_version: checkpointer.method(:get_next_version),
          trigger_to_nodes: @trigger_to_nodes
        )
        new_versions = CheckpointUtil.get_new_channel_versions(previous_versions, next_checkpoint[:channel_versions])
        put_cfg = ConfigUtil.patch_configurable(cfg, checkpoint_config[Constants::CONF].reject { |k, _| k == Constants::CONFIG_KEY_CHECKPOINT_ID })
        next_config = checkpointer.put(put_cfg, next_checkpoint, metadata, new_versions)
        return ConfigUtil.patch_checkpoint_map(next_config, saved&.metadata)
      end

      if as_node == :__copy__
        raise InvalidUpdateError, "Cannot apply multiple updates when copying a checkpoint" if updates.size > 1
        raise InvalidUpdateError, "Cannot copy a non-existent checkpoint" if saved.nil?

        next_checkpoint = CheckpointUtil.create_checkpoint(checkpoint, nil, step)
        next_config = checkpointer.put(
          ConfigUtil.patch_configurable(cfg, Constants::CONFIG_KEY_CHECKPOINT_NS => (saved.config[Constants::CONF] || {})[Constants::CONFIG_KEY_CHECKPOINT_NS] || ""),
          next_checkpoint, saved.metadata, {}
        )
        return ConfigUtil.patch_checkpoint_map(next_config, saved.metadata)
      end

      # Normal updates: run the node's writers as if it returned `values`.
      valid_updates = []
      if updates.size == 1
        node = as_node || infer_as_node(checkpoint[:versions_seen])
        raise InvalidUpdateError, "Ambiguous update, specify as_node" if node.nil?

        node = LangGraph.name_to_sym(node)
        raise InvalidUpdateError, "Node #{node} does not exist" unless @nodes.key?(node)

        valid_updates << [node, values, first_update.task_id]
      else
        updates.each do |u|
          raise InvalidUpdateError, "as_node is required when applying multiple updates" if u.as_node.nil?

          node = LangGraph.name_to_sym(u.as_node)
          raise InvalidUpdateError, "Node #{node} does not exist" unless @nodes.key?(node)

          valid_updates << [node, u.values, u.task_id]
        end
      end

      run_tasks = []
      valid_updates.each_with_index do |(node_name, node_values, _provided_tid), i|
        node_proc = @nodes[node_name]
        writers = node_proc.flat_writers
        raise InvalidUpdateError, "Node #{node_name} has no writers" if writers.empty?

        task_id = "update-#{step + 1}-#{i}-#{SecureRandom.hex(8)}"
        task = PregelTaskWrites.new(path: [Constants::INTERRUPT, i], name: node_name, writes: [], triggers: [Constants::INTERRUPT])
        cid_bytes = Algo.checkpoint_id_bytes(checkpoint)
        parent_ns = cfg[Constants::CONF][Constants::CONFIG_KEY_CHECKPOINT_NS] || ""
        checkpoint_ns = parent_ns.empty? ? node_name.to_s : "#{parent_ns}|#{node_name}"
        task_checkpoint_ns = "#{checkpoint_ns}:#{task_id}"
        scratchpad = Algo.build_scratchpad(nil, saved ? saved.pending_writes || [] : [], task_id, task_checkpoint_ns, nil, step + 1, step + 3)
        task_config, = Algo.build_task_config(
          config: cfg, configurable: cfg[Constants::CONF], parent_ns: parent_ns,
          checkpoint: checkpoint, task_id: task_id, task_checkpoint_ns: task_checkpoint_ns,
          step: step + 1, stop: step + 3, name: node_name, metadata: {}, tags: nil,
          writes: task.writes, scratchpad: scratchpad, channels: channels, managed: managed,
          task_path: [Constants::INTERRUPT, i], triggers: [Constants::INTERRUPT],
          checkpointer: checkpointer, store: @store
        )
        LangGraph::Context.with_config(task_config) do
          writers.each { |w| w.invoke(node_values, task_config) }
        end
        run_tasks << task
      end

      updated_channels = Algo.apply_writes(checkpoint, channels, run_tasks, checkpointer.method(:get_next_version), @trigger_to_nodes)
      metadata = { source: "update", step: step + 1, parents: parents }
      checkpoint = CheckpointUtil.create_checkpoint(
        checkpoint, channels, step + 1,
        get_next_version: checkpointer.method(:get_next_version),
        trigger_to_nodes: @trigger_to_nodes
      )
      checkpoint[:updated_channels] = updated_channels.to_a.sort_by(&:to_s) unless updated_channels.empty?
      new_versions = CheckpointUtil.get_new_channel_versions(previous_versions, checkpoint[:channel_versions])
      put_cfg = ConfigUtil.patch_configurable(cfg, checkpoint_config[Constants::CONF].reject { |k, _| k == Constants::CONFIG_KEY_CHECKPOINT_ID })
      next_config = checkpointer.put(put_cfg, checkpoint, metadata, new_versions)
      run_tasks.each do |task|
        push_writes = task.writes.select { |w| w[0] == Constants::PUSH }
        checkpointer.put_writes(next_config, push_writes, task.id) unless push_writes.empty?
      end
      ConfigUtil.patch_checkpoint_map(next_config, saved&.metadata)
    end
  end
end
