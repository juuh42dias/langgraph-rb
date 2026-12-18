# frozen_string_literal: true

require "set"

module LangGraph
  # Specification of a node in a StateGraph.
  class NodeSpec
    attr_accessor :runnable, :metadata, :input_schema, :retry_policy, :cache_policy,
                  :is_error_handler, :error_handler_node, :ends, :defer, :timeout,
                  :trace_policy

    def initialize(runnable:, metadata: nil, input_schema: nil, retry_policy: nil,
                   cache_policy: nil, is_error_handler: false, error_handler_node: nil,
                   ends: nil, defer: false, timeout: nil, trace_policy: nil)
      @runnable = runnable
      @metadata = metadata
      @input_schema = input_schema
      @retry_policy = retry_policy
      @cache_policy = cache_policy
      @is_error_handler = is_error_handler
      @error_handler_node = error_handler_node
      @ends = ends
      @defer = defer
      @timeout = timeout
      @trace_policy = trace_policy
    end
  end

  # Specification of a conditional branch.
  BranchSpec = Struct.new(:path, :ends, :input_schema, keyword_init: true)

  # Routes a node's output to the next node(s), returning Send packets and
  # branch channel writes.
  class BranchRunner
    attr_reader :path, :ends, :reader, :input_schema

    def initialize(path:, ends: nil, reader: nil, input_schema: nil)
      @path = path
      @ends = ends
      @reader = reader
      @input_schema = input_schema
    end

    def invoke(input, config)
      value = @reader ? @reader.call(config) : input
      if value.is_a?(Hash) && input.is_a?(Hash) && @input_schema.nil?
        value = input.merge(value)
      end
      result = LangGraph::CallableUtil.invoke(@path, value, config)
      result = [result] unless result.is_a?(Array)
      destinations =
        if @ends
          result.map { |r| r.is_a?(Send) ? r : resolve_end(r) }
        else
          result
        end
      if destinations.any? { |d| d.nil? || d == START }
        raise ArgumentError, "Branch did not return a valid destination"
      end
      if destinations.any? { |d| d.is_a?(Send) && d.node == LangGraph::END }
        raise InvalidUpdateError, "Cannot send a packet to the END node"
      end

      entries = []
      destinations.each do |d|
        if d.is_a?(Send)
          entries << d
        elsif d == LangGraph::END
          next
        else
          dest = d.is_a?(String) || d.is_a?(Symbol) ? LangGraph.name_to_sym(d) : d
          entries << Pregel::ChannelWriteEntry.new(:"branch:to:#{dest}", nil)
        end
      end
      return input if entries.empty?

      Pregel::ChannelWrite.do_write(config, entries)
      input
    end

    private

    def resolve_end(value)
      return @ends[value] if @ends.key?(value)

      if value.is_a?(String) || value.is_a?(Symbol)
        sym = value.to_sym
        return @ends[sym] if @ends.key?(sym)
        return @ends[value.to_s] if @ends.key?(value.to_s)
      end
      raise KeyError, "Branch destination not found: #{value.inspect}"
    end
  end

  # Declarative graph builder whose nodes read and write a shared state.
  #
  # @example
  #   class State < LangGraph::State
  #     field :count, default: 0
  #   end
  #
  #   builder = LangGraph::StateGraph.new(State)
  #   builder.add_node(:increment) { |state| { count: state[:count] + 1 } }
  #   builder.add_edge(LangGraph::START, :increment)
  #   builder.add_edge(:increment, LangGraph::END)
  #   graph = builder.compile
  #   graph.invoke({ count: 1 }) # => { count: 2 }
  class StateGraph
    CHANNEL_BRANCH_TO = "branch:to:%s"
    DEFAULT_ERROR_HANDLER_NODE = :__default_error_handler__

    NodeDefaults = Struct.new(:retry_policy, :cache_policy, :error_handler, :timeout, keyword_init: true)

    attr_reader :nodes, :edges, :branches, :channels, :managed, :schemas, :waiting_edges,
                :state_schema, :context_schema, :input_schema, :output_schema

    def initialize(state_schema = nil, context_schema: nil, input_schema: nil, output_schema: nil, **kwargs)
      # Deprecated aliases accepted for convenience.
      input_schema ||= kwargs[:input]
      output_schema ||= kwargs[:output]
      context_schema ||= kwargs[:config_schema]

      @nodes = {}
      @edges = Set.new
      @branches = Hash.new { |h, k| h[k] = {} }
      @schemas = {}
      @channels = {}
      @managed = {}
      @waiting_edges = Set.new
      @compiled = false

      @state_schema = state_schema.nil? ? Hash : state_schema
      @input_schema = input_schema || @state_schema
      @output_schema = output_schema || @state_schema
      @context_schema = context_schema
      @node_defaults = NodeDefaults.new

      add_schema(@state_schema)
      add_schema(@input_schema, allow_managed: false)
      add_schema(@output_schema, allow_managed: false)
    end

    def compiled?
      @compiled
    end

    # Set default node policies applied at compile time.
    def set_node_defaults(retry_policy: nil, cache_policy: nil, error_handler: nil, timeout: nil)
      @node_defaults.retry_policy = retry_policy unless retry_policy.nil?
      @node_defaults.cache_policy = cache_policy unless cache_policy.nil?
      @node_defaults.error_handler = error_handler unless error_handler.nil?
      @node_defaults.timeout = TimeoutPolicy.coerce(timeout) unless timeout.nil?
      self
    end

    def add_node(name, action = nil, defer: false, metadata: nil, input_schema: nil,
                 retry_policy: nil, cache_policy: nil, error_handler: nil,
                 destinations: nil, timeout: nil, trace_policy: nil, **kwargs, &block)
      action ||= block
      retry_policy = kwargs[:retry] if retry_policy.nil? && kwargs.key?(:retry)
      input_schema = kwargs[:input] if input_schema.nil? && kwargs.key?(:input)
      timeout = TimeoutPolicy.coerce(timeout)

      if action.nil?
        raise ArgumentError, "Node #{name.inspect} requires a callable action (or a block)"
      end
      unless callable?(action)
        raise TypeError, "Node action must be callable (respond to #call) or a compiled graph: got #{action.class}"
      end

      if name.is_a?(String) || name.is_a?(Symbol)
        node_name = name.to_sym
      else
        action = name
        node_name = action.respond_to?(:name) && action.name ? action.name.to_sym : nil
        raise ArgumentError, "Node name must be provided if action is not named" if node_name.nil?
      end

      raise ArgumentError, "Node `#{node_name}` already present." if @nodes.key?(node_name)
      raise ArgumentError, "Node `#{node_name}` is reserved." if node_name == LangGraph::END || node_name == START

      [Constants::NS_SEP, Constants::NS_END].each do |char|
        if node_name.to_s.include?(char)
          raise ArgumentError, "'#{char}' is a reserved character and is not allowed in node names."
        end
      end

      ends = destinations
      resolved_input_schema = input_schema || @state_schema
      handler_node_name = nil
      if error_handler
        handler_node_name = :"__error_handler__#{node_name}"
        raise ArgumentError, "Auto-generated error handler node `#{handler_node_name}` already exists." if @nodes.key?(handler_node_name)

        @nodes[handler_node_name] = NodeSpec.new(
          runnable: error_handler, metadata: nil, input_schema: resolved_input_schema,
          retry_policy: nil, cache_policy: nil, is_error_handler: true
        )
      end

      @nodes[node_name] = NodeSpec.new(
        runnable: action, metadata: metadata, input_schema: resolved_input_schema,
        retry_policy: retry_policy, cache_policy: cache_policy,
        error_handler_node: handler_node_name, ends: ends, defer: defer,
        timeout: timeout, trace_policy: trace_policy
      )
      add_schema(input_schema) if input_schema
      self
    end

    def add_edge(start_key, end_key)
      if start_key.is_a?(String) || start_key.is_a?(Symbol)
        start_sym = LangGraph.name_to_sym(start_key)
        end_sym = LangGraph.name_to_sym(end_key)
        raise ArgumentError, "END cannot be a start node" if start_sym == LangGraph::END
        raise ArgumentError, "START cannot be an end node" if end_sym == START
        raise ArgumentError, "Need to add_node `#{start_sym}` first" unless @nodes.key?(start_sym) || start_sym == START
        raise ArgumentError, "Need to add_node `#{end_sym}` first" unless @nodes.key?(end_sym) || end_sym == LangGraph::END

        @edges.add([start_sym, end_sym])
        return self
      end

      starts = Array(start_key).map { |s| LangGraph.name_to_sym(s) }
      end_sym = LangGraph.name_to_sym(end_key)
      starts.each do |start|
        raise ArgumentError, "END cannot be a start node" if start == LangGraph::END
        raise ArgumentError, "Need to add_node `#{start}` first" unless @nodes.key?(start)
      end
      raise ArgumentError, "START cannot be an end node" if end_sym == START
      raise ArgumentError, "Need to add_node `#{end_sym}` first" unless end_sym == LangGraph::END || @nodes.key?(end_sym)

      @waiting_edges.add([starts, end_sym])
      self
    end

    def add_conditional_edges(source, path = nil, path_map = nil, &block)
      path ||= block
      raise ArgumentError, "add_conditional_edges requires a callable path (or a block)" if path.nil?
      raise TypeError, "path must be callable" unless callable?(path)

      source = LangGraph.name_to_sym(source)
      base_name = path.respond_to?(:name) && path.respond_to?(:name) && path.is_a?(Method) && path.name ? path.name.to_s : "condition"
      name = base_name
      if @branches[source].key?(name)
        i = 1
        name = "#{base_name}_#{i}" while @branches[source].key?(name) && (i += 1)
      end
      ends =
        case path_map
        when Hash
          path_map.each_with_object({}) { |(k, v), h| h[k.is_a?(String) ? k.to_sym : k] = LangGraph.name_to_sym(v) }
        when Array
          path_map.each_with_object({}) { |v, h| s = LangGraph.name_to_sym(v); h[s] = s }
        when nil
          nil
        else
          raise ArgumentError, "path_map must be a Hash, Array or nil"
        end
      @branches[source][name] = BranchSpec.new(path: path, ends: ends, input_schema: nil)
      self
    end

    def add_sequence(nodes)
      raise ArgumentError, "Sequence requires at least one node." if nodes.nil? || nodes.empty?

      previous_name = nil
      nodes.each do |entry|
        if entry.is_a?(Array) && entry.size == 2
          name, action = entry
          name = LangGraph.name_to_sym(name)
        else
          action = entry
          name = action.respond_to?(:name) && action.name ? action.name.to_sym : nil
          raise ArgumentError, "Node name must be provided for unnamed callables in add_sequence" if name.nil?
        end
        raise ArgumentError, "Node names must be unique: node with the name '#{name}' already exists." if @nodes.key?(name)

        add_node(name, action)
        add_edge(previous_name, name) if previous_name
        previous_name = name
      end
      self
    end

    def set_entry_point(key)
      add_edge(START, key)
    end

    def set_conditional_entry_point(path = nil, path_map = nil, &block)
      add_conditional_edges(START, path, path_map, &block)
    end

    def set_finish_point(key)
      add_edge(key, LangGraph::END)
    end

    def validate(interrupt: nil)
      all_edges = @edges.to_a + @waiting_edges.flat_map { |starts, end_node| starts.map { |s| [s, end_node] } }
      all_sources = Set.new(all_edges.map(&:first))
      @branches.each_key { |start| all_sources.add(start) }
      @nodes.each { |name, spec| all_sources.add(name) if spec.ends && !empty_ends?(spec.ends) }

      all_sources.each do |source|
        unless @nodes.key?(source) || source == START
          raise ArgumentError, "Found edge starting at unknown node '#{source}'"
        end
      end
      unless all_sources.include?(START)
        raise ArgumentError, "Graph must have an entrypoint: add at least one edge from START to another node"
      end

      all_targets = Set.new(all_edges.map(&:last))
      @branches.each do |start, branches|
        branches.each do |cond, branch|
          if branch.ends
            branch.ends.each_value do |target|
              unless @nodes.key?(target) || target == LangGraph::END
                raise ArgumentError, "At '#{start}' node, '#{cond}' branch found unknown target '#{target}'"
              end
              all_targets.add(target)
            end
          else
            all_targets.add(LangGraph::END)
            @nodes.each_key { |node| all_targets.add(node) unless node == start }
          end
        end
      end
      @nodes.each_value do |spec|
        next unless spec.ends && !empty_ends?(spec.ends)

        ends_list = spec.ends.is_a?(Hash) ? spec.ends.keys : Array(spec.ends)
        ends_list.each do |target|
          target = LangGraph.name_to_sym(target)
          unless @nodes.key?(target) || target == LangGraph::END
            raise ArgumentError, "Found edge ending at unknown node `#{target}`"
          end
          all_targets.add(target)
        end
      end
      all_targets.each do |target|
        unless @nodes.key?(target) || target == LangGraph::END
          raise ArgumentError, "Found edge ending at unknown node `#{target}`"
        end
      end
      if interrupt
        Array(interrupt).each do |node|
          node = LangGraph.name_to_sym(node)
          raise ArgumentError, "Interrupt node `#{node}` not found" unless @nodes.key?(node)
        end
      end
      @compiled = true
      self
    end

    def compile(checkpointer: nil, cache: nil, store: nil, interrupt_before: nil,
                interrupt_after: nil, debug: false, name: nil, **_kwargs)
      checkpointer = LangGraph.ensure_valid_checkpointer(checkpointer)
      interrupt_before = normalize_interrupt_list(interrupt_before)
      interrupt_after = normalize_interrupt_list(interrupt_after)

      interrupt_nodes = []
      interrupt_nodes.concat(interrupt_before) unless interrupt_before == ALL
      interrupt_nodes.concat(interrupt_after) unless interrupt_after == ALL
      validate(interrupt: interrupt_nodes)

      output_channels = begin
        chans = schema_channel_hash(@output_schema).reject { |_, v| Managed.is_managed_value?(v) }
        if chans.size == 1 && chans.key?(ROOT)
          ROOT
        else
          chans.keys
        end
      end
      stream_channels =
        if @channels.size == 1 && @channels.key?(ROOT)
          ROOT
        else
          @channels.keys
        end

      apply_node_defaults!

      all_channels = @channels.merge(@managed)
      all_channels[START] = Channels::EphemeralValue.new(key: START)
      node_error_handler_map = {}
      @nodes.each do |node_name, spec|
        next if spec.is_error_handler || spec.error_handler_node.nil?

        node_error_handler_map[node_name] = spec.error_handler_node
      end

      compiled = CompiledStateGraph.new(
        builder: self,
        nodes: {},
        channels: all_channels,
        input_channels: START,
        stream_mode: "updates",
        output_channels: output_channels,
        stream_channels: stream_channels,
        checkpointer: checkpointer,
        interrupt_before_nodes: interrupt_before,
        interrupt_after_nodes: interrupt_after,
        auto_validate: false,
        debug: debug,
        store: store,
        cache: cache,
        node_error_handler_map: node_error_handler_map,
        name: name || "LangGraph"
      )

      compiled.attach_node(START, nil)
      @nodes.each { |key, spec| compiled.attach_node(key, spec) }
      @edges.each { |start_node, end_node| compiled.attach_edge(start_node, end_node) }
      @waiting_edges.each { |starts, end_node| compiled.attach_edge(starts, end_node) }
      @branches.each do |start_node, branches|
        branches.each { |branch_name, branch| compiled.attach_branch(start_node, branch_name, branch) }
      end

      compiled.validate
    end

    # @api private
    def schema_channel_entries(schema, allow_managed: true)
      if schema.is_a?(Class) && schema <= LangGraph::State
        schema.schema_channels(allow_managed: allow_managed)
      else
        [{ ROOT => Channels::LastValue.new(key: ROOT) }, {}]
      end
    end

    # @api private
    def schema_channel_hash(schema, allow_managed: true)
      schema_channel_entries(schema, allow_managed: allow_managed)[0]
    end

    # @api private
    def schema_keys(schema, allow_managed: true)
      chans, mgds = schema_channel_entries(schema, allow_managed: allow_managed)
      chans.keys + mgds.keys
    end

    private

    def callable?(obj)
      obj.respond_to?(:call) || obj.is_a?(LangGraph::Pregel)
    end

    def empty_ends?(ends)
      ends.nil? || (ends.respond_to?(:empty?) && ends.empty?)
    end

    def normalize_interrupt_list(value)
      return value if value == ALL || value == "*"
      return [] if value.nil?

      Array(value).map { |v| LangGraph.name_to_sym(v) }
    end

    def add_schema(schema, allow_managed: true)
      return if @schemas.key?(schema)

      chans, mgds = schema_channel_entries(schema, allow_managed: allow_managed)
      @schemas[schema] = chans.merge(mgds)
      chans.each do |key, channel|
        if @channels.key?(key)
          if @channels[key] != channel && !channel.is_a?(Channels::LastValue)
            raise ArgumentError, "Channel '#{key}' already exists with a different type"
          end
        else
          @channels[key] = channel
        end
      end
      mgds.each do |key, managed|
        if @managed.key?(key)
          raise ArgumentError, "Managed value '#{key}' already exists with a different type" if @managed[key] != managed
        else
          @managed[key] = managed
        end
      end
    end

    def apply_node_defaults!
      defaults = @node_defaults
      default_handler_name = nil
      if defaults.error_handler
        if @nodes.key?(DEFAULT_ERROR_HANDLER_NODE)
          raise ArgumentError, "Auto-generated default error handler node `#{DEFAULT_ERROR_HANDLER_NODE}` already exists."
        end

        default_handler_name = DEFAULT_ERROR_HANDLER_NODE
        @nodes[default_handler_name] = NodeSpec.new(
          runnable: defaults.error_handler, metadata: nil, input_schema: @state_schema,
          retry_policy: nil, cache_policy: nil, is_error_handler: true
        )
      end
      @nodes.each_value do |spec|
        if !spec.is_error_handler && default_handler_name && spec.error_handler_node.nil?
          spec.error_handler_node = default_handler_name
        end
        spec.retry_policy = defaults.retry_policy if defaults.retry_policy && spec.retry_policy.nil?
        if !spec.is_error_handler && defaults.cache_policy && spec.cache_policy.nil?
          spec.cache_policy = defaults.cache_policy
        end
        spec.timeout = defaults.timeout if defaults.timeout && spec.timeout.nil?
      end
    end
  end

  # A compiled StateGraph: a Pregel runtime specialised for state channels.
  class CompiledStateGraph < Pregel
    attr_reader :builder

    def initialize(builder:, **kwargs)
      super(**kwargs)
      @builder = builder
    end

    # @api private
    def attach_node(key, node_spec)
      key = LangGraph.name_to_sym(key)
      output_keys =
        if key == START
          @builder.schema_channel_hash(@builder.input_schema).reject { |_, v| Managed.is_managed_value?(v) }.keys
        else
          @builder.channels.keys + @builder.managed.keys
        end
      output_key_set = output_keys.to_set
      root_writer = output_keys == [ROOT]

      get_updates = lambda do |input|
        get_state_updates(input, output_keys, output_key_set, root_writer)
      end
      write_entries = [
        Pregel::ChannelWriteTupleEntry.new(get_updates),
        Pregel::ChannelWriteTupleEntry.new(method(:control_branch), static: nil)
      ]

      if key == START
        @nodes[key] = PregelNode.new(
          tags: [Constants::TAG_HIDDEN], triggers: [START], channels: START,
          writers: [Pregel::ChannelWrite.new(write_entries)]
        )
      elsif node_spec
        input_schema = node_spec.input_schema || @builder.state_schema
        input_fields = @builder.schema_keys(input_schema)
        single_input = input_fields.size == 1 && input_fields[0] == ROOT
        input_channels = single_input ? ROOT : input_fields
        branch_channel = :"branch:to:#{key}"
        @channels[branch_channel] =
          if node_spec.defer
            Channels::LastValueAfterFinish.new(key: branch_channel)
          else
            Channels::EphemeralValue.new(key: branch_channel, guard: false)
          end
        @nodes[key] = PregelNode.new(
          triggers: [branch_channel],
          channels: input_channels,
          writers: [Pregel::ChannelWrite.new(write_entries)],
          metadata: node_spec.metadata,
          retry_policy: node_spec.retry_policy,
          cache_policy: node_spec.cache_policy,
          is_error_handler: node_spec.is_error_handler,
          error_handler_node: node_spec.error_handler_node,
          bound: node_spec.runnable,
          timeout: node_spec.timeout,
          trace_policy: node_spec.trace_policy
        )
      else
        raise RuntimeError, "Node spec required for #{key}"
      end
      self
    end

    # @api private
    def attach_edge(starts, end_node)
      end_node = LangGraph.name_to_sym(end_node)
      if starts.is_a?(Symbol) || starts.is_a?(String)
        starts = LangGraph.name_to_sym(starts)
        unless end_node == LangGraph::END
          @nodes[starts].writers << Pregel::ChannelWrite.new(
            [Pregel::ChannelWriteEntry.new(:"branch:to:#{end_node}", nil)]
          )
        end
      elsif end_node != LangGraph::END
        starts = Array(starts).map { |s| LangGraph.name_to_sym(s) }
        channel_name = :"join:#{starts.join('+')}:#{end_node}"
        @channels[channel_name] =
          if @builder.nodes[end_node] && @builder.nodes[end_node].defer
            Channels::NamedBarrierValueAfterFinish.new(names: starts, key: channel_name)
          else
            Channels::NamedBarrierValue.new(names: starts, key: channel_name)
          end
        @nodes[end_node].triggers << channel_name
        starts.each do |start|
          @nodes[start].writers << Pregel::ChannelWrite.new(
            [Pregel::ChannelWriteEntry.new(channel_name, start)]
          )
        end
      end
      self
    end

    # @api private
    def attach_branch(start, _name, branch, with_reader: true)
      start = LangGraph.name_to_sym(start)
      reader = nil
      if with_reader
        schema = branch.input_schema ||
                 (@builder.nodes.key?(start) ? @builder.nodes[start].input_schema : @builder.state_schema)
        chans = @builder.schema_keys(schema)
        select = chans.size == 1 && chans[0] == ROOT ? ROOT : chans
        reader = lambda do |config|
          read_fn = config[Constants::CONF][Constants::CONFIG_KEY_READ]
          read_fn.call(select, true)
        end
      end
      runner = BranchRunner.new(path: branch.path, ends: branch.ends, reader: reader, input_schema: branch.input_schema)
      @nodes[start].writers << runner
      self
    end

    private

    def get_state_updates(input, output_keys, output_key_set, root_writer)
      return nil if input.nil?

      if root_writer
        if input.is_a?(Command)
          return [] if input.graph == Command::PARENT

          return root_command_tuples(input)
        elsif input.is_a?(Array) && !input.empty? && input.any? { |i| i.is_a?(Command) }
          updates = []
          input.each do |i|
            if i.is_a?(Command)
              next if i.graph == Command::PARENT

              updates.concat(root_command_tuples(i))
            else
              updates << [ROOT, i]
            end
          end
          return updates
        else
          return [[ROOT, input]]
        end
      end

      case input
      when Hash
        input.filter_map do |k, v|
          kk = k.respond_to?(:to_sym) ? k.to_sym : k
          [kk, v] if output_key_set.include?(kk)
        end
      when Command
        return nil if input.graph == Command::PARENT

        input.update_as_tuples.select { |k, _| output_key_set.include?(k) }
      when Array
        if !input.empty? && input.any? { |i| i.is_a?(Command) }
          updates = []
          input.each do |i|
            if i.is_a?(Command)
              next if i.graph == Command::PARENT

              updates.concat(i.update_as_tuples.select { |k, _| output_key_set.include?(k) })
            else
              updates.concat(get_state_updates(i, output_keys, output_key_set, false) || [])
            end
          end
          updates
        else
          raise InvalidUpdateError,
                LangGraph.create_error_message(
                  message: "Expected Hash (or Command), got #{input.inspect}",
                  error_code: ErrorCode::INVALID_GRAPH_NODE_RETURN_VALUE
                )
        end
      else
        if input.respond_to?(:to_state_hash)
          input.to_state_hash.filter_map do |k, v|
            kk = k.to_sym
            [kk, v] if output_key_set.include?(kk)
          end
        else
          raise InvalidUpdateError,
                LangGraph.create_error_message(
                  message: "Expected Hash (or Command), got #{input.inspect}",
                  error_code: ErrorCode::INVALID_GRAPH_NODE_RETURN_VALUE
                )
        end
      end
    end

    def root_command_tuples(cmd)
      update = cmd.update
      return [] if update.nil?

      if update.is_a?(Array) && !update.empty? &&
         update.all? { |t| t.is_a?(Array) && t.size == 2 && t[0] == ROOT }
        update
      elsif update.respond_to?(:to_state_hash)
        [[ROOT, update.to_state_hash]]
      else
        [[ROOT, update]]
      end
    end

    def control_branch(value)
      return [[Constants::TASKS, value]] if value.is_a?(Send)

      commands = []
      if value.is_a?(Command)
        commands << value
      elsif value.is_a?(Array)
        value.each { |cmd| commands << cmd if cmd.is_a?(Command) }
      end
      rtn = []
      commands.each do |command|
        raise ParentCommand.new(command) if command.graph == Command::PARENT

        goto = command.goto
        goto_list = goto.is_a?(Array) ? goto : [goto]
        goto_list.compact.each do |go|
          if go.is_a?(Send)
            rtn << [Constants::TASKS, go]
          elsif (go.is_a?(String) || go.is_a?(Symbol)) && go.to_sym != LangGraph::END
            rtn << [:"branch:to:#{go}", nil]
          end
        end
      end
      rtn
    end
  end
end
