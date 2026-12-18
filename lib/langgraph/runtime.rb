# frozen_string_literal: true

module LangGraph
  # Read-only execution info/metadata for the current thread/run/node.
  class ExecutionInfo
    ATTRS = %i[checkpoint_id checkpoint_ns task_id thread_id run_id node_attempt node_first_attempt_time].freeze
    attr_reader(*ATTRS)

    def initialize(checkpoint_id: nil, checkpoint_ns: nil, task_id: nil, thread_id: nil,
                   run_id: nil, node_attempt: 1, node_first_attempt_time: nil)
      @checkpoint_id = checkpoint_id
      @checkpoint_ns = checkpoint_ns
      @task_id = task_id
      @thread_id = thread_id
      @run_id = run_id
      @node_attempt = node_attempt
      @node_first_attempt_time = node_first_attempt_time
    end

    def patch(**overrides)
      values = to_h.merge(overrides)
      self.class.new(**values)
    end

    def to_h
      ATTRS.each_with_object({}) { |a, h| h[a] = public_send(a) }
    end

    def ==(other)
      other.is_a?(ExecutionInfo) && to_h == other.to_h
    end

    def inspect
      "#<LangGraph::ExecutionInfo #{to_h.map { |k, v| "#{k}=#{v.inspect}" }.join(' ')}>"
    end
  end

  # Metadata injected by LangGraph Server (nil in open-source runs).
  class ServerInfo
    attr_reader :assistant_id, :graph_id, :user

    def initialize(assistant_id:, graph_id:, user: nil)
      @assistant_id = assistant_id
      @graph_id = graph_id
      @user = user
    end
  end

  # Run-scoped control surface for cooperative draining.
  class RunControl
    def initialize
      @drain_reason = nil
    end

    def request_drain(reason = "shutdown")
      @drain_reason = reason
    end

    def drain_requested?
      !@drain_reason.nil?
    end
    alias drain_requested drain_requested?

    def drain_reason
      @drain_reason
    end
  end

  # Bundles run-scoped context and runtime utilities. Injected into nodes.
  #
  # @example
  #   builder.add_node(:greet) do |state, runtime:|
  #     { greeting: "Hello #{runtime.context[:name]}" }
  #   end
  class Runtime
    NOOP_WRITER = ->(_chunk) {}
    NOOP_HEARTBEAT = -> {}

    attr_reader :context, :store, :stream_writer, :heartbeat, :previous,
                :execution_info, :server_info, :control, :config

    def initialize(context: nil, store: nil, stream_writer: NOOP_WRITER,
                   heartbeat: NOOP_HEARTBEAT, previous: nil, execution_info: nil,
                   server_info: nil, control: nil, config: nil)
      @context = context
      @store = store
      @stream_writer = stream_writer || NOOP_WRITER
      @heartbeat = heartbeat || NOOP_HEARTBEAT
      @previous = previous
      @execution_info = execution_info
      @server_info = server_info
      @control = control
      @config = config
    end

    # Convenience: reading config keys directly from the runtime
    # (e.g. `runtime[:configurable][:thread_id]`).
    def [](key)
      @config && @config[key]
    end

    def merge(other)
      Runtime.new(
        context: other.context.nil? ? context : other.context,
        store: other.store || store,
        stream_writer: other.stream_writer.equal?(NOOP_WRITER) ? stream_writer : other.stream_writer,
        heartbeat: other.heartbeat.equal?(NOOP_HEARTBEAT) ? heartbeat : other.heartbeat,
        previous: other.previous.nil? ? previous : other.previous,
        execution_info: other.execution_info || execution_info,
        server_info: other.server_info || server_info,
        control: other.control || control,
        config: other.config || config
      )
    end

    def override(**overrides)
      attrs = {
        context: context, store: store, stream_writer: stream_writer,
        heartbeat: heartbeat, previous: previous, execution_info: execution_info,
        server_info: server_info, control: control, config: config
      }.merge(overrides)
      Runtime.new(**attrs)
    end

    def patch_execution_info(**overrides)
      raise RuntimeError, "Cannot patch execution_info before it has been set" if execution_info.nil?

      override(execution_info: execution_info.patch(**overrides))
    end

    def drain_requested?
      control ? control.drain_requested? : false
    end
    alias drain_requested drain_requested?

    def drain_reason
      control&.drain_reason
    end

    def inspect
      "#<LangGraph::Runtime context=#{context.inspect}>"
    end
  end

  DEFAULT_RUNTIME = Runtime.new.freeze
end
