# frozen_string_literal: true

require "securerandom"
require "json"
require "socket"
require "timeout"

module LangGraph
  # Normalize a node/channel name to a Symbol.
  # @api private
  def self.name_to_sym(name)
    name.is_a?(Symbol) ? name : name.to_s.to_sym
  end

  # Deep copy plain data structures (hashes/arrays/strings). Other objects are
  # returned as-is unless they respond to `deep_copy`.
  # @api private
  def self.deep_copy(obj)
    case obj
    when Hash
      obj.each_with_object({}) { |(k, v), h| h[deep_copy(k)] = deep_copy(v) }
    when Array
      obj.map { |v| deep_copy(v) }
    when String
      obj.dup
    else
      obj.respond_to?(:deep_copy) ? obj.deep_copy : obj
    end
  end

  # Symbolize keys of a hash recursively (used for user supplied config/state).
  # @api private
  def self.deep_symbolize(obj)
    case obj
    when Hash
      obj.each_with_object({}) { |(k, v), h| h[k.respond_to?(:to_sym) ? k.to_sym : k] = deep_symbolize(v) }
    when Array
      obj.map { |v| deep_symbolize(v) }
    else
      obj
    end
  end

  # Validate a checkpointer argument.
  def self.ensure_valid_checkpointer(checkpointer)
    return checkpointer if [nil, true, false].include?(checkpointer)
    return checkpointer if checkpointer.is_a?(LangGraph::Checkpoint::BaseCheckpointSaver)

    raise TypeError,
          "Invalid checkpointer provided. Expected an instance of " \
          "`LangGraph::Checkpoint::BaseCheckpointSaver`, `true`, `false`, or `nil`. " \
          "Received #{checkpointer.class}."
  end

  # Default cache key function: a deterministic digest of the arguments.
  def self.default_cache_key(*args, **kwargs)
    frozen = begin
      JSON.generate([args, kwargs].inspect)
    rescue StandardError
      [args, kwargs].inspect
    end
    digest128(frozen)
  end

  @uuid6_mutex = Mutex.new
  @last_v6_timestamp = nil

  # Time-ordered UUID version 6 (monotonic within the process).
  def self.uuid6(clock_seq: nil)
    @uuid6_mutex.synchronize do
      now_ns = Process.clock_gettime(Process::CLOCK_REALTIME, :nanosecond)
      # 100-ns intervals between 1582-10-15 and 1970-01-01.
      timestamp = (now_ns / 100) + 0x01B21DD213814000
      if @last_v6_timestamp && timestamp <= @last_v6_timestamp
        timestamp = @last_v6_timestamp + 1
      end
      @last_v6_timestamp = timestamp
      clock_seq = SecureRandom.random_number(0x4000) if clock_seq.nil?
      node = SecureRandom.random_number(0x1_0000_0000_0000)
      time_high_mid = (timestamp >> 12) & 0xFFFF_FFFF_FFFF
      time_low = timestamp & 0x0FFF
      hex = format("%012x%04x%04x%012x",
                   time_high_mid,
                   0x6000 | time_low,
                   0x8000 | (clock_seq & 0x3FFF),
                   node)
      "#{hex[0, 8]}-#{hex[8, 4]}-#{hex[12, 4]}-#{hex[16, 4]}-#{hex[20, 12]}"
    end
  end

  # A message or packet to send to a specific node in the graph.
  class Send
    attr_reader :node, :arg, :timeout

    def initialize(node, arg, timeout: nil)
      @node = LangGraph.name_to_sym(node)
      @arg = arg
      @timeout = TimeoutPolicy.coerce(timeout)
    end

    def ==(other)
      other.is_a?(Send) && node == other.node && arg == other.arg && timeout == other.timeout
    end
    alias eql? ==

    def hash
      [node, arg, timeout].hash
    end

    def inspect
      if timeout.nil?
        "Send(node=#{node.inspect}, arg=#{arg.inspect})"
      else
        "Send(node=#{node.inspect}, arg=#{arg.inspect}, timeout=#{timeout.inspect})"
      end
    end
    alias to_s inspect

    def to_h
      { node: node, arg: arg, timeout: timeout }
    end
  end

  # Bypass a reducer and write the wrapped value directly to a
  # BinaryOperatorAggregate channel.
  class Overwrite
    attr_reader :value

    def initialize(value)
      @value = value
    end

    def type
      "__overwrite__"
    end

    def ==(other)
      other.is_a?(Overwrite) && value == other.value
    end

    def inspect
      "Overwrite(value=#{value.inspect})"
    end

    def to_h
      { value: value, type: "__overwrite__" }
    end
  end

  # One or more commands to update the graph's state and send messages to nodes.
  class Command
    PARENT = "__parent__"

    attr_reader :graph, :update, :resume, :goto

    def initialize(graph: nil, update: nil, resume: nil, goto: [])
      @graph = graph
      @update = update
      @resume = resume
      @goto = goto
    end

    def parent?
      graph == PARENT
    end

    # @api private
    def update_as_tuples
      case update
      when nil
        []
      when Hash
        update.map { |k, v| [LangGraph.name_to_sym(k), v] }
      when Array
        if update.all? { |t| t.is_a?(Array) && t.size == 2 && (t[0].is_a?(String) || t[0].is_a?(Symbol)) }
          update.map { |k, v| [LangGraph.name_to_sym(k), v] }
        else
          [[ROOT, update]]
        end
      else
        if update.respond_to?(:to_state_hash)
          update.to_state_hash.map { |k, v| [LangGraph.name_to_sym(k), v] }
        else
          [[ROOT, update]]
        end
      end
    end

    def inspect
      parts = []
      parts << "graph=#{graph.inspect}" if graph
      parts << "update=#{update.inspect}" if update
      parts << "resume=#{resume.inspect}" unless resume.nil?
      parts << "goto=#{goto.inspect}" unless goto.nil? || goto == []
      "Command(#{parts.join(', ')})"
    end
    alias to_s inspect
  end

  # Information about an interrupt that occurred in a node.
  class Interrupt
    DEFAULT_ID = "placeholder-id"

    attr_reader :value, :id, :response_schema

    def initialize(value:, id: DEFAULT_ID, response_schema: nil)
      @value = value
      @id = id
      @response_schema = response_schema
    end

    def self.from_ns(value, ns, response_schema: nil)
      new(value: value, id: LangGraph.interrupt_id(ns, 0), response_schema: response_schema)
    end

    def to_h
      { value: value, id: id, response_schema: response_schema }
    end

    def ==(other)
      other.is_a?(Interrupt) && value == other.value && id == other.id &&
        response_schema == other.response_schema
    end
    alias eql? ==

    def hash
      [value, id, response_schema].hash
    end

    def inspect
      "Interrupt(value=#{value.inspect}, id=#{id.inspect}, response_schema=#{response_schema.inspect})"
    end
    alias to_s inspect
  end

  # @api private
  def self.interrupt_id(ns, answered)
    key = answered.to_i.positive? ? "#{ns}#{Constants::NS_SEP}#{answered}" : ns.to_s
    digest128(key)
  end

  # Configuration for retrying nodes.
  class RetryPolicy
    RETRYABLE_ERRNOS = [
      Errno::ECONNRESET::Errno, Errno::ECONNREFUSED::Errno, Errno::ETIMEDOUT::Errno,
      Errno::EPIPE::Errno, Errno::EHOSTUNREACH::Errno, Errno::ENETUNREACH::Errno
    ].freeze

    DEFAULT_RETRY_ON = lambda do |exc|
      return true if exc.is_a?(SocketError) || exc.is_a?(Timeout::Error)
      return RETRYABLE_ERRNOS.include?(exc.errno) if exc.is_a?(SystemCallError)

      case exc
      when ArgumentError, TypeError, ZeroDivisionError, FloatDomainError,
           NameError, NoMethodError, RuntimeError, StopIteration, IOError, EOFError,
           RegexpError, IndexError, KeyError, FrozenError, EncodingError
        false
      else
        true
      end
    end

    attr_reader :initial_interval, :backoff_factor, :max_interval, :max_attempts, :jitter, :retry_on

    def initialize(initial_interval: 0.5, backoff_factor: 2.0, max_interval: 128.0,
                   max_attempts: 3, jitter: true, retry_on: DEFAULT_RETRY_ON)
      @initial_interval = initial_interval
      @backoff_factor = backoff_factor
      @max_interval = max_interval
      @max_attempts = max_attempts
      @jitter = jitter
      @retry_on = retry_on
    end

    def retry_on?(exc)
      case retry_on
      when Class
        exc.is_a?(retry_on)
      when Array
        retry_on.any? { |klass| exc.is_a?(klass) }
      else
        if retry_on.respond_to?(:call)
          arity = retry_on.respond_to?(:arity) ? retry_on.arity : 1
          arity == 0 ? retry_on.call : retry_on.call(exc)
        else
          true
        end
      end
    end

    def inspect
      "RetryPolicy(initial_interval=#{initial_interval}, backoff_factor=#{backoff_factor}, " \
        "max_interval=#{max_interval}, max_attempts=#{max_attempts}, jitter=#{jitter})"
    end

    # Coerce a value into an array of RetryPolicy.
    # @api private
    def self.coerce(value)
      value = [value] unless value.is_a?(Array)
      value.compact
    end
  end

  # Configuration for caching nodes.
  class CachePolicy
    attr_reader :key_func, :ttl

    def initialize(key_func: nil, ttl: nil)
      @key_func = key_func || ->(*args, **kwargs) { LangGraph.default_cache_key(*args, **kwargs) }
      @ttl = ttl
    end

    def key(*args, **kwargs)
      case key_func.arity
      when 0 then key_func.call
      when 1
        if kwargs.empty?
          key_func.call(args.size == 1 ? args[0] : args)
        else
          key_func.call(args[0], **kwargs)
        end
      else
        key_func.call(*args, **kwargs)
      end
    end
  end

  # Configuration for timing out node attempts.
  class TimeoutPolicy
    attr_reader :run_timeout, :idle_timeout, :refresh_on

    def initialize(run_timeout: nil, idle_timeout: nil, refresh_on: "auto")
      @run_timeout = run_timeout
      @idle_timeout = idle_timeout
      @refresh_on = refresh_on.to_s
    end

    def self.coerce(value)
      return nil if value.nil?
      return value if value.is_a?(TimeoutPolicy)

      value = new(run_timeout: value)
      raise ArgumentError, "run_timeout must be greater than 0" unless value.run_timeout.nil? || value.run_timeout > 0

      value
    end

    def to_h
      { run_timeout: run_timeout, idle_timeout: idle_timeout, refresh_on: refresh_on }
    end
  end

  # Configuration for how a node's run is traced.
  class TracePolicy
    attr_reader :process_inputs, :process_outputs

    def initialize(process_inputs: nil, process_outputs: nil)
      @process_inputs = process_inputs
      @process_outputs = process_outputs
    end
  end

  # Helper for TracePolicy: records an empty payload.
  def self.omit_payload(_value)
    {}
  end

  # A task in a Pregel execution step.
  class PregelTask
    attr_reader :id, :name, :path, :error, :interrupts, :state, :result

    def initialize(id, name, path, error: nil, interrupts: [], state: nil, result: nil)
      @id = id
      @name = name
      @path = path
      @error = error
      @interrupts = interrupts
      @state = state
      @result = result
    end

    def inspect
      "PregelTask(id=#{id.inspect}, name=#{name.inspect})"
    end
  end

  # Cache key for a task.
  CacheKey = Struct.new(:ns, :key, :ttl, keyword_init: true)

  # A task ready to be executed by the runner.
  class PregelExecutableTask
    attr_reader :name, :input, :proc, :writes, :config, :triggers, :retry_policy,
                :cache_key, :id, :path, :writers, :subgraphs, :timeout

    def initialize(name:, input:, proc:, writes:, config:, triggers:, retry_policy:,
                   cache_key:, id:, path:, writers: [], subgraphs: [], timeout: nil)
      @name = name
      @input = input
      @proc = proc
      @writes = writes
      @config = config
      @triggers = triggers
      @retry_policy = retry_policy
      @cache_key = cache_key
      @id = id
      @path = path
      @writers = writers
      @subgraphs = subgraphs
      @timeout = timeout
    end

    def inspect
      "PregelExecutableTask(name=#{name.inspect}, id=#{id.inspect})"
    end
  end

  # Snapshot of the state of the graph at the beginning of a step.
  class StateSnapshot
    attr_reader :values, :next, :config, :metadata, :created_at, :parent_config,
                :tasks, :interrupts

    def initialize(values:, config:, metadata:, created_at:, parent_config:,
                   tasks:, interrupts:, next_nodes: [], **opts)
      @values = values
      @next = opts.key?(:next) ? opts[:next] : next_nodes
      @config = config
      @metadata = metadata
      @created_at = created_at
      @parent_config = parent_config
      @tasks = tasks
      @interrupts = interrupts
    end

    alias_method :next_nodes, :next

    def inspect
      "#<LangGraph::StateSnapshot values=#{values.inspect} next=#{self.next.inspect}>"
    end
  end

  # A state update for update_state/bulk_update_state.
  StateUpdate = Struct.new(:values, :as_node, :task_id, keyword_init: true)

  # Typed container returned by invoke()/stream() with version="v2".
  class GraphOutput
    attr_reader :value, :interrupts

    def initialize(value:, interrupts: [])
      @value = value
      @interrupts = interrupts
    end

    def [](key)
      return interrupts if key == Constants::INTERRUPT
      return value[key] if value.is_a?(Hash)
      return value.public_send(key) if value.respond_to?(key)

      raise KeyError, "key not found: #{key.inspect}"
    end

    def key?(key)
      return !interrupts.empty? if key == Constants::INTERRUPT
      return value.key?(key) if value.is_a?(Hash)

      value.respond_to?(key)
    end
    alias include? key?

    def ==(other)
      other.is_a?(GraphOutput) && value == other.value && interrupts == other.interrupts
    end
  end

  # @api private
  def self.coerce_timeout_policy(value)
    TimeoutPolicy.coerce(value)
  end
end
