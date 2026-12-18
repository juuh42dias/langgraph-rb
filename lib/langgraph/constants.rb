# frozen_string_literal: true

module LangGraph
  # Internal constants used by the Pregel runtime.
  # All channel names, node names and configurable keys are symbols.
  module Constants
    # --- Public constants ---
    TAG_NOSTREAM = :nostream
    TAG_HIDDEN = :"langsmith:hidden"
    const_set(:END, :__end__)
    START = :__start__

    # --- Reserved write keys ---
    INPUT = :__input__
    INTERRUPT = :__interrupt__
    RESUME = :__resume__
    ERROR = :__error__
    ERROR_SOURCE_NODE = :__error_source_node__
    NO_WRITES = :__no_writes__
    TASKS = :__pregel_tasks
    RETURN = :__return__
    PREVIOUS = :__previous__
    SNAPSHOT_BUMPS = :__snapshot_bumps__
    SCHEDULED = :__scheduled__

    # --- Reserved cache namespaces ---
    CACHE_NS_WRITES = :__pregel_ns_writes

    # --- Reserved config.configurable keys ---
    CONFIG_KEY_SEND = :__pregel_send
    CONFIG_KEY_READ = :__pregel_read
    CONFIG_KEY_READ_STATE = :__pregel_read_state
    CONFIG_KEY_CALL = :__pregel_call
    CONFIG_KEY_CHECKPOINTER = :__pregel_checkpointer
    CONFIG_KEY_STREAM = :__pregel_stream
    CONFIG_KEY_CACHE = :__pregel_cache
    CONFIG_KEY_RESUMING = :__pregel_resuming
    CONFIG_KEY_TASK_ID = :__pregel_task_id
    CONFIG_KEY_THREAD_ID = :thread_id
    CONFIG_KEY_CHECKPOINT_MAP = :checkpoint_map
    CONFIG_KEY_CHECKPOINT_ID = :checkpoint_id
    CONFIG_KEY_CHECKPOINT_NS = :checkpoint_ns
    CONFIG_KEY_NODE_FINISHED = :__pregel_node_finished
    CONFIG_KEY_SCRATCHPAD = :__pregel_scratchpad
    CONFIG_KEY_RUNNER_SUBMIT = :__pregel_runner_submit
    CONFIG_KEY_DURABILITY = :__pregel_durability
    CONFIG_KEY_RUNTIME = :__pregel_runtime
    CONFIG_KEY_RESUME_MAP = :__pregel_resume_map
    CONFIG_KEY_STRICT_RESUME = :__pregel_strict_resume
    CONFIG_KEY_NODE_ERROR = :__pregel_node_error
    CONFIG_KEY_GRAPH_LIFECYCLE = :__pregel_graph_lifecycle

    # --- Other constants ---
    PUSH = :__pregel_push
    PULL = :__pregel_pull
    ROOT = :__root__
    NS_SEP = "|"
    NS_END = ":"
    CONF = :configurable
    NULL_TASK_ID = "00000000-0000-0000-0000-000000000000"
    OVERWRITE = :__overwrite__

    WRITES_IDX_MAP = {
      ERROR => -1,
      SCHEDULED => -2,
      INTERRUPT => -3,
      RESUME => -4
    }.freeze

    CONTENT_WRITES = [INTERRUPT, RESUME, ERROR, ERROR_SOURCE_NODE].freeze

    RESERVED = [
      TAG_HIDDEN,
      INPUT, INTERRUPT, RESUME, ERROR, ERROR_SOURCE_NODE, NO_WRITES, SNAPSHOT_BUMPS,
      CONFIG_KEY_SEND, CONFIG_KEY_READ, CONFIG_KEY_CHECKPOINTER, CONFIG_KEY_STREAM,
      CONFIG_KEY_CHECKPOINT_MAP, CONFIG_KEY_RESUMING, CONFIG_KEY_TASK_ID,
      CONFIG_KEY_CHECKPOINT_ID, CONFIG_KEY_CHECKPOINT_NS, CONFIG_KEY_RESUME_MAP,
      CONFIG_KEY_STRICT_RESUME, PUSH, PULL, NS_SEP, NS_END, CONF
    ].freeze
  end

  include Constants

  START = Constants::START
  const_set(:END, Constants::END)
  TAG_NOSTREAM = Constants::TAG_NOSTREAM
  TAG_HIDDEN = Constants::TAG_HIDDEN

  # "Interrupt on all nodes" sentinel for interrupt_before / interrupt_after.
  ALL = "*"

  # The root channel name, used for schemas without fields (whole-state graphs).
  ROOT = Constants::ROOT

  # Sentinel for "no value".
  MISSING = Object.new.tap do |o|
    def o.inspect = "#<LangGraph::MISSING>"
    def o.to_s = "MISSING"
  end.freeze

  # @api private
  def self.digest128(str)
    require "digest"
    Digest::SHA256.hexdigest(str.to_s.b)[0, 32]
  end

  # Minimal logger used for warnings from the runtime (stdlib-free, so the
  # gem has no runtime dependencies).
  class SimpleLogger
    LEVELS = { debug: 0, info: 1, warn: 2, error: 3 }.freeze

    attr_reader :io

    def initialize(level = :warn, io = $stderr)
      @level = LEVELS.key?(level) ? LEVELS[level] : level.to_i
      @io = io
    end

    def level
      @level
    end

    def level=(value)
      @level = LEVELS.key?(value) ? LEVELS[value] : value.to_i
    end

    %i[debug info warn error].each do |lvl|
      define_method(lvl) do |message = nil, &blk|
        message = blk.call if message.nil? && blk
        return if LEVELS[lvl] < @level

        @io.puts("[#{lvl.to_s.upcase}] #{message}")
      end
    end
  end

  def self.logger
    @logger ||= SimpleLogger.new(:warn)
  end

  def self.logger=(logger)
    @logger = logger
  end

  # @api private
  def self.writes_sort_key(task_path)
    Array(task_path).map { |part| part.to_s }.join("/")
  end

  # Default recursion limit for graph runs.
  DEFAULT_RECURSION_LIMIT = 25
end
