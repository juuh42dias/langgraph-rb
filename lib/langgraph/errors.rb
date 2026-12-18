# frozen_string_literal: true

module LangGraph
  # Error codes appended to troubleshooting messages.
  module ErrorCode
    GRAPH_RECURSION_LIMIT = "GRAPH_RECURSION_LIMIT"
    INVALID_CONCURRENT_GRAPH_UPDATE = "INVALID_CONCURRENT_GRAPH_UPDATE"
    INVALID_GRAPH_NODE_RETURN_VALUE = "INVALID_GRAPH_NODE_RETURN_VALUE"
    MULTIPLE_SUBGRAPHS = "MULTIPLE_SUBGRAPHS"
    INVALID_CHAT_HISTORY = "INVALID_CHAT_HISTORY"
  end

  def self.create_error_message(message:, error_code:)
    "#{message}\nFor troubleshooting, visit: " \
      "https://docs.langchain.com/oss/python/langgraph/errors/#{error_code}"
  end

  # Raised when a channel is empty (never updated yet).
  class EmptyChannelError < StandardError; end

  # Base class for exceptions that bubble up through the graph runtime
  # (interrupts, parent commands, drains) instead of failing the run.
  class GraphBubbleUp < StandardError; end

  # Raised when a graph run exits early due to a drain request.
  class GraphDrained < GraphBubbleUp
    attr_reader :reason

    def initialize(reason = "shutdown")
      @reason = reason
      super("Graph drained: #{reason}")
    end
  end

  # Raised when the graph has exhausted the maximum number of steps.
  class GraphRecursionError < StandardError; end

  # Raised when attempting to update a channel with an invalid set of updates.
  class InvalidUpdateError < StandardError; end

  # Raised when a node raises LangGraph.interrupt.
  # Suppressed by the root graph and surfaced as an interrupt payload instead.
  class GraphInterrupt < GraphBubbleUp
    attr_reader :interrupts

    def initialize(interrupts = [])
      @interrupts = interrupts
      super("Graph interrupted")
    end
  end

  # Deprecated: use LangGraph.interrupt instead.
  class NodeInterrupt < GraphInterrupt
    def initialize(value, id: nil)
      if id.nil?
        super([Interrupt.new(value: value)])
      else
        super([Interrupt.new(value: value, id: id)])
      end
    end
  end

  # Raised when a Command targeting the parent graph bubbles up from a subgraph.
  class ParentCommand < GraphBubbleUp
    attr_reader :command

    def initialize(command)
      @command = command
      super("ParentCommand")
    end
  end

  # Raised when the graph receives an empty input.
  class EmptyInputError < StandardError; end

  # Raised when the executor is unable to find a task.
  class TaskNotFound < StandardError; end

  # Raised in strict resume mode when a resume doesn't match the pending interrupts.
  class UnknownInterruptError < StandardError
    attr_reader :reason, :interrupt_ids, :pending_ids

    def initialize(message, reason:, interrupt_ids: [], pending_ids: [])
      super(message)
      @reason = reason
      @interrupt_ids = interrupt_ids.map(&:to_s)
      @pending_ids = pending_ids.map(&:to_s)
    end
  end

  # Failure context passed to a node-level error handler.
  NodeError = Struct.new(:node, :error, keyword_init: true)

  # Raised when a node body itself raises a cancellation signal.
  class NodeCancelledError < StandardError
    attr_reader :node

    def initialize(node, message = nil)
      @node = node
      super(message || "Node #{node.inspect} was cancelled")
    end
  end

  # Raised when a node invocation exceeds one of its configured timeouts.
  class NodeTimeoutError < StandardError
    attr_reader :node, :timeout, :run_timeout, :idle_timeout, :elapsed, :kind

    def initialize(node, elapsed, kind:, idle_timeout: nil, run_timeout: nil)
      if kind == "idle" || kind == :idle
        raise ArgumentError, "idle_timeout is required when kind='idle'" if idle_timeout.nil?

        @timeout = idle_timeout
        message = "Node '#{node}' exceeded its idle timeout of #{format('%.3f', idle_timeout)}s " \
                  "without making progress (elapsed: #{format('%.3f', elapsed)}s)."
      elsif kind == "run" || kind == :run
        raise ArgumentError, "run_timeout is required when kind='run'" if run_timeout.nil?

        @timeout = run_timeout
        message = "Node '#{node}' exceeded its run timeout of #{format('%.3f', run_timeout)}s " \
                  "(elapsed: #{format('%.3f', elapsed)}s)."
      else
        raise ArgumentError, "kind must be 'idle' or 'run'"
      end
      super(message)
      @node = node
      @elapsed = elapsed
      @kind = kind.to_s
      @idle_timeout = idle_timeout
      @run_timeout = run_timeout
    end
  end
end
