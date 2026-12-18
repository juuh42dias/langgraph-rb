# frozen_string_literal: true

module LangGraph
  class Pregel
    # Per-task scratchpad holding the step bounds, interrupt state, and
    # counters used for call/subgraph namespacing.
    class PregelScratchpad
      attr_reader :step, :stop, :resume, :call_counter, :interrupt_counter

      def initialize(step:, stop:, call_counter:, interrupt_counter:, resume:,
                     get_null_resume:, subgraph_counter:)
        @step = step
        @stop = stop
        @call_counter = call_counter
        @interrupt_counter = interrupt_counter
        @resume = resume
        @get_null_resume = get_null_resume
        @subgraph_counter = subgraph_counter
      end

      def get_null_resume(consume = false)
        @get_null_resume.call(consume)
      end

      def subgraph_counter
        @subgraph_counter.call
      end
    end

    # Lazy atomic counter (thread-safe increment).
    class AtomicCounter
      def initialize
        @value = 0
        @mutex = Mutex.new
      end

      def call
        @mutex.synchronize do
          v = @value
          @value += 1
          v
        end
      end
    end
  end
end
