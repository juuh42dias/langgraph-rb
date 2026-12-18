# frozen_string_literal: true

module LangGraph
  class Pregel
    # Status of one task, read from the writes recorded for its superstep.
    class TaskStatus
      attr_reader :output, :interrupts, :error

      def initialize(output: [], interrupts: [], error: nil)
        @output = output
        @interrupts = interrupts
        @error = error
      end

      def finished?
        !@output.empty?
      end
      alias finished finished?

      def pending_interrupts
        finished? ? [] : @interrupts
      end
    end

    module TaskStatusReader
      CONTROL_WRITES = [
        Constants::ERROR, Constants::ERROR_SOURCE_NODE, Constants::INTERRUPT, Constants::RESUME
      ].freeze

      module_function

      # pending_writes: Array of [task_id, channel, value]
      def read_task_statuses(pending_writes)
        output = {}
        interrupts = {}
        errors = {}
        (pending_writes || []).each do |task_id, channel, value|
          next if task_id == Constants::NULL_TASK_ID

          output[task_id] ||= []
          if channel == Constants::INTERRUPT
            (interrupts[task_id] ||= []).concat(value.is_a?(Array) ? value : [value])
          elsif channel == Constants::ERROR
            errors[task_id] = value
          elsif !CONTROL_WRITES.include?(channel)
            output[task_id] << [channel, value]
          end
        end
        result = {}
        output.each do |task_id, task_output|
          result[task_id] = TaskStatus.new(
            output: task_output,
            interrupts: interrupts[task_id] || [],
            error: errors[task_id]
          )
        end
        result
      end
    end
  end
end
