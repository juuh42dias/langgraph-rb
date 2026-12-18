# frozen_string_literal: true

module LangGraph
  # Managed values are graph-state fields computed by the runtime for each task
  # instead of being stored in channels.
  module Managed
    class Base
      def self.get(_scratchpad)
        raise NotImplementedError
      end
    end

    # True when the current task runs in the last allowed step.
    class IsLastStepManager < Base
      def self.get(scratchpad)
        scratchpad.step == scratchpad.stop - 1
      end
    end

    # Number of steps remaining before the recursion limit is reached.
    class RemainingStepsManager < Base
      def self.get(scratchpad)
        scratchpad.stop - scratchpad.step
      end
    end

    IsLastStep = IsLastStepManager
    RemainingSteps = RemainingStepsManager

    REGISTRY = {
      is_last_step: IsLastStepManager,
      remaining_steps: RemainingStepsManager
    }.freeze

    def self.is_managed_value?(value)
      value.is_a?(Class) && value < Base
    end

    def self.resolve(spec)
      case spec
      when Symbol, String
        REGISTRY.fetch(spec.to_sym) { raise ArgumentError, "Unknown managed value: #{spec.inspect}" }
      else
        raise ArgumentError, "Invalid managed value: #{spec.inspect}" unless is_managed_value?(spec)

        spec
      end
    end
  end
end
