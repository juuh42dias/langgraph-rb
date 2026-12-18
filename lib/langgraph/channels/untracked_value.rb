# frozen_string_literal: true

require_relative "base"

module LangGraph
  module Channels
    # Stores the last value received, never checkpointed.
    class UntrackedValue < BaseChannel
      attr_reader :guard

      def initialize(key: nil, guard: true, default: MISSING)
        super(nil, key: key)
        @guard = guard
        @value = default
      end

      def copy
        ch = self.class.new(key: key, guard: guard, default: @value)
        ch
      end

      def checkpoint
        MISSING
      end

      def from_checkpoint(_channel_checkpoint)
        self.class.new(key: key, guard: guard)
      end

      def update(values)
        return false if values.empty?

        if values.size != 1 && @guard
          raise InvalidUpdateError,
                "At key '#{key}': UntrackedValue(guard=true) can receive only one value per step. " \
                "Use guard=false if you want to store any one of multiple values."
        end

        @value = values[-1]
        true
      end

      def get
        raise EmptyChannelError if @value.equal?(MISSING)

        @value
      end

      def is_available?
        !@value.equal?(MISSING)
      end

      def ==(other)
        other.is_a?(UntrackedValue) && other.guard == guard
      end
    end
  end
end
