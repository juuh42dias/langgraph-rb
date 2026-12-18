# frozen_string_literal: true

require_relative "base"

module LangGraph
  module Channels
    # Stores the value received in the step immediately preceding, clears after.
    class EphemeralValue < BaseChannel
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

      def from_checkpoint(channel_checkpoint)
        self.class.new(key: key, guard: guard).tap do |ch|
          ch.instance_variable_set(:@value, LangGraph.deep_copy(channel_checkpoint)) unless channel_checkpoint.equal?(MISSING)
        end
      end

      def update(values)
        if values.empty?
          if !@value.equal?(MISSING)
            @value = MISSING
            true
          else
            false
          end
        elsif values.size != 1 && @guard
          raise InvalidUpdateError,
                "At key '#{key}': EphemeralValue(guard=true) can receive only one value per step. " \
                "Use guard=false if you want to store any one of multiple values."
        else
          @value = values[-1]
          true
        end
      end

      def get
        raise EmptyChannelError if @value.equal?(MISSING)

        @value
      end

      def is_available?
        !@value.equal?(MISSING)
      end

      def checkpoint
        @value
      end

      def ==(other)
        other.is_a?(EphemeralValue) && other.guard == guard
      end
    end
  end
end
