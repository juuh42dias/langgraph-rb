# frozen_string_literal: true

require_relative "base"

module LangGraph
  module Channels
    # Stores the last value received, assuming that if multiple values are
    # received in a step they are all equal.
    class AnyValue < BaseChannel
      def initialize(key: nil, default: MISSING)
        super(nil, key: key)
        @value = default
      end

      def copy
        ch = self.class.new(key: key, default: @value)
        ch
      end

      def from_checkpoint(channel_checkpoint)
        self.class.new(key: key).tap do |ch|
          ch.instance_variable_set(:@value, LangGraph.deep_copy(channel_checkpoint)) unless channel_checkpoint.equal?(MISSING)
        end
      end

      def update(values)
        if values.empty?
          if @value.equal?(MISSING)
            return false
          else
            @value = MISSING
            return true
          end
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

      def checkpoint
        @value
      end
    end
  end
end
