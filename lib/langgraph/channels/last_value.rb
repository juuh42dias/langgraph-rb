# frozen_string_literal: true

require_relative "base"

module LangGraph
  module Channels
    # Stores the last value received; can receive at most one value per step.
    class LastValue < BaseChannel
      def initialize(key: nil, default: MISSING)
        super(nil, key: key)
        @value = default
      end

      def copy
        self.class.new(key: key, default: @value)
      end

      def from_checkpoint(channel_checkpoint)
        self.class.new(key: key, default: channel_checkpoint.equal?(MISSING) ? MISSING : LangGraph.deep_copy(channel_checkpoint))
      end

      def update(values)
        return false if values.empty?

        if values.size != 1
          raise InvalidUpdateError,
                LangGraph.create_error_message(
                  message: "At key '#{key}': Can receive only one value per step. " \
                           "Use an annotated key (reducer) to handle multiple values.",
                  error_code: ErrorCode::INVALID_CONCURRENT_GRAPH_UPDATE
                )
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

    # Stores the last value received, but only makes it available after finish().
    # Once made available and consumed, clears the value.
    class LastValueAfterFinish < BaseChannel
      def initialize(key: nil)
        super(nil, key: key)
        @value = MISSING
        @finished = false
      end

      def copy
        ch = self.class.new(key: key)
        ch.instance_variable_set(:@value, @value)
        ch.instance_variable_set(:@finished, @finished)
        ch
      end

      def checkpoint
        return MISSING if @value.equal?(MISSING)

        [@value, @finished]
      end

      def from_checkpoint(channel_checkpoint)
        ch = self.class.new(key: key)
        unless channel_checkpoint.equal?(MISSING)
          value, finished = channel_checkpoint
          ch.instance_variable_set(:@value, LangGraph.deep_copy(value))
          ch.instance_variable_set(:@finished, finished)
        end
        ch
      end

      def update(values)
        return false if values.empty?

        @finished = false
        @value = values[-1]
        true
      end

      def consume
        if @finished
          @finished = false
          @value = MISSING
          true
        else
          false
        end
      end

      def finish
        if !@finished && !@value.equal?(MISSING)
          @finished = true
          true
        else
          false
        end
      end

      def get
        raise EmptyChannelError if @value.equal?(MISSING) || !@finished

        @value
      end

      def is_available?
        !@value.equal?(MISSING) && @finished
      end
    end
  end
end
