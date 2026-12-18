# frozen_string_literal: true

module LangGraph
  module Channels
    # Base class for all channels.
    class BaseChannel
      attr_accessor :typ, :key

      def initialize(typ = nil, key: nil)
        @typ = typ
        @key = key
      end

      def value_type
        @typ
      end

      def update_type
        @typ
      end

      # Return a copy of the channel.
      def copy
        from_checkpoint(checkpoint)
      end

      # Return a serializable representation of the channel's current state.
      # Returns LangGraph::MISSING if the channel is empty.
      def checkpoint
        get
      rescue EmptyChannelError
        MISSING
      end

      # Return a new identical channel, initialized from a checkpoint.
      def from_checkpoint(_checkpoint)
        raise NotImplementedError, "#{self.class}#from_checkpoint must be implemented"
      end

      # Return the current value of the channel, or raise EmptyChannelError.
      def get
        raise NotImplementedError, "#{self.class}#get must be implemented"
      end

      # Whether the channel currently holds a value.
      def is_available?
        get
        true
      rescue EmptyChannelError
        false
      end

      # Update the channel with the given sequence of updates.
      # Returns true if the channel was updated.
      def update(_values)
        raise NotImplementedError, "#{self.class}#update must be implemented"
      end

      def consume
        false
      end

      def finish
        false
      end

      def ==(other)
        other.is_a?(self.class)
      end

      def inspect
        "#<#{self.class.name} key=#{key.inspect}>"
      end
    end
  end
end
