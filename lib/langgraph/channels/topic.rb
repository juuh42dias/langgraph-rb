# frozen_string_literal: true

require_relative "base"

module LangGraph
  module Channels
    # A configurable PubSub topic.
    #
    # @example
    #   Topic.new(key: :events, accumulate: true)
    class Topic < BaseChannel
      attr_reader :accumulate, :values

      def initialize(key: nil, accumulate: false)
        super(nil, key: key)
        @accumulate = accumulate
        @values = []
      end

      def copy
        ch = self.class.new(key: key, accumulate: accumulate)
        ch.instance_variable_set(:@values, @values.dup)
        ch
      end

      def checkpoint
        @values
      end

      def from_checkpoint(channel_checkpoint)
        ch = self.class.new(key: key, accumulate: accumulate)
        unless channel_checkpoint.equal?(MISSING)
          ch.instance_variable_set(:@values, LangGraph.deep_copy(LangGraph::ChannelHelpers.to_array(channel_checkpoint)))
        end
        ch
      end

      def update(values)
        updated = false
        unless @accumulate
          updated = !@values.empty?
          @values = []
        end
        flat = values.flat_map { |v| v.is_a?(Array) ? v : [v] }
        unless flat.empty?
          updated = true
          @values.concat(flat)
        end
        updated
      end

      def get
        raise EmptyChannelError if @values.empty?

        @values.dup
      end

      def is_available?
        !@values.empty?
      end

      def ==(other)
        other.is_a?(Topic) && other.accumulate == accumulate
      end
    end
  end
end
