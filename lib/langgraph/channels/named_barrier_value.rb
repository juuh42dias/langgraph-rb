# frozen_string_literal: true

require_relative "base"

module LangGraph
  module Channels
    # A channel that waits until all named values are received before making
    # the value available.
    class NamedBarrierValue < BaseChannel
      attr_reader :names, :seen

      def initialize(names:, key: nil)
        super(nil, key: key)
        @names = names.map { |n| n.is_a?(Symbol) || n.is_a?(String) ? n.to_sym : n }.to_set
        @seen = Set.new
      end

      def copy
        ch = self.class.new(names: names.to_a, key: key)
        ch.instance_variable_set(:@seen, @seen.dup)
        ch
      end

      def checkpoint
        @seen
      end

      def from_checkpoint(channel_checkpoint)
        ch = self.class.new(names: names.to_a, key: key)
        unless channel_checkpoint.equal?(MISSING)
          ch.instance_variable_set(:@seen, Set.new(channel_checkpoint))
        end
        ch
      end

      def update(values)
        updated = false
        values.each do |value|
          v = value.is_a?(String) ? value.to_sym : value
          if @names.include?(v)
            unless @seen.include?(v)
              @seen.add(v)
              updated = true
            end
          else
            raise InvalidUpdateError, "At key '#{key}': Value #{value} not in #{@names.to_a}"
          end
        end
        updated
      end

      def get
        raise EmptyChannelError unless @seen == @names

        nil
      end

      def is_available?
        @seen == @names
      end

      def consume
        if @seen == @names
          @seen = Set.new
          true
        else
          false
        end
      end

      def ==(other)
        other.is_a?(NamedBarrierValue) && other.names == names
      end
    end

    # A NamedBarrierValue that only becomes available after finish() is called.
    class NamedBarrierValueAfterFinish < BaseChannel
      attr_reader :names, :seen

      def initialize(names:, key: nil)
        super(nil, key: key)
        @names = names.map { |n| n.is_a?(Symbol) || n.is_a?(String) ? n.to_sym : n }.to_set
        @seen = Set.new
        @finished = false
      end

      def copy
        ch = self.class.new(names: names.to_a, key: key)
        ch.instance_variable_set(:@seen, @seen.dup)
        ch.instance_variable_set(:@finished, @finished)
        ch
      end

      def checkpoint
        [@seen, @finished]
      end

      def from_checkpoint(channel_checkpoint)
        ch = self.class.new(names: names.to_a, key: key)
        unless channel_checkpoint.equal?(MISSING)
          seen, finished = channel_checkpoint
          ch.instance_variable_set(:@seen, Set.new(seen))
          ch.instance_variable_set(:@finished, finished)
        end
        ch
      end

      def update(values)
        updated = false
        values.each do |value|
          v = value.is_a?(String) ? value.to_sym : value
          if @names.include?(v)
            unless @seen.include?(v)
              @seen.add(v)
              updated = true
            end
          else
            raise InvalidUpdateError, "At key '#{key}': Value #{value} not in #{@names.to_a}"
          end
        end
        updated
      end

      def get
        raise EmptyChannelError if !@finished || @seen != @names

        nil
      end

      def is_available?
        @finished && @seen == @names
      end

      def consume
        if @finished && @seen == @names
          @finished = false
          @seen = Set.new
          true
        else
          false
        end
      end

      def finish
        if !@finished && @seen == @names
          @finished = true
          true
        else
          false
        end
      end

      def ==(other)
        other.is_a?(NamedBarrierValueAfterFinish) && other.names == names
      end
    end
  end
end
