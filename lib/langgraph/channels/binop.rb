# frozen_string_literal: true

require_relative "base"

module LangGraph
  # @api private
  module ChannelHelpers
    def self.to_array(value)
      value.is_a?(Array) ? value : [value]
    end
  end

  module Channels
    # Inspect a value and return [is_overwrite, overwrite_value].
    # Recognizes the typed Overwrite instance and its hash-serialized forms.
    # @api private
    def self.get_overwrite(value)
      if value.is_a?(Overwrite)
        [true, value.value]
      elsif value.is_a?(Hash)
        overwrite_key = Constants::OVERWRITE
        if value.size == 1 && (value.key?(overwrite_key) || value.key?(overwrite_key.to_s))
          [true, value.key?(overwrite_key) ? value[overwrite_key] : value[overwrite_key.to_s]]
        elsif (value[:type] || value["type"]) == "__overwrite__" &&
              (value.key?(:value) || value.key?("value"))
          [true, value.key?(:value) ? value[:value] : value["value"]]
        else
          [false, nil]
        end
      else
        [false, nil]
      end
    end

    # Stores the result of applying a binary operator (reducer) to the current
    # value and each new value.
    #
    # @example
    #   BinaryOperatorAggregate.new(key: :total, reducer: :+, default: 0)
    #   BinaryOperatorAggregate.new(key: :messages, reducer: ->(a, b) { a + b }, default: -> { [] })
    class BinaryOperatorAggregate < BaseChannel
      attr_reader :reducer, :value

      def initialize(reducer:, key: nil, default: MISSING)
        super(nil, key: key)
        raise ArgumentError, "reducer must respond to #call or be a Symbol" unless valid_reducer?(reducer)

        @reducer = reducer
        @value = default.is_a?(Proc) ? default.call : default
      end

      def copy
        ch = self.class.new(reducer: reducer, key: key, default: copy_value(@value))
        ch
      end

      def from_checkpoint(channel_checkpoint)
        self.class.new(reducer: reducer, key: key,
                       default: channel_checkpoint.equal?(MISSING) ? MISSING : copy_value(channel_checkpoint))
      end

      def update(values)
        return false if values.empty?

        if @value.equal?(MISSING)
          @value = values[0]
          values = values[1..] || []
        end
        seen_overwrite = false
        values.each do |val|
          is_overwrite, overwrite_value = Channels.get_overwrite(val)
          if is_overwrite
            if seen_overwrite
              raise InvalidUpdateError,
                    LangGraph.create_error_message(
                      message: "Can receive only one Overwrite value per super-step.",
                      error_code: ErrorCode::INVALID_CONCURRENT_GRAPH_UPDATE
                    )
            end
            @value = overwrite_value
            seen_overwrite = true
            next
          end
          next if seen_overwrite

          @value = apply_reducer(@value, val)
        end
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

      def ==(other)
        other.is_a?(self.class) && same_reducer?(other.reducer)
      end

      private

      def valid_reducer?(r)
        r.respond_to?(:call) || r.is_a?(Symbol) || r.is_a?(String)
      end

      def apply_reducer(current, value)
        r = @reducer
        if r.is_a?(Symbol) || r.is_a?(String)
          current.public_send(r, value)
        elsif r.respond_to?(:call)
          r.call(current, value)
        else
          raise TypeError, "Invalid reducer: #{r.inspect}"
        end
      end

      def same_reducer?(other)
        return true if reducer == other

        if reducer.respond_to?(:call) && other.respond_to?(:call)
          # Compare source locations for procs/lambdas; treat different
          # lambdas as equal only when they are the same object or same source.
          reducer.equal?(other) ||
            (reducer.source_location && reducer.source_location == other.source_location)
        else
          false
        end
      end

      def copy_value(value)
        return value if value.equal?(MISSING)

        value.is_a?(Proc) ? value : LangGraph.deep_copy(value)
      end
    end

    # A reducer-backed channel that stores its value as a full snapshot in
    # checkpoints. Semantics match BinaryOperatorAggregate; `snapshot_frequency`
    # is accepted for API compatibility.
    class DeltaChannel < BinaryOperatorAggregate
      attr_reader :snapshot_frequency

      def initialize(reducer:, key: nil, default: MISSING, snapshot_frequency: 1000)
        super(reducer: reducer, key: key, default: default)
        @snapshot_frequency = snapshot_frequency
      end
    end
  end
end
