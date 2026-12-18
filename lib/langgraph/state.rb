# frozen_string_literal: true

require_relative "constants"
require_relative "types"
require_relative "errors"
require_relative "channels"
require_relative "managed"

module LangGraph
  # Base class for declarative graph state schemas.
  #
  # @example
  #   class ChatState < LangGraph::State
  #     field :messages, reducer: :+, default: -> { [] }
  #     field :count, default: 0
  #     field :steps, managed: :remaining_steps
  #   end
  #
  # Fields are stored in hashes with symbol keys. A field may declare:
  # - `reducer:` a lambda `(current, new_value) -> merged` or a Symbol naming a
  #   method called on the current value (e.g. `:+`, `:merge`, `:push`). The
  #   field becomes a BinaryOperatorAggregate channel.
  # - `default:` an initial value, or a lambda returning a fresh default.
  # - `channel:` an explicit channel instance (or class) to use.
  # - `ephemeral: true` / `untracked: true` shortcuts for EphemeralValue /
  #   UntrackedValue channels.
  # - `managed:` a managed value (e.g. `:is_last_step`, `:remaining_steps`),
  #   computed by the runtime and not persisted.
  class State
    UNDEFINED = Object.new.freeze

    class Field
      attr_reader :name, :reducer, :default, :managed, :channel, :ephemeral, :untracked

      def initialize(name:, reducer: nil, default: UNDEFINED, managed: nil, channel: nil,
                     ephemeral: false, untracked: false)
        @name = name
        @reducer = reducer
        @default = default
        @managed = managed
        @channel = channel
        @ephemeral = ephemeral
        @untracked = untracked
      end

      def managed?
        !@managed.nil?
      end

      def default?
        !@default.equal?(UNDEFINED)
      end
    end

    class << self
      def inherited(subclass)
        super
        subclass.instance_variable_set(:@fields, fields.dup)
      end

      # Declare a field in the state schema.
      def field(name, reducer: nil, default: UNDEFINED, managed: nil, channel: nil,
                ephemeral: false, untracked: false, **opts)
        name = name.to_sym
        if opts[:private]
          ephemeral = true
        end
        fields[name] = Field.new(
          name: name, reducer: reducer, default: default, managed: managed,
          channel: channel, ephemeral: ephemeral, untracked: untracked
        )
        self
      end

      # Build an anonymous state class.
      #
      # @example
      #   State.build do
      #     field :x, default: 0
      #     field :log, reducer: :+, default: -> { [] }
      #   end
      def build(&block)
        klass = Class.new(LangGraph::State)
        klass.class_eval(&block) if block
        klass
      end

      def fields
        @fields ||= {}
      end

      def field_names
        fields.keys
      end

      # Returns [channels, managed] for this schema.
      # @api private
      def schema_channels(allow_managed: true)
        chan = {}
        mgd = {}
        fields.each do |name, f|
          if f.managed?
            unless allow_managed
              raise InvalidUpdateError,
                    "Invalid managed channels detected in #{self}: #{name}. " \
                    "Managed channels are not permitted in Input/Output schema."
            end
            mgd[name] = Managed.resolve(f.managed)
          else
            chan[name] = build_channel(name, f)
          end
        end
        [chan, mgd]
      end

      # @api private
      def build_channel(name, f)
        if f.channel
          ch = f.channel.is_a?(Class) ? f.channel.new(key: name) : f.channel
          raise ArgumentError, "channel must be a LangGraph::Channels::BaseChannel" unless ch.is_a?(Channels::BaseChannel)

          ch = ch.copy
          ch.key = name
          return ch
        end

        default = f.default? ? f.default : MISSING
        if f.reducer
          Channels::BinaryOperatorAggregate.new(key: name, reducer: f.reducer, default: default)
        elsif f.ephemeral
          Channels::EphemeralValue.new(key: name, default: default)
        elsif f.untracked
          Channels::UntrackedValue.new(key: name, default: default)
        else
          Channels::LastValue.new(key: name, default: default)
        end
      end
    end
  end
end
