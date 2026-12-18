# frozen_string_literal: true

module LangGraph
  class Pregel
    # Sentinel: write entry value means "use the node's input as the value".
    PASSTHROUGH = Object.new.tap do |o|
      def o.inspect = "PASSTHROUGH"
    end.freeze
    # Sentinel: mapper returned this to skip the write entirely.
    SKIP_WRITE = Object.new.freeze

    # Entry writing a computed value (or the input) to a channel.
    class ChannelWriteEntry
      attr_reader :channel, :value, :skip_none, :mapper

      def initialize(channel, value = PASSTHROUGH, skip_none: false, mapper: nil)
        @channel = channel.is_a?(Symbol) ? channel : channel.to_s.to_sym
        @value = value
        @skip_none = skip_none
        @mapper = mapper
      end

      def inspect
        "#<ChannelWriteEntry channel=#{channel.inspect}>"
      end
    end

    # Entry extracting a list of [channel, value] tuples from the input.
    class ChannelWriteTupleEntry
      attr_reader :mapper, :value, :static

      def initialize(mapper, value = PASSTHROUGH, static: nil)
        @mapper = mapper
        @value = value
        @static = static
      end

      def inspect
        "#<ChannelWriteTupleEntry>"
      end
    end

    # Sends writes to the CONFIG_KEY_SEND callback of the current task.
    class ChannelWrite
      attr_reader :writes

      def initialize(writes, tags: nil)
        @writes = writes
        @tags = tags
      end

      def name
        parts = @writes.map do |w|
          case w
          when ChannelWriteEntry then w.channel.to_s
          when Send then w.node.to_s
          else "..."
          end
        end
        "ChannelWrite<#{parts.join(',')}>"
      end

      def invoke(input, config)
        resolved = @writes.map do |w|
          if w.is_a?(ChannelWriteEntry) && w.value.equal?(PASSTHROUGH)
            ChannelWriteEntry.new(w.channel, input, skip_none: w.skip_none, mapper: w.mapper)
          elsif w.is_a?(ChannelWriteTupleEntry) && w.value.equal?(PASSTHROUGH)
            ChannelWriteTupleEntry.new(w.mapper, input)
          else
            w
          end
        end
        self.class.do_write(config, resolved)
        input
      end

      def self.do_write(config, writes, allow_passthrough: true)
        writes.each do |w|
          case w
          when ChannelWriteEntry
            raise InvalidUpdateError, "Cannot write to the reserved channel TASKS" if w.channel == Constants::TASKS
            if w.value.equal?(PASSTHROUGH) && !allow_passthrough
              raise InvalidUpdateError, "PASSTHROUGH value must be replaced"
            end
          when ChannelWriteTupleEntry
            if w.value.equal?(PASSTHROUGH) && !allow_passthrough
              raise InvalidUpdateError, "PASSTHROUGH value must be replaced"
            end
          end
        end
        send_fn = config[Constants::CONF][Constants::CONFIG_KEY_SEND]
        send_fn.call(assemble_writes(writes))
      end

      def self.assemble_writes(writes)
        tuples = []
        writes.each do |w|
          case w
          when Send
            tuples << [Constants::TASKS, w]
          when ChannelWriteTupleEntry
            ww = w.mapper.call(w.value)
            tuples.concat(ww) if ww
          when ChannelWriteEntry
            value = w.mapper ? w.mapper.call(w.value) : w.value
            next if value.equal?(SKIP_WRITE)
            next if w.skip_none && value.nil?

            tuples << [w.channel, value]
          else
            raise ArgumentError, "Invalid write entry: #{w.inspect}"
          end
        end
        tuples
      end

      # Static writes declared for branch visualization.
      def self.get_static_writes(runnable)
        if runnable.is_a?(ChannelWrite)
          runnable.writes.filter_map do |entry|
            entry.static if entry.is_a?(ChannelWriteTupleEntry) && entry.static
          end.flatten(1)
        elsif runnable.respond_to?(:static_writes)
          runnable.static_writes
        end
      end
    end
  end
end
