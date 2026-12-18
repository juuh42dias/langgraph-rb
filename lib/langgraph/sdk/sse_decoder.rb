# frozen_string_literal: true

require "json"
require_relative "utils"

module LangGraph
  module SDK
    # Incremental Server-Sent Events decoder.
    #
    # Feed chunks through `#feed`, single lines through `#decode`, and call
    # `#finish` at end of input. Decoded events are Hashes shaped as
    # `{ event: "values", data: { ... }, id: "1" }`. Multi-line `data:` fields
    # are joined with newlines, comments are ignored, `event:` defaults to
    # `"message"`, and a `[DONE]` sentinel ends the stream.
    class SSEDecoder
      attr_reader :last_event_id, :retry

      def initialize(last_event_id: nil)
        @event = nil
        @data_lines = []
        @last_event_id = last_event_id
        @retry = nil
        @id_changed = false
        @has_data = false
        @at_stream_start = true
        @buffer = +"".b
        @pending_cr = false
        @done = false
      end

      def has_data?
        @has_data
      end

      def done?
        @done
      end

      # Decodes one line (without its trailing newline). Returns an event Hash
      # when a blank line dispatches a complete event, otherwise nil.
      def decode(line)
        return nil if @done

        text = line.to_s
        if @at_stream_start
          @at_stream_start = false
          text = to_utf8(text).sub(/\A\uFEFF/, "")
        else
          text = to_utf8(text)
        end
        text = text.sub(/(?:\r\n|\n|\r)\z/, "")

        if text.empty?
          dispatch
        elsif text.start_with?(":")
          nil
        else
          field, separator, value = text.partition(":")
          value = separator.empty? ? "" : value
          value = value[1..] if value.start_with?(" ")
          case field
          when "event"
            @event = value
          when "data"
            @data_lines << value
          when "id"
            unless value.include?("\0")
              @last_event_id = value
              @id_changed = true
            end
          when "retry"
            @retry = value.to_i if value.match?(/\A\d+\z/)
          end
          nil
        end
      end

      # Feeds a raw chunk that may contain zero, one or many lines, including
      # partial lines split across chunks. Returns the events completed by this
      # chunk.
      def feed(chunk)
        return [] if @done || chunk.nil?

        raw = chunk.to_s
        return [] if raw.empty?

        bytes = raw.b
        if @pending_cr
          bytes = bytes.byteslice(1..) if bytes.start_with?("\n")
          @pending_cr = false
        end
        @buffer << bytes

        events = []
        until @done
          match = @buffer.match(/\r\n|\n|\r/)
          break unless match

          line = @buffer.byteslice(0, match.begin(0))
          terminator = match[0]
          rest = match.end(0)
          @buffer = @buffer.byteslice(rest..) || +"".b
          @pending_cr = true if terminator == "\r" && @buffer.empty?

          event = decode(line)
          events << event if event
        end
        events
      end

      # Flushes any buffered line and dispatches a pending event at end of
      # input.
      def finish
        return [] if @done

        events = []
        unless @buffer.empty?
          line = @buffer
          @buffer = +"".b
          event = decode(line)
          events << event if event
        end
        @pending_cr = false
        event = decode("")
        events << event if event
        events
      end

      # Convenience helper to decode a complete SSE payload from a String,
      # StringIO/IO, or an Array of lines/chunks.
      def self.parse(input)
        decoder = new
        events = []
        if input.is_a?(String)
          events.concat(decoder.feed(input))
        elsif input.respond_to?(:read)
          while !decoder.done? && (chunk = input.read(4096))
            events.concat(decoder.feed(chunk))
          end
        elsif input.respond_to?(:each)
          input.each do |item|
            break if decoder.done?

            text = item.to_s
            if text.include?("\n") || text.include?("\r")
              events.concat(decoder.feed(text))
            else
              event = decoder.decode(text)
              events << event if event
            end
          end
        end
        events.concat(decoder.finish) unless decoder.done?
        events
      end

      private

      def to_utf8(text)
        str = text.encoding == Encoding::UTF_8 ? text : text.dup.force_encoding(Encoding::UTF_8)
        str.valid_encoding? ? str : str.scrub
      end

      def dispatch
        has_data = !@data_lines.empty?
        @has_data = has_data
        return nil if @event.nil? && !has_data && !@id_changed && @retry.nil?

        event_name = (@event.nil? || @event.empty?) ? "message" : @event
        raw_data = @data_lines.join("\n")

        @event = nil
        @data_lines = []
        @id_changed = false
        @retry = nil

        if raw_data.strip == "[DONE]"
          @done = true
          return nil
        end

        id = (@last_event_id.nil? || @last_event_id.empty?) ? nil : @last_event_id
        { event: event_name, data: parse_data(raw_data), id: id }
      end

      def parse_data(raw)
        return nil if raw.empty? || raw.strip.empty?

        Utils.deep_symbolize(JSON.parse(raw))
      rescue JSON::ParserError
        raw
      end
    end
  end
end
