# frozen_string_literal: true

require "json"
require "time"
require "uri"

module LangGraph
  module SDK
    # Shared helpers for JSON parsing, query encoding, path quoting and payload
    # normalization.
    module Utils
      module_function

      # Recursively converts Hash keys to Symbols.
      def deep_symbolize(value)
        case value
        when Hash
          value.each_with_object({}) do |(key, val), out|
            sym_key = key.is_a?(String) || key.is_a?(Symbol) ? key.to_sym : key
            out[sym_key] = deep_symbolize(val)
          end
        when Array
          value.map { |val| deep_symbolize(val) }
        else
          value
        end
      end

      # Parses JSON text into Ruby data with Symbol keys. Returns nil for empty
      # input.
      def parse_json(text)
        return nil if text.nil?

        str = text.to_s
        return nil if str.empty?

        deep_symbolize(JSON.parse(str))
      end

      # Parses a response body. JSON is decoded with Symbol keys; non-JSON
      # bodies are returned as Strings.
      def parse_body(raw, content_type = nil)
        return nil if raw.nil? || raw.empty?

        str = raw.to_s
        stripped = str.strip
        ctype = content_type.to_s.downcase
        looks_json = ctype.empty? || ctype.include?("json") ||
                     stripped.start_with?("{", "[", "\"") ||
                     stripped.match?(/\A-?\d+(?:\.\d+)?\z/) ||
                     %w[true false null].include?(stripped)
        return str unless looks_json

        deep_symbolize(JSON.parse(str))
      rescue JSON::ParserError
        str
      end

      # Returns a copy of the Hash without nil values. False values are kept.
      def compact(hash)
        hash.each_with_object({}) do |(key, value), out|
          out[key] = value unless value.nil?
        end
      end

      # Normalizes option keys to Symbols so callers may pass Symbol or String
      # keys interchangeably.
      def normalize_opts(opts)
        return {} if opts.nil?

        opts.each_with_object({}) do |(key, value), out|
          normalized = key.is_a?(String) ? key.to_sym : key
          out[normalized] = value
        end
      end

      # Percent-encodes a value for use as a single URL path segment. All-dot
      # segments are encoded to avoid path traversal collapsing.
      def quote_path(value)
        raise ArgumentError, "path parameter must not be nil" if value.nil?

        encoded = value.to_s.b.gsub(/[^A-Za-z0-9\-._~]/) { |char| format("%%%02X", char.ord) }
        if !encoded.empty? && encoded.match?(/\A\.+\z/)
          encoded = encoded.gsub(".", "%2E")
        end
        encoded
      end

      def scalar?(value)
        value.is_a?(String) || value.is_a?(Symbol) || value.is_a?(Numeric) ||
          value == true || value == false
      end

      def scalar_to_s(value)
        case value
        when true then "true"
        when false then "false"
        when Time, DateTime then value.iso8601
        else value.to_s
        end
      end

      # Encodes query parameters. Nested Hashes are JSON-encoded; arrays of
      # scalars are repeated (`select=a&select=b`); arrays containing nested
      # structures are JSON-encoded; booleans become "true"/"false"; nil values
      # are omitted.
      def build_query(params)
        return nil if params.nil? || params.empty?

        pairs = []
        params.each do |key, value|
          next if value.nil?

          name = key.to_s
          case value
          when Hash
            pairs << [name, JSON.generate(value)]
          when Array
            next if value.empty?

            if value.all? { |item| item.nil? || scalar?(item) }
              value.each do |item|
                pairs << [name, scalar_to_s(item)] unless item.nil?
              end
            else
              pairs << [name, JSON.generate(value)]
            end
          else
            pairs << [name, scalar_to_s(value)]
          end
        end
        return nil if pairs.empty?

        URI.encode_www_form(pairs)
      end

      # Converts Time/DateTime-like values to ISO 8601 strings, leaving other
      # values untouched.
      def iso8601(value)
        return nil if value.nil?

        value.respond_to?(:iso8601) ? value.iso8601 : value.to_s
      end
    end
  end
end
