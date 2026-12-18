# frozen_string_literal: true

module LangGraph
  module Prebuilt
    # Raised when a value fails lightweight schema validation in `ValidationNode`
    # or structured-response parsing.
    class ValidationError < StandardError; end

    # Small, dependency-free schema validator.
    #
    # Supported schemas:
    # - Array of required keys: `[:a, :b]`
    # - Hash: `{ required: [:a], properties: { a: { type: :integer } } }`
    #   with optional `additionalProperties: false`, `enum`, `items`, and
    #   nested object schemas.
    # - Class (`String`, `Integer`, ...) or callable predicate.
    # - Type names as symbols/strings (`:string`, `:integer`, `:number`,
    #   `:boolean`, `:array`, `:object`, `:null`).
    module Schema
      SCHEMA_KEYWORDS = %i[
        type required properties additionalProperties items enum anyOf oneOf allOf
      ].freeze

      TYPE_MAP = {
        string: String,
        str: String,
        integer: Integer,
        int: Integer,
        number: Numeric,
        float: Numeric,
        boolean: [TrueClass, FalseClass],
        bool: [TrueClass, FalseClass],
        array: Array,
        object: Hash,
        hash: Hash,
        null: NilClass,
        nil: NilClass
      }.freeze

      module_function

      def validate!(schema, value, path: nil)
        case schema
        when Array
          ensure_hash!(value, path)
          validate_required_keys!(schema, value, path)
        when Hash
          hash = symbolize_hash(schema)
          if hash.key?(:type) && !type_matches?(hash[:type], value)
            raise ValidationError,
                  format_message("expected #{type_label(hash[:type])}, got #{value.class}", path)
          end
          if hash.key?(:enum) && !Array(hash[:enum]).include?(value)
            raise ValidationError,
                  format_message("expected one of #{hash[:enum].inspect}, got #{value.inspect}", path)
          end
          if hash.key?(:required) || hash.key?(:properties) || hash[:additionalProperties] == false
            ensure_hash!(value, path)
            properties = hash[:properties] ? symbolize_hash(hash[:properties]) : {}
            required = Array(hash[:required]).map(&:to_sym)
            properties.each do |key, prop|
              if prop.is_a?(Hash) && symbolize_hash(prop)[:required] == true
                required << key
              end
            end
            validate_required_keys!(required.uniq, value, path)
            keys = value.keys.map { |key| key.respond_to?(:to_sym) ? key.to_sym : key }
            if hash[:additionalProperties] == false
              extra = keys - properties.keys
              unless extra.empty?
                raise ValidationError, format_message("unexpected key(s): #{extra.join(', ')}", path)
              end
            end
            value.each do |key, item|
              key_sym = key.respond_to?(:to_sym) ? key.to_sym : key
              prop = properties[key_sym]
              validate_property!(key_sym, prop, item, path: path) unless prop.nil?
            end
          end
          if hash.key?(:items) && value.is_a?(Array)
            value.each_with_index do |item, idx|
              validate_property!(idx, hash[:items], item, path: join_path(path, idx))
            end
          end
        when Class
          unless value.is_a?(schema)
            raise ValidationError, format_message("expected #{schema}, got #{value.class}", path)
          end
        else
          if schema.is_a?(Symbol) || schema.is_a?(String)
            unless type_matches?(schema, value)
              raise ValidationError, format_message("expected #{schema}, got #{value.class}", path)
            end
          elsif schema.respond_to?(:call)
            ok = schema.call(value)
            raise ValidationError, format_message("invalid value #{value.inspect}", path) unless ok
          elsif !schema.nil?
            raise ArgumentError, "Unsupported schema: #{schema.inspect}"
          end
        end
        value
      end

      def validate_property!(key, prop_schema, value, path: nil)
        child_path = join_path(path, key)
        case prop_schema
        when Array
          unless prop_schema.include?(value)
            raise ValidationError,
                  format_message("expected one of #{prop_schema.inspect}, got #{value.inspect}", child_path)
          end
        when Hash
          prop = symbolize_hash(prop_schema)
          if prop[:required] == true || prop[:required] == false
            prop.delete(:required)
          end
          validate!(prop, value, path: child_path) unless prop.empty?
        else
          validate!(prop_schema, value, path: child_path)
        end
        value
      end

      def validate_required_keys!(required, value, path)
        present = value.keys.map { |key| key.respond_to?(:to_sym) ? key.to_sym : key }
        missing = required.map(&:to_sym) - present
        return if missing.empty?

        raise ValidationError, format_message("missing required key(s): #{missing.join(', ')}", path)
      end

      def ensure_hash!(value, path)
        return if value.is_a?(Hash)

        raise ValidationError, format_message("expected object (Hash), got #{value.class}", path)
      end

      def type_matches?(expected, value)
        case expected
        when Class
          value.is_a?(expected)
        when Array
          expected.any? { |type| type_matches?(type, value) }
        else
          klass = TYPE_MAP[expected.to_s.downcase.to_sym]
          return false if klass.nil?

          if klass.is_a?(Array)
            klass.any? { |k| value.is_a?(k) }
          else
            value.is_a?(klass)
          end
        end
      end

      def type_label(expected)
        expected.is_a?(Class) ? expected.name : expected.to_s
      end

      def schema_like?(schema)
        return false unless schema.is_a?(Hash)

        keys = schema.keys.map { |key| key.respond_to?(:to_sym) ? key.to_sym : key }
        !(keys & SCHEMA_KEYWORDS).empty?
      end

      # Treat a bare `{ field: property_schema }` Hash as an object schema
      # where every listed field is required.
      def normalize_properties_schema(schema)
        return schema unless schema.is_a?(Hash)
        return schema if schema_like?(schema)

        keys = schema.keys.map { |key| key.respond_to?(:to_sym) ? key.to_sym : key }
        { required: keys, properties: schema }
      end

      def symbolize_hash(hash)
        hash.each_with_object({}) do |(key, value), out|
          out[key.respond_to?(:to_sym) ? key.to_sym : key] = value
        end
      end

      def join_path(path, key)
        path.nil? ? key.to_s : "#{path}.#{key}"
      end

      def format_message(message, path)
        path.nil? ? message : "#{path}: #{message}"
      end
    end
  end
end
