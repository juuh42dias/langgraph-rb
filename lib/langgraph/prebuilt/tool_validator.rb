# frozen_string_literal: true

require "json"
require_relative "messages"
require_relative "validation"

module LangGraph
  module Prebuilt
    # A node that validates tool calls against lightweight schemas without
    # executing the tools.
    #
    # `schemas` is a Hash mapping tool names to either an Array of required
    # keys or a Hash `{ required: [...], properties: { ... } }`. Valid calls
    # return a tool message with JSON-encoded arguments; invalid calls and
    # unknown tools return error tool messages (`status: :error`).
    class ValidationNode
      attr_reader :schemas_by_name, :name, :tags, :messages_key

      def initialize(schemas, format_error: nil, name: :validation, messages_key: :messages, tags: nil)
        @name = (name || :validation).to_sym
        @tags = tags
        @messages_key = messages_key.to_sym
        @format_error = format_error
        @schemas_by_name = normalize_schemas(schemas)
      end

      def call(state, *args, config: nil, runtime: nil, **kwargs)
        positional = args.first
        config ||= positional if positional.is_a?(Hash)
        _ = runtime
        _ = config
        messages = extract_messages(state)
        if messages.empty?
          raise ArgumentError, "No messages found in input: #{state.inspect}"
        end

        candidate =
          if assistant_message?(messages.last)
            messages.last
          else
            messages.reverse.find { |message| assistant_message?(message) }
          end
        raise ArgumentError, "Last message is not an assistant message" if candidate.nil?

        calls = Messages.tool_calls(candidate)
        return { @messages_key => [] } if calls.empty?

        output = calls.map { |call| validate_call(call) }
        { @messages_key => output }
      end
      alias invoke call

      private

      def normalize_schemas(schemas)
        result = {}
        case schemas
        when nil
          # empty
        when Hash
          schemas.each { |name, schema| result[name.to_s] = schema }
        else
          list = schemas.is_a?(Array) ? schemas : [schemas]
          list.each do |entry|
            if entry.is_a?(Hash)
              hash = Messages.symbolize_top(entry)
              name = hash[:name]
              schema = hash[:args_schema] || hash[:schema]
              if name.nil? || schema.nil?
                raise ArgumentError,
                      "ValidationNode Hash entries require :name and :args_schema (or :schema): #{entry.inspect}"
              end

              result[name.to_s] = schema
            elsif entry.respond_to?(:name) && entry.respond_to?(:args_schema)
              if entry.args_schema.nil?
                raise ArgumentError, "Tool #{entry.name.inspect} does not have an args_schema"
              end

              result[entry.name.to_s] = entry.args_schema
            else
              raise ArgumentError, "Unsupported schema entry: #{entry.inspect}"
            end
          end
        end
        result
      end

      def extract_messages(state)
        raw =
          if state.is_a?(Array)
            state
          elsif state.is_a?(Hash)
            if state.key?(@messages_key)
              state[@messages_key]
            else
              state[@messages_key.to_s]
            end
          elsif state.respond_to?(@messages_key)
            state.public_send(@messages_key)
          end
        return [] if raw.nil?

        raw.is_a?(Array) ? raw : [raw]
      end

      def assistant_message?(message)
        return true if Messages.role(message) == :assistant
        return true if message.is_a?(Hash) && Messages.role(message).nil? &&
                       (message.key?(:tool_calls) || message.key?("tool_calls"))

        false
      end

      def validate_call(call)
        name = call[:name].to_s
        schema = @schemas_by_name[name]
        if schema.nil?
          content = "Error: #{name} is not a valid tool, try one of [#{@schemas_by_name.keys.join(', ')}]."
          return error_message(call, content)
        end

        begin
          args = call[:args]
          unless args.is_a?(Hash)
            raise ValidationError, "tool arguments must be a Hash, got #{args.class}"
          end

          Schema.validate!(schema, args)
          content =
            begin
              JSON.generate(args)
            rescue StandardError
              args.to_s
            end
          Messages.tool(content, tool_call_id: call[:id], name: name)
        rescue ValidationError => e
          error_message(call, format_validation_error(e, call, schema))
        end
      end

      def format_validation_error(error, call, schema)
        if @format_error.respond_to?(:call)
          params = LangGraph::CallableUtil.parameters_for(@format_error)
          positional_count = params.count { |type, _| %i[req opt].include?(type) }
          has_rest = params.any? { |type, _| type == :rest }
          if has_rest || positional_count >= 3
            return @format_error.call(error, call, schema)
          elsif positional_count == 2
            return @format_error.call(error, call)
          elsif positional_count == 1
            return @format_error.call(error)
          else
            return @format_error.call
          end
        end
        "Error: #{error.message}\n\nRespond after fixing all validation errors."
      end

      def error_message(call, content)
        {
          role: :tool,
          content: content.to_s,
          tool_call_id: call[:id],
          name: call[:name],
          status: :error,
          additional_kwargs: { is_error: true }
        }
      end
    end
  end
end
