# frozen_string_literal: true

require "json"

module LangGraph
  module Prebuilt
    # Helpers for the lightweight, duck-typed message protocol used by the
    # prebuilt components.
    #
    # Messages are plain Hashes with symbol keys:
    #
    #   user:      { role: :user, content: "..." } (also accepts :human)
    #   assistant: { role: :assistant, content: "...", tool_calls: [
    #                  { id: "call_1", name: "tool", args: { ... } }
    #                ] } (also accepts :ai)
    #   system:    { role: :system, content: "..." }
    #   tool:      { role: :tool, content: "...", tool_call_id: "call_1", name: "tool" }
    #
    # Objects responding to `role`/`content`/`tool_calls` (or `to_h`) are
    # normalized to this shape. Tool call arguments may use `:args` or
    # `:arguments` and string keys; they are normalized to symbol-keyed Hashes.
    module Messages
      ROLE_ALIASES = {
        user: :user,
        human: :user,
        humanmessage: :user,
        assistant: :assistant,
        ai: :assistant,
        aimessage: :assistant,
        system: :system,
        systemmessage: :system,
        tool: :tool,
        toolmessage: :tool,
        function: :tool
      }.freeze

      STANDARD_ROLES = %i[user assistant system tool].freeze

      module_function

      def human(content)
        { role: :user, content: content.to_s }
      end

      def system(content)
        { role: :system, content: content.to_s }
      end

      def ai(content = nil, tool_calls: [])
        {
          role: :assistant,
          content: content.nil? ? "" : content,
          tool_calls: normalize_tool_calls(tool_calls)
        }
      end

      def tool(content, tool_call_id:, name: nil)
        message = {
          role: :tool,
          content: content.is_a?(String) ? content : content.to_s,
          tool_call_id: tool_call_id
        }
        message[:name] = name.to_s unless name.nil?
        message
      end

      def normalize_role(value)
        return nil if value.nil?

        key = value.to_s.downcase.gsub(/[\s_-]/, "").to_sym
        ROLE_ALIASES.fetch(key, value.is_a?(Symbol) ? value : value.to_s.to_sym)
      end

      # Returns the canonical role (`:user`, `:assistant`, `:system`, `:tool`)
      # for a message, accepting string keys and common aliases.
      def role(message)
        return nil if message.nil?

        raw =
          if message.is_a?(Hash)
            if message.key?(:role)
              message[:role]
            elsif message.key?("role")
              message["role"]
            elsif message.key?(:type)
              message[:type]
            else
              message["type"]
            end
          elsif message.respond_to?(:role)
            message.role
          elsif message.respond_to?(:type)
            message.type
          end
        normalize_role(raw)
      end

      def content(message)
        return nil if message.nil?
        return message if message.is_a?(String)

        raw =
          if message.is_a?(Hash)
            if message.key?(:content)
              message[:content]
            elsif message.key?("content")
              message["content"]
            end
          elsif message.respond_to?(:content)
            message.content
          end
        raw.nil? ? "" : raw
      end

      def id(message)
        return nil if message.nil?

        if message.is_a?(Hash)
          message.key?(:id) ? message[:id] : message["id"]
        elsif message.respond_to?(:id)
          message.id
        end
      end

      def tool_calls(message)
        return [] if message.nil?

        raw =
          if message.is_a?(Hash)
            if message.key?(:tool_calls)
              message[:tool_calls]
            elsif message.key?("tool_calls")
              message["tool_calls"]
            end
          elsif message.respond_to?(:tool_calls)
            message.tool_calls
          end
        normalize_tool_calls(raw)
      end

      def normalize_tool_calls(calls)
        return [] if calls.nil?

        list = calls.is_a?(Array) ? calls : [calls]
        list.filter_map { |call| normalize_tool_call(call) }
      end

      def normalize_tool_call(call)
        return nil if call.nil?

        raw =
          if call.is_a?(Hash)
            call
          elsif call.respond_to?(:to_h)
            call.to_h
          else
            out = {}
            out[:id] = call.id if call.respond_to?(:id)
            out[:name] = call.name if call.respond_to?(:name)
            if call.respond_to?(:args)
              out[:args] = call.args
            elsif call.respond_to?(:arguments)
              out[:args] = call.arguments
            end
            out
          end
        return nil unless raw.is_a?(Hash)

        hash = symbolize_top(raw)
        if hash[:function].is_a?(Hash)
          function = symbolize_top(hash[:function])
          hash[:name] ||= function[:name]
          unless hash.key?(:args) || hash.key?(:arguments)
            hash[:args] = function.key?(:arguments) ? function[:arguments] : function[:args]
          end
        end
        raw_args = hash.key?(:args) ? hash[:args] : hash[:arguments]
        name = hash[:name]
        {
          id: hash[:id],
          name: name.nil? ? nil : name.to_s,
          args: normalize_tool_args(raw_args)
        }
      end

      # Normalize a single message (Hash or message-like object) to a Hash
      # with symbol keys. Returns nil for unsupported values.
      def normalize(message)
        return message.dup if message.is_a?(String)

        raw =
          if message.is_a?(Hash)
            message
          elsif message.respond_to?(:role) || message.respond_to?(:content)
            out = {}
            out[:id] = message.id if message.respond_to?(:id)
            out[:role] = message.role if message.respond_to?(:role)
            out[:role] ||= message.type if message.respond_to?(:type)
            out[:content] = message.content if message.respond_to?(:content)
            out[:tool_calls] = message.tool_calls if message.respond_to?(:tool_calls)
            out[:name] = message.name if message.respond_to?(:name)
            out[:tool_call_id] = message.tool_call_id if message.respond_to?(:tool_call_id)
            out[:status] = message.status if message.respond_to?(:status)
            if message.respond_to?(:additional_kwargs)
              out[:additional_kwargs] = message.additional_kwargs
            end
            out
          elsif message.respond_to?(:type)
            out = {}
            out[:id] = message.id if message.respond_to?(:id)
            out[:role] = message.type
            out[:content] = message.content if message.respond_to?(:content)
            out[:tool_calls] = message.tool_calls if message.respond_to?(:tool_calls)
            out[:name] = message.name if message.respond_to?(:name)
            out[:tool_call_id] = message.tool_call_id if message.respond_to?(:tool_call_id)
            out
          elsif message.respond_to?(:to_h)
            converted = message.to_h
            converted.is_a?(Hash) ? converted : nil
          end
        return nil unless raw.is_a?(Hash)

        hash = symbolize_top(raw)
        normalized_role = normalize_role(hash[:role] || hash[:type])
        if hash.key?(:type) && !hash.key?(:role) && STANDARD_ROLES.include?(normalized_role)
          hash.delete(:type)
        end
        hash[:role] = normalized_role if normalized_role
        if hash.key?(:toolCalls)
          hash[:tool_calls] ||= hash.delete(:toolCalls)
        end
        if hash[:role] == :assistant || hash.key?(:tool_calls)
          hash[:tool_calls] = normalize_tool_calls(hash[:tool_calls])
        end
        if hash.key?(:role) && (!hash.key?(:content) || hash[:content].nil?)
          hash[:content] = ""
        end
        hash
      end

      # Whether the value looks like a message rather than a state update.
      def message?(value)
        return false if value.nil?

        if value.is_a?(Hash)
          return true if value.key?(:role) || value.key?("role")
          return true if value.key?(:content) || value.key?("content")
          return true if value.key?(:tool_calls) || value.key?("tool_calls")
          return true if value.key?(:type) || value.key?("type")

          false
        else
          !value.is_a?(String) && (value.respond_to?(:role) || value.respond_to?(:content))
        end
      end

      def last_message(messages)
        messages.is_a?(Array) ? messages.last : nil
      end

      # @api private
      def symbolize_top(hash)
        hash.each_with_object({}) do |(key, value), out|
          out[key.respond_to?(:to_sym) ? key.to_sym : key] = value
        end
      end

      # @api private
      def normalize_tool_args(raw_args)
        case raw_args
        when nil
          {}
        when String
          stripped = raw_args.strip
          return {} if stripped.empty?

          begin
            parsed = JSON.parse(stripped)
            parsed.is_a?(Hash) ? LangGraph.deep_symbolize(parsed) : raw_args
          rescue JSON::ParserError
            raw_args
          end
        when Hash
          LangGraph.deep_symbolize(raw_args)
        else
          raw_args
        end
      end
    end
  end
end
