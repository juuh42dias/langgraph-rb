# frozen_string_literal: true

require "json"
require_relative "messages"

module LangGraph
  module Prebuilt
    # A node that executes tool calls found in the last assistant message.
    #
    # Tool definitions may be:
    # - a callable object responding to `#call` and `#name` (e.g. a `Method`),
    # - a Hash `{ name:, description:, func:, args_schema: }`, or
    # - any object responding to `name` and `call` (optional `description`,
    #   `args_schema`).
    #
    # Tool call arguments are passed as keyword arguments when the callable
    # declares matching keywords, as positional arguments matched by parameter
    # name, or as a single symbol-keyed Hash when the callable takes one
    # positional parameter that does not match an argument key. Zero-argument
    # callables receive no arguments. Tools may declare `runtime:`, `config:`,
    # `store:`, `state:`, `writer:`, `previous:`, `tool_call:` or
    # `tool_call_id:` keywords to receive injected context.
    class ToolNode
      INVALID_TOOL_NAME_TEMPLATE = "Error: %<name>s is not a valid tool, try one of [%<tools>s]."
      TOOL_CALL_ERROR_TEMPLATE = "Error: %<error>s\n Please fix your mistakes."

      ToolDefinition = Struct.new(:name, :description, :func, :args_schema, keyword_init: true) do
        def call(*args, **kwargs, &block)
          if kwargs.empty?
            func.call(*args, &block)
          else
            func.call(*args, **kwargs, &block)
          end
        end

        def to_h
          { name: name, description: description, func: func, args_schema: args_schema }
        end
      end

      attr_reader :tools_by_name, :messages_key, :name, :tags, :handle_tool_errors

      def initialize(tools, messages_key: :messages, name: :tools, handle_tool_errors: true, tags: nil)
        @messages_key = messages_key.to_sym
        @name = (name || :tools).to_sym
        @tags = tags
        @handle_tool_errors = handle_tool_errors
        @tools_by_name = {}
        tool_list =
          if tools.nil?
            []
          elsif tools.is_a?(Array)
            tools
          else
            [tools]
          end
        tool_list.each do |tool|
          definition = normalize_tool(tool)
          if @tools_by_name.key?(definition.name)
            raise ArgumentError, "Duplicate tool name: #{definition.name.inspect}"
          end

          @tools_by_name[definition.name] = definition
        end
      end

      # Node-compatible entry point. Accepts an optional positional config Hash
      # (direct invocation) and the keyword injections supplied by Pregel.
      def call(state, *args, config: nil, runtime: nil, writer: nil, store: nil, previous: nil, **kwargs)
        positional = args.first
        if positional.is_a?(LangGraph::Runtime)
          runtime ||= positional
        elsif positional.is_a?(Hash)
          config ||= positional
        end
        config = kwargs[:config] if config.nil? && kwargs.key?(:config)
        runtime ||= kwargs[:runtime] if kwargs.key?(:runtime)
        runtime ||= LangGraph::CallableUtil.runtime_for(config)
        execute(
          state,
          config: config,
          runtime: runtime,
          writer: writer || runtime.stream_writer,
          store: store || runtime.store,
          previous: previous.nil? ? runtime.previous : previous
        )
      end
      alias invoke call

      private

      def normalize_tool(tool)
        case tool
        when ToolDefinition
          tool
        when Hash
          hash = Messages.symbolize_top(tool)
          raw_name = hash[:name]
          func = hash[:func] || hash[:callable] || hash[:function]
          raise ArgumentError, "Tool hash requires :name" if raw_name.nil?
          unless func.respond_to?(:call)
            raise ArgumentError, "Tool #{raw_name.inspect} requires a callable :func"
          end

          ToolDefinition.new(
            name: raw_name.to_s,
            description: hash[:description],
            func: func,
            args_schema: hash[:args_schema] || hash[:schema]
          )
        else
          unless tool.respond_to?(:call)
            raise ArgumentError,
                  "Tool must be callable or a Hash with :name and :func, got #{tool.class}"
          end
          raw_name = tool.respond_to?(:name) ? tool.name : nil
          if raw_name.nil? || raw_name.to_s.empty?
            raise ArgumentError,
                  "Tool callable must define #name (or be passed as { name:, func: })"
          end

          ToolDefinition.new(
            name: raw_name.to_s,
            description: tool.respond_to?(:description) ? tool.description : nil,
            func: tool,
            args_schema: tool.respond_to?(:args_schema) ? tool.args_schema : nil
          )
        end
      end

      def execute(state, config:, runtime:, writer:, store:, previous:)
        calls, state_for_injection = parse_input(state)
        return { @messages_key => [] } if calls.empty?

        results = calls.map do |call|
          run_tool_call(call, state_for_injection,
                        config: config, runtime: runtime, writer: writer,
                        store: store, previous: previous)
        end
        combine_results(results)
      end

      def parse_input(input)
        if input.is_a?(Array)
          if !input.empty? && input.all? { |item| direct_tool_call?(item) }
            calls = input.map { |item| Messages.normalize_tool_call(item) }.compact
            return [calls, { @messages_key => input }]
          end

          messages = input
          state_for_injection = { @messages_key => input }
        elsif input.is_a?(Hash)
          messages =
            if input.key?(@messages_key)
              input[@messages_key]
            else
              input[@messages_key.to_s]
            end
          state_for_injection = input
        elsif input.respond_to?(@messages_key)
          messages = input.public_send(@messages_key)
          state_for_injection = input
        else
          raise ArgumentError, "No messages found in input: #{input.inspect}"
        end

        raise ArgumentError, "No messages found in input: #{input.inspect}" if messages.nil?

        messages = [messages] unless messages.is_a?(Array)
        raise ArgumentError, "No messages found in input" if messages.empty?

        candidate =
          if assistant_message?(messages.last)
            messages.last
          else
            messages.reverse.find { |message| assistant_message?(message) }
          end
        raise ArgumentError, "No AIMessage found in input" if candidate.nil?

        [Messages.tool_calls(candidate), state_for_injection]
      end

      def assistant_message?(message)
        return true if Messages.role(message) == :assistant
        return true if message.is_a?(Hash) && Messages.role(message).nil? &&
                       (message.key?(:tool_calls) || message.key?("tool_calls"))

        false
      end

      def direct_tool_call?(item)
        return false unless item.is_a?(Hash)

        has_name = item.key?(:name) || item.key?("name")
        has_args = item.key?(:args) || item.key?("args") ||
                   item.key?(:arguments) || item.key?("arguments")
        has_role = item.key?(:role) || item.key?("role") ||
                   item.key?(:content) || item.key?("content")
        return false if has_role

        has_name && (has_args || (item[:type] || item["type"]).to_s == "tool_call")
      end

      def run_tool_call(call, state, config:, runtime:, writer:, store:, previous:)
        tool_name = call[:name].to_s
        tool = @tools_by_name[tool_name]
        if tool.nil?
          content = format(
            INVALID_TOOL_NAME_TEMPLATE,
            name: tool_name,
            tools: @tools_by_name.keys.join(", ")
          )
          raise ArgumentError, content unless @handle_tool_errors

          return error_message(call, content)
        end

        begin
          output = invoke_tool(tool, call, state,
                               config: config, runtime: runtime, writer: writer,
                               store: store, previous: previous)
          normalize_tool_output(output, call)
        rescue LangGraph::GraphBubbleUp
          raise
        rescue StandardError => e
          handled, content = handle_error(e, call)
          raise unless handled

          error_message(call, content)
        end
      end

      def invoke_tool(tool, call, state, config:, runtime:, writer:, store:, previous:)
        args = call[:args]
        unless args.is_a?(Hash)
          raise ArgumentError, "Tool #{call[:name].inspect} args must be a Hash, got #{args.class}"
        end

        args = Messages.symbolize_top(args)
        injections = {
          runtime: runtime,
          config: config,
          store: store,
          state: state,
          writer: writer,
          stream_writer: writer,
          heartbeat: runtime&.heartbeat,
          previous: previous,
          tool_call: call,
          tool_call_id: call[:id]
        }
        invoke_with_args(tool.func, args, injections, tool_name: tool.name)
      end

      def invoke_with_args(callable, args, injections, tool_name:)
        params = LangGraph::CallableUtil.parameters_for(callable)
        positional_defs = params.select { |type, _| %i[req opt].include?(type) }
        has_rest = params.any? { |type, _| type == :rest }
        keyword_defs = params.select { |type, _| %i[key keyreq].include?(type) }
        keyword_names = keyword_defs.map(&:last)
        has_keyrest = params.any? { |type, _| type == :keyrest }

        kwargs = {}
        if has_keyrest
          kwargs.merge!(args)
        else
          keyword_names.each do |name|
            kwargs[name] = args[name] if args.key?(name)
          end
        end
        injections.each do |name, value|
          kwargs[name] = value if keyword_names.include?(name)
        end

        positional = []
        if positional_defs.empty?
          # no positional arguments
        elsif positional_defs.size == 1 && !has_rest
          _type, name = positional_defs.first
          positional = [args.key?(name) ? args[name] : args]
        else
          positional_defs.each do |type, name|
            if args.key?(name)
              positional << args[name]
            elsif type == :req
              raise ArgumentError, "Tool #{tool_name.inspect} missing required argument: #{name}"
            else
              break
            end
          end
        end

        if kwargs.empty?
          callable.call(*positional)
        else
          callable.call(*positional, **kwargs)
        end
      end

      def normalize_tool_output(output, call)
        return output if output.is_a?(LangGraph::Command)

        if Messages.role(output) == :tool
          message = Messages.normalize(output) || {}
          message[:role] = :tool
          message[:tool_call_id] = call[:id] if message[:tool_call_id].nil?
          message[:name] = call[:name] if message[:name].nil?
          message[:content] = format_tool_content(message[:content])
          return message
        end

        Messages.tool(
          format_tool_content(output),
          tool_call_id: call[:id],
          name: call[:name]
        )
      end

      def format_tool_content(output)
        return output if output.is_a?(String)

        begin
          JSON.generate(output)
        rescue StandardError
          output.to_s
        end
      end

      def error_message(call, content)
        {
          role: :tool,
          content: content.to_s,
          tool_call_id: call[:id],
          name: call[:name],
          status: :error
        }
      end

      def handle_error(error, _call)
        flag = @handle_tool_errors
        case flag
        when true
          [true, default_error_content(error)]
        when false, nil
          [false, nil]
        when String
          content =
            if flag.include?("%{")
              format(flag, error: error.message, message: error.message, class: error.class.name)
            else
              flag
            end
          [true, content]
        when Class
          [error.is_a?(flag), default_error_content(error)]
        when Array
          matched = flag.any? do |entry|
            if entry.is_a?(Class)
              error.is_a?(entry)
            elsif entry.respond_to?(:call)
              !!entry.call(error)
            else
              false
            end
          end
          [matched, default_error_content(error)]
        else
          if flag.respond_to?(:call)
            result = flag.call(error)
            if result.is_a?(String)
              [true, result]
            elsif result
              [true, default_error_content(error)]
            else
              [false, nil]
            end
          else
            raise ArgumentError, "Unsupported handle_tool_errors value: #{flag.inspect}"
          end
        end
      end

      def default_error_content(error)
        message = error.message.to_s
        message = error.class.name if message.empty?
        format(TOOL_CALL_ERROR_TEMPLATE, error: message)
      end

      def combine_results(results)
        if results.none? { |result| result.is_a?(LangGraph::Command) }
          return { @messages_key => results }
        end

        combined = []
        buffer = []
        flush = lambda do
          unless buffer.empty?
            combined << { @messages_key => buffer.dup }
            buffer.clear
          end
        end
        results.each do |result|
          if result.is_a?(LangGraph::Command)
            flush.call
            combined << result
          else
            buffer << result
          end
        end
        flush.call
        combined.size == 1 ? combined.first : combined
      end
    end

    # Conditional routing helper: `:tools` when the last message has tool calls,
    # otherwise `LangGraph::END`. Accepts a state Hash, a messages Array, or an
    # object exposing the messages key.
    def self.tools_condition(state, messages_key: :messages)
      messages =
        if state.is_a?(Array)
          state
        elsif state.is_a?(Hash)
          key = messages_key.to_sym
          state.key?(key) ? state[key] : state[key.to_s]
        elsif state.respond_to?(messages_key)
          state.public_send(messages_key)
        end
      messages = [] if messages.nil?
      messages = [messages] unless messages.is_a?(Array)
      last = messages.last
      return LangGraph::END if last.nil?

      Messages.tool_calls(last).empty? ? LangGraph::END : :tools
    end
  end
end
