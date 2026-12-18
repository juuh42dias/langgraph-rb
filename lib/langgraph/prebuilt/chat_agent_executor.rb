# frozen_string_literal: true

require "json"
require_relative "messages"
require_relative "messages_state"
require_relative "validation"
require_relative "tool_node"

module LangGraph
  module Prebuilt
    # Internal helpers for `Prebuilt.create_react_agent`.
    # @api private
    module Agent
      module_function

      def resolve_state_schema(state_schema, messages_key:, response_format:)
        schema =
          if state_schema.nil?
            if messages_key == :messages
              MessagesState
            else
              LangGraph::State.build do
                field messages_key,
                      reducer: LangGraph::Prebuilt::MESSAGES_REDUCER,
                      default: -> { [] }
              end
            end
          else
            unless state_schema.is_a?(Class) && state_schema <= LangGraph::State
              raise ArgumentError, "state_schema must be a LangGraph::State subclass"
            end
            unless state_schema.fields.key?(messages_key)
              raise ArgumentError, "state_schema must define a :#{messages_key} field"
            end

            field = state_schema.fields[messages_key]
            if field.reducer.nil?
              default = field.default? ? field.default : -> { [] }
              upgraded = Class.new(state_schema)
              upgraded.field(messages_key,
                             reducer: LangGraph::Prebuilt::MESSAGES_REDUCER,
                             default: default)
              upgraded
            else
              state_schema
            end
          end

        if response_format && !schema.fields.key?(:structured_response)
          with_response = Class.new(schema)
          with_response.field(:structured_response, default: nil)
          schema = with_response
        end
        schema
      end

      # A dynamic model is a callable with two positional parameters
      # `(state, runtime)` that returns a model. Objects responding to `#invoke`
      # are always treated as static models.
      def dynamic_model?(model)
        return false if model.nil?
        return false if model.respond_to?(:invoke)
        return false unless model.respond_to?(:call)

        params = LangGraph::CallableUtil.parameters_for(model)
        positional = params.select { |type, _| %i[req opt].include?(type) }
        positional.size == 2
      end

      def resolve_dynamic_model(model, state, config)
        resolved = LangGraph::CallableUtil.invoke(model, state, config)
        if resolved.nil? || (!resolved.respond_to?(:call) && !resolved.respond_to?(:invoke))
          raise ArgumentError,
                "Dynamic model callable must return a model responding to #call or #invoke, " \
                "got #{resolved.class}"
        end

        resolved
      end

      def invoke_model(model, messages, config, runtime, state)
        if model.respond_to?(:invoke)
          invoke_model_object(model, messages, config, runtime, state)
        elsif model.respond_to?(:call)
          LangGraph::CallableUtil.invoke(model, messages, config)
        else
          raise ArgumentError, "Model must respond to #call or #invoke, got #{model.class}"
        end
      end

      def invoke_model_object(model, messages, config, runtime, state)
        params = model.method(:invoke).parameters
        positional = params.select { |type, _| %i[req opt].include?(type) }
        has_rest = params.any? { |type, _| type == :rest }
        key_params = params.select { |type, _| %i[key keyreq].include?(type) }.map(&:last)
        has_keyrest = params.any? { |type, _| type == :keyrest }

        args = [messages]
        args << config if positional.size >= 2 || has_rest
        args << runtime if positional.size >= 3
        kwargs = {}
        if has_keyrest
          kwargs[:config] = config
        else
          kwargs[:config] = config if key_params.include?(:config)
          kwargs[:runtime] = runtime if key_params.include?(:runtime)
          kwargs[:state] = state if key_params.include?(:state)
        end
        kwargs.empty? ? model.invoke(*args) : model.invoke(*args, **kwargs)
      end

      def coerce_assistant_response(response)
        raise ArgumentError, "Model returned nil" if response.nil?

        message =
          if response.is_a?(String)
            Messages.ai(response)
          else
            normalized = Messages.normalize(response)
            if normalized.nil?
              raise ArgumentError,
                    "Model returned unsupported response of type #{response.class}: #{response.inspect}"
            end

            normalized
          end
        message[:role] ||= :assistant
        message[:content] = "" if message[:content].nil?
        message[:tool_calls] = Messages.normalize_tool_calls(message[:tool_calls])
        message
      end

      def messages_from_state(state, messages_key)
        raw =
          if state.is_a?(Hash)
            state.key?(messages_key) ? state[messages_key] : state[messages_key.to_s]
          elsif state.respond_to?(messages_key)
            state.public_send(messages_key)
          end
        return [] if raw.nil?

        raw.is_a?(Array) ? raw : [raw]
      end

      def prompt_messages_for(prompt, state, config)
        case prompt
        when nil
          []
        when String
          [Messages.system(prompt)]
        when Hash
          message = Messages.normalize(prompt) || {}
          message[:role] = :system
          message[:content] = "" if message[:content].nil?
          [message]
        when Array
          prompt_items(prompt)
        else
          if prompt.respond_to?(:call)
            prompt_items(LangGraph::CallableUtil.invoke(prompt, state, config))
          elsif Messages.message?(prompt)
            message = Messages.normalize(prompt)
            message[:role] ||= :system
            message[:content] = "" if message[:content].nil?
            [message]
          else
            raise ArgumentError, "Got unexpected type for `prompt`: #{prompt.class}"
          end
        end
      end

      def prompt_items(result)
        case result
        when nil
          []
        when String
          [Messages.system(result)]
        when Array
          result.flat_map { |item| prompt_items(item) }
        else
          message = Messages.normalize(result)
          if message.nil?
            [Messages.system(result.to_s)]
          else
            message[:role] ||= :system
            message[:content] = "" if message[:content].nil?
            [message]
          end
        end
      end

      def invoke_hook(hook, state, config)
        if hook.respond_to?(:call)
          LangGraph::CallableUtil.invoke(hook, state, config)
        elsif hook.respond_to?(:invoke)
          hook.invoke(state, config)
        else
          raise ArgumentError, "Hook must be callable, got #{hook.class}"
        end
      end

      def coerce_hook_messages(value, phase:)
        case value
        when nil
          []
        when Array
          value.flat_map { |item| coerce_hook_messages(item, phase: phase) }
        when String
          [phase == :pre ? Messages.system(value) : Messages.ai(value)]
        else
          message = Messages.normalize(value)
          if message.nil?
            raise ArgumentError, "Hook returned unsupported message: #{value.inspect}"
          end

          message[:role] ||= (phase == :pre ? :system : :assistant)
          message[:content] = "" if message[:content].nil?
          [message]
        end
      end

      def hook_message_hash?(hash)
        return true if hash.key?(:role) || hash.key?(:tool_calls)
        return true if hash.key?(:content) && !hash.key?(:messages) && !hash.key?(:llm_input_messages)

        false
      end

      def same_message?(a, b)
        id_a = Messages.id(a)
        id_b = Messages.id(b)
        return id_a == id_b unless id_a.nil? || id_b.nil?

        a == b
      end

      # Interpret a hook return value:
      # - Hash with state keys: state update (`messages` appended or replaced
      #   when the returned list overlaps existing messages, `llm_input_messages`
      #   overrides model input without being persisted, other keys persisted).
      # - Hash message / message Array / String: messages appended to state.
      def process_hook_result(result, current_messages, phase:)
        out = {
          messages: current_messages,
          delta_messages: [],
          replaced: false,
          other_updates: {},
          llm_input_messages: nil
        }
        return out if result.nil?

        append = lambda do |messages|
          out[:messages] = LangGraph::Prebuilt.add_messages(current_messages, messages)
          out[:delta_messages] = messages
          out
        end

        return append.call(coerce_hook_messages(result, phase: phase)) if result.is_a?(String) || result.is_a?(Array)

        if result.is_a?(Hash)
          hash = Messages.symbolize_top(result)
          if hook_message_hash?(hash)
            return append.call(coerce_hook_messages(hash, phase: phase))
          end

          if hash.key?(:llm_input_messages)
            llm_input = hash[:llm_input_messages]
            out[:llm_input_messages] =
              llm_input.nil? ? nil : coerce_hook_messages(llm_input, phase: :pre)
          end

          if hash.key?(:messages)
            update = coerce_hook_messages(hash[:messages], phase: phase)
            unless update.empty?
              single_id_update = update.size == 1 &&
                                 !Messages.id(update.first).nil? &&
                                 current_messages.any? { |m| Messages.id(m) == Messages.id(update.first) }
              overlap = !single_id_update && update.any? do |candidate|
                current_messages.any? { |existing| same_message?(candidate, existing) }
              end
              if overlap
                out[:messages] = update
                out[:replaced] = true
              else
                out[:messages] = LangGraph::Prebuilt.add_messages(current_messages, update)
                out[:delta_messages] = update
              end
            end
          end

          hash.each do |key, value|
            next if %i[messages llm_input_messages].include?(key)

            out[:other_updates][key] = value
          end
          return out
        end

        if Messages.message?(result)
          return append.call(coerce_hook_messages(result, phase: phase))
        end

        raise ArgumentError, "Hook returned unsupported value: #{result.inspect}"
      end

      def parse_structured_response(response_format, text, config)
        if response_format.respond_to?(:call)
          LangGraph::CallableUtil.invoke(response_format, text, config)
        elsif response_format.is_a?(Hash)
          parsed = LangGraph.deep_symbolize(JSON.parse(text))
          schema =
            if Schema.schema_like?(response_format)
              response_format
            else
              Schema.normalize_properties_schema(response_format)
            end
          Schema.validate!(schema, parsed)
          parsed
        else
          raise ArgumentError,
                "Unsupported response_format: #{response_format.class}. Expected a callable or Hash schema."
        end
      end
    end

    # Create a ReAct-style tool-calling agent graph.
    #
    # Model protocol (duck-typed):
    # - Static callable `->(messages, runtime: nil, config: nil) { ... }` returning
    #   an assistant message Hash, a String, or a message-like object.
    # - Object responding to `#invoke(messages, config: ...)` (or `#call`).
    # - Dynamic callable with two positional parameters `(state, runtime)` that
    #   returns one of the above models.
    # If a static model responds to `#bind_tools`, it is called once at build
    # time with the normalized tool definitions (failures are ignored).
    #
    # Hooks receive `(state, runtime: nil, config: nil)` and may return a state
    # update Hash, a message Hash, or an Array of messages.
    #
    # `response_format` accepts a callable `->(text, ...)` (invoked with the
    # final assistant text and LangGraph injections) or a Hash schema; the parsed
    # result is stored in `:structured_response`.
    def self.create_react_agent(model, tools = [], prompt: nil, response_format: nil,
                                pre_model_hook: nil, post_model_hook: nil,
                                state_schema: nil, context_schema: nil,
                                checkpointer: nil, store: nil,
                                interrupt_before: nil, interrupt_after: nil,
                                debug: false, version: "v1", name: nil, **opts)
      version = version.to_s
      unless %w[v1 v2].include?(version)
        raise ArgumentError, "Invalid version #{version.inspect}. Supported versions are 'v1' and 'v2'."
      end
      context_schema ||= opts[:config_schema] if opts.key?(:config_schema)

      tool_node =
        if tools.is_a?(ToolNode)
          tools
        else
          tool_list =
            if tools.nil?
              []
            elsif tools.is_a?(Array)
              tools
            else
              [tools]
            end
          ToolNode.new(tool_list)
        end
      tools_by_name = tool_node.tools_by_name
      has_tools = !tools_by_name.empty?
      messages_key = tool_node.messages_key

      schema = Agent.resolve_state_schema(
        state_schema, messages_key: messages_key, response_format: response_format
      )

      dynamic = Agent.dynamic_model?(model)
      if !dynamic && has_tools && model.respond_to?(:bind_tools)
        begin
          bound = model.bind_tools(tools_by_name.values)
          model = bound unless bound.nil?
        rescue StandardError
          # Tool binding is optional for duck-typed models.
        end
      end

      agent_node = lambda do |state, runtime: nil, config: nil|
        runtime ||= LangGraph::CallableUtil.runtime_for(config)
        state = {} unless state.is_a?(Hash)
        working_state = state.dup
        working_messages = Agent.messages_from_state(state, messages_key).dup
        delta_messages = []
        replaced = false
        other_updates = {}
        llm_input_override = nil

        apply_hook = lambda do |result, phase|
          processed = Agent.process_hook_result(result, working_messages, phase: phase)
          working_messages = processed[:messages]
          delta_messages.concat(processed[:delta_messages])
          replaced ||= processed[:replaced]
          other_updates.merge!(processed[:other_updates])
          working_state = working_state.merge(processed[:other_updates])
          working_state[messages_key] = working_messages
          if phase == :pre && !processed[:llm_input_messages].nil?
            llm_input_override = processed[:llm_input_messages]
          end
        end

        if pre_model_hook
          apply_hook.call(Agent.invoke_hook(pre_model_hook, working_state, config), :pre)
        end

        model_base_messages = llm_input_override || working_messages
        prompt_state = working_state.merge(messages_key => model_base_messages)
        prompt_messages = Agent.prompt_messages_for(prompt, prompt_state, config)
        model_input_messages = prompt_messages + model_base_messages

        active_model =
          if dynamic
            Agent.resolve_dynamic_model(model, prompt_state, config)
          else
            model
          end
        raw_response = Agent.invoke_model(active_model, model_input_messages, config, runtime, prompt_state)
        assistant_message = Agent.coerce_assistant_response(raw_response)

        working_messages = working_messages + [assistant_message]
        delta_messages << assistant_message
        working_state[messages_key] = working_messages

        if post_model_hook
          apply_hook.call(Agent.invoke_hook(post_model_hook, working_state, config), :post)
        end

        updates = other_updates.dup
        if replaced
          updates[messages_key] = LangGraph::Overwrite.new(working_messages)
        else
          updates[messages_key] = delta_messages
        end

        if response_format && Messages.tool_calls(assistant_message).empty?
          text = Messages.content(assistant_message)
          if text.is_a?(String) && !text.strip.empty?
            updates[:structured_response] =
              Agent.parse_structured_response(response_format, text, config)
          end
        end
        updates
      end

      builder = LangGraph::StateGraph.new(schema, context_schema: context_schema)
      builder.add_node(:agent, agent_node)
      builder.add_edge(LangGraph::START, :agent)
      if has_tools
        builder.add_node(:tools, tool_node)
        builder.add_conditional_edges(:agent, LangGraph::Prebuilt.method(:tools_condition))
        builder.add_edge(:tools, :agent)
      else
        builder.add_edge(:agent, LangGraph::END)
      end

      builder.compile(
        checkpointer: checkpointer,
        store: store,
        interrupt_before: interrupt_before,
        interrupt_after: interrupt_after,
        debug: debug,
        name: name || "LangGraph"
      )
    end
  end
end
