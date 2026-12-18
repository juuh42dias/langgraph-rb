# frozen_string_literal: true

module LangGraph
  # Helpers to invoke user callables (procs, lambdas, methods, callable objects)
  # with LangGraph's dependency injection.
  #
  # Rules:
  # - The first positional argument is the node input (state).
  # - A second positional argument, if accepted, is the Runtime.
  # - Keyword arguments are injected when declared by the callable:
  #   `config:`, `runtime:`, `writer:`/`stream_writer:`, `store:`, `heartbeat:`,
  #   and `error:` (NodeError, for error handlers).
  # - Callables taking `**kwargs` receive all of the above.
  module CallableUtil
    module_function

    def parameters_for(callable)
      if callable.respond_to?(:parameters)
        callable.parameters
      elsif callable.respond_to?(:call)
        callable.method(:call).parameters
      else
        raise TypeError, "Node must be callable (respond to #call): got #{callable.class}"
      end
    rescue NameError
      []
    end

    # Invoke a user callable with the standard injection.
    def invoke(callable, input, config = nil, error: nil)
      runtime = runtime_for(config)
      params = parameters_for(callable)
      positional = params.select { |type, _| %i[req opt].include?(type) }
      has_rest = params.any? { |type, _| type == :rest }
      key_params = params.select { |type, _| type == :key || type == :keyreq }.map(&:last)
      has_keyrest = params.any? { |type, _| type == :keyrest }

      args = []
      if positional.any? || has_rest
        args << input
      end
      if positional.size >= 2 || has_rest
        args << runtime
      end

      kwargs = {}
      injections = {
        config: -> { config },
        runtime: -> { runtime },
        writer: -> { runtime.stream_writer },
        stream_writer: -> { runtime.stream_writer },
        store: -> { runtime.store },
        heartbeat: -> { runtime.heartbeat },
        previous: -> { runtime.previous },
        error: -> { error }
      }
      if has_keyrest
        injections.each { |k, fn| kwargs[k] = fn.call }
      else
        key_params.each do |name|
          fn = injections[name]
          kwargs[name] = fn.call if fn
        end
      end

      call(callable, args, kwargs)
    end

    def call(callable, args, kwargs)
      if kwargs.empty?
        callable.call(*args)
      else
        callable.call(*args, **kwargs)
      end
    end

    def runtime_for(config)
      return Runtime.new if config.nil?

      conf = config[Constants::CONF] || {}
      runtime = conf[Constants::CONFIG_KEY_RUNTIME]
      runtime = Runtime.new if runtime.nil?
      runtime
    end
  end
end
