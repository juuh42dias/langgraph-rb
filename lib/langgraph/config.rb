# frozen_string_literal: true

require_relative "constants"

module LangGraph
  # Config manipulation helpers.
  # @api private
  module ConfigUtil
    module_function

    def default_recursion_limit
      Integer(ENV.fetch("LANGGRAPH_DEFAULT_RECURSION_LIMIT", "10007"))
    rescue ArgumentError
      10007
    end

    # Normalize a user supplied config into the internal shape.
    def ensure_config(config = nil)
      cfg = config.nil? ? {} : LangGraph.deep_symbolize(config)
      cfg = cfg.dup
      cfg[Constants::CONF] = (cfg[Constants::CONF] || {}).dup
      cfg[:recursion_limit] ||= default_recursion_limit
      cfg[:metadata] ||= {}
      cfg[:tags] ||= []
      cfg
    end

    # Merge multiple configs; later configs win, with hashes merged for
    # `configurable` and `metadata` and arrays concatenated for `tags`.
    def merge_configs(*configs)
      base = {}
      configs.each do |config|
        next if config.nil?

        config.each do |key, value|
          next if value.nil? || value == false || (value.respond_to?(:empty?) && value.empty?)

          case key
          when :metadata
            base[:metadata] = (base[:metadata] || {}).merge(value)
          when :tags
            base[:tags] = (base[:tags] || []) + Array(value)
          when Constants::CONF
            base[Constants::CONF] = (base[Constants::CONF] || {}).merge(value)
          else
            base[key] = value
          end
        end
      end
      base
    end

    # Return a new config with the configurable hash patched.
    def patch_configurable(config, patch)
      if config.nil?
        { Constants::CONF => patch }
      elsif !config.key?(Constants::CONF)
        config.merge(Constants::CONF => patch)
      else
        config.merge(Constants::CONF => config[Constants::CONF].merge(patch))
      end
    end

    # Return a new config with selected top-level keys replaced.
    def patch_config(config, **overrides)
      config.merge(overrides)
    end

    # Add the checkpoint map entry for the current namespace when the
    # checkpoint metadata has parents.
    def patch_checkpoint_map(config, metadata)
      return config if config.nil?

      parents = metadata && metadata[:parents]
      return config unless parents && !parents.empty?

      conf = config[Constants::CONF] || {}
      patch_configurable(
        config,
        Constants::CONFIG_KEY_CHECKPOINT_MAP => parents.merge(
          conf[Constants::CONFIG_KEY_CHECKPOINT_NS] => conf[Constants::CONFIG_KEY_CHECKPOINT_ID]
        )
      )
    end

    # Remove task ids from a checkpoint namespace.
    def recast_checkpoint_ns(ns)
      return "" if ns.nil? || ns.empty?

      ns.split(Constants::NS_SEP).reject { |part| part.match?(/\A\d+\z/) }
        .map { |part| part.split(Constants::NS_END)[0] }.join(Constants::NS_SEP)
    end

    def checkpoint_id(config)
      return nil if config.nil?

      (config[Constants::CONF] || {})[Constants::CONFIG_KEY_CHECKPOINT_ID]
    end
  end

  # Fiber-local context helpers used by LangGraph.get_config and friends.
  module Context
    STACK_KEY = :langgraph_config_stack

    module_function

    def current_config
      stack = Fiber[STACK_KEY]
      stack && stack.last
    end

    def with_config(config)
      stack = (Fiber[STACK_KEY] ||= [])
      stack.push(config)
      begin
        yield config
      ensure
        stack.pop
      end
    end
  end

  # Access the config of the current runnable context.
  def self.get_config
    conf = Context.current_config
    raise RuntimeError, "Called get_config outside of a runnable context" if conf.nil?

    conf
  end

  # Access the store of the current graph run.
  def self.get_store
    runtime = get_config[Constants::CONF][Constants::CONFIG_KEY_RUNTIME]
    runtime && runtime.store
  end

  # Access the stream writer of the current graph run.
  def self.get_stream_writer
    runtime = get_config[Constants::CONF][Constants::CONFIG_KEY_RUNTIME]
    runtime ? runtime.stream_writer : Runtime::NOOP_WRITER
  end

  # Access the Runtime of the current graph run.
  def self.get_runtime(_context_schema = nil)
    conf = get_config
    conf[Constants::CONF][Constants::CONFIG_KEY_RUNTIME] || DEFAULT_RUNTIME
  end
end
