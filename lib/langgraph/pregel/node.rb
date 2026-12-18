# frozen_string_literal: true

require "set"

module LangGraph
  class Pregel
    DEFAULT_BOUND = lambda do |input, **_kw|
      input
    end
  end

  # Find a compiled graph referenced by a node callable (directly, or captured
  # in a closure / instance variable). Subgraphs that disabled checkpointing
  # (checkpointer: false) are not considered.
  # @api private
  def self.find_subgraph_pregel(candidate)
    candidates = [candidate]
    seen = Set.new
    until candidates.empty?
      c = candidates.shift
      next if c.nil?

      oid = c.object_id
      next if seen.include?(oid)

      seen.add(oid)
      if c.is_a?(LangGraph::Pregel)
        return nil if c.checkpointer == false

        return c
      elsif c.is_a?(Proc)
        begin
          b = c.binding
          b.local_variables.each do |v|
            val = begin
              b.local_variable_get(v)
            rescue NameError, ArgumentError
              nil
            end
            candidates << val unless val.nil? || val.equal?(c)
          end
        rescue StandardError
          nil
        end
      elsif c.is_a?(Method)
        recv = c.receiver
        unless recv.is_a?(Module)
          recv.instance_variables.each { |iv| candidates << recv.instance_variable_get(iv) }
        end
      elsif !c.is_a?(Module)
        begin
          c.instance_variables.each { |iv| candidates << c.instance_variable_get(iv) }
        rescue StandardError
          nil
        end
      end
    end
    nil
  end

  # A node in a Pregel graph: a container for the channels it reads, the
  # channels that trigger it, its bound callable and its writers.
  class PregelNode
    attr_accessor :channels, :triggers, :mapper, :writers, :bound, :retry_policy,
                  :cache_policy, :tags, :metadata, :trace_policy, :is_error_handler,
                  :error_handler_node, :subgraphs, :timeout

    def initialize(channels:, triggers:, mapper: nil, writers: nil, tags: nil,
                   metadata: nil, trace_policy: nil, bound: nil, retry_policy: nil,
                   cache_policy: nil, is_error_handler: false, error_handler_node: nil,
                   subgraphs: nil, timeout: nil)
      @channels = channels
      @triggers = Array(triggers).map { |t| t.is_a?(String) ? t.to_sym : t }
      @mapper = mapper
      @writers = writers || []
      @bound = bound.nil? ? Pregel::DEFAULT_BOUND : bound
      @cache_policy = cache_policy
      @retry_policy = retry_policy.nil? ? nil : RetryPolicy.coerce(retry_policy)
      @timeout = TimeoutPolicy.coerce(timeout)
      @tags = tags
      @metadata = metadata
      @trace_policy = trace_policy
      @is_error_handler = is_error_handler
      @error_handler_node = error_handler_node
      if !subgraphs.nil?
        @subgraphs = subgraphs
      elsif !@bound.equal?(Pregel::DEFAULT_BOUND)
        found = LangGraph.find_subgraph_pregel(@bound)
        @subgraphs = found ? [found] : []
      else
        @subgraphs = []
      end
    end

    def copy(update = {})
      attrs = {
        channels: @channels, triggers: @triggers, mapper: @mapper, writers: @writers,
        tags: @tags, metadata: @metadata, trace_policy: @trace_policy, bound: @bound,
        retry_policy: @retry_policy, cache_policy: @cache_policy,
        is_error_handler: @is_error_handler, error_handler_node: @error_handler_node,
        subgraphs: @subgraphs, timeout: @timeout
      }.merge(update)
      self.class.new(**attrs)
    end

    # Writers with consecutive ChannelWrites merged.
    def flat_writers
      writers = @writers.dup
      while writers.size > 1 && writers[-1].is_a?(Pregel::ChannelWrite) && writers[-2].is_a?(Pregel::ChannelWrite)
        merged = Pregel::ChannelWrite.new(writers[-2].writes + writers[-1].writes)
        writers[-2] = merged
        writers.pop
      end
      writers
    end

    # Returns self when the node has any work to do, nil otherwise.
    def node
      return nil if @bound.equal?(Pregel::DEFAULT_BOUND) && flat_writers.empty?

      self
    end

    def input_cache_key
      [@mapper, Array(@channels).map(&:to_sym)]
    end

    def default_bound?
      @bound.equal?(Pregel::DEFAULT_BOUND)
    end

    # Execute this node: run the bound callable, then run writers on its output.
    def invoke(input, config)
      output = invoke_bound(input, config)
      flat_writers.each do |writer|
        writer.invoke(output, config)
      end
      output
    end

    private

    def invoke_bound(input, config)
      return input if default_bound?

      if @bound.is_a?(LangGraph::Pregel)
        return @bound.invoke(input, config)
      end

      error = config.dig(Constants::CONF, Constants::CONFIG_KEY_NODE_ERROR)
      LangGraph::Context.with_config(config) do
        CallableUtil.invoke(@bound, input, config, error: error)
      end
    end
  end
end
