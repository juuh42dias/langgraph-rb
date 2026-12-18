# frozen_string_literal: true

module LangGraph
  # Functional API: turn plain functions/blocks into graphs with `entrypoint`
  # and run units of work as tasks with caching, retries and interrupts.
  #
  # @example
  #   double = LangGraph.task(:double) { |x| x * 2 }
  #   workflow = LangGraph.entrypoint do |input, previous: nil|
  #     f = double.call(input)
  #     f.result + (previous || 0)
  #   end
  #   workflow.invoke(3, { configurable: { thread_id: "1" } })
  module Functional
    # Return value of an entrypoint that decouples the value returned to the
    # caller from the value saved as `previous` for the next run.
    Final = Struct.new(:value, :save, keyword_init: true)

    # Lazy future returned by TaskFunction#call. Executes the scheduled task
    # the first time `result` is called.
    class TaskFuture
      def initialize(task, runner, loop_obj)
        @task = task
        @runner = runner
        @loop = loop_obj
        @done = false
        @value = nil
      end

      def done?
        @done
      end

      def result(_timeout = nil)
        run! unless @done
        @value
      end
      alias value result

      private

      def finish_from_writes(writes)
        err = writes.find { |c, _| c == Constants::ERROR }
        raise err[1] if err

        ret = writes.find { |c, _| c == Constants::RETURN }
        @value = ret ? ret[1] : nil
        @done = true
      end

      def run!
        if @task.writes.any? { |c, _| c == Constants::RETURN || c == Constants::ERROR }
          finish_from_writes(@task.writes)
          return
        end
        if @loop
          statuses = Pregel::TaskStatusReader.read_task_statuses(@loop.checkpoint_pending_writes)
          status = statuses[@task.id]
          if status && status.finished?
            if status.error
              @done = true
              raise status.error
            end
            ret = status.output.find { |c, _| c == Constants::RETURN }
            @value = ret ? ret[1] : nil
            @done = true
            return
          end
        end
        begin
          @runner.execute_child(@task)
          @done = true
          finish_from_writes(@task.writes)
        rescue StandardError
          @done = true
          raise
        end
      end
    end

    # Runnable wrapper executing a TaskFunction block as a PUSH task.
    class TaskRunnable
      attr_reader :name

      def initialize(task_fn)
        @task_fn = task_fn
        @name = task_fn.name
      end

      def invoke(input, config)
        args, kwargs = input
        LangGraph::Context.with_config(config) do
          result =
            if kwargs.nil? || kwargs.empty?
              @task_fn.block.call(*args)
            else
              @task_fn.block.call(*args, **kwargs)
            end
          send_fn = config[Constants::CONF][Constants::CONFIG_KEY_SEND]
          send_fn.call([[Constants::RETURN, result]]) if send_fn
          result
        end
      end

      def inspect
        "#<LangGraph::Functional::TaskRunnable #{name}>"
      end
    end

    # A unit of work that can be called from inside an entrypoint or another
    # task. Calling it schedules a task and returns a TaskFuture.
    class TaskFunction
      attr_reader :name, :block, :retry_policy, :cache_policy, :timeout

      def initialize(name:, block:, retry_policy: nil, cache_policy: nil, timeout: nil)
        @name = name
        @block = block
        @retry_policy = retry_policy
        @cache_policy = cache_policy
        @timeout = TimeoutPolicy.coerce(timeout)
      end

      def call(*args, **kwargs)
        config = LangGraph.get_config
        impl = config[Constants::CONF][Constants::CONFIG_KEY_CALL]
        raise RuntimeError, "Task can only be called inside an entrypoint or task" if impl.nil?

        impl.call(self, [args, kwargs], retry_policy: @retry_policy,
                  cache_policy: @cache_policy, timeout: @timeout)
      end

      def to_pregel_node
        TaskRunnable.new(self)
      end

      def inspect
        "#<LangGraph::Functional::TaskFunction #{name}>"
      end
    end

    module_function

    # Create a task function from a block.
    def task(name = nil, retry_policy: nil, cache_policy: nil, timeout: nil, &block)
      raise ArgumentError, "task requires a block" unless block

      TaskFunction.new(name: (name || :task).to_sym, block: block,
                       retry_policy: retry_policy, cache_policy: cache_policy, timeout: timeout)
    end

    # Create a functional-API graph from a block (like Python's @entrypoint
    # decorator). Returns a Pregel graph supporting invoke/stream/get_state.
    def entrypoint(name: nil, checkpointer: nil, store: nil, cache: nil,
                   context_schema: nil, cache_policy: nil, retry_policy: nil,
                   timeout: nil, &block)
      raise ArgumentError, "entrypoint requires a block" unless block

      fn_name = (name || :entrypoint).to_sym
      pluck_return = ->(v) { v.is_a?(Final) ? v.value : v }
      pluck_save = ->(v) { v.is_a?(Final) ? v.save : v }
      node = PregelNode.new(
        triggers: [START], channels: START, bound: block, timeout: timeout,
        writers: [Pregel::ChannelWrite.new([
          Pregel::ChannelWriteEntry.new(LangGraph::END, Pregel::PASSTHROUGH, mapper: pluck_return),
          Pregel::ChannelWriteEntry.new(Constants::PREVIOUS, Pregel::PASSTHROUGH, mapper: pluck_save)
        ])]
      )
      Pregel.new(
        nodes: { fn_name => node },
        channels: {
          START => Channels::EphemeralValue.new(key: START),
          LangGraph::END => Channels::LastValue.new(key: LangGraph::END),
          Constants::PREVIOUS => Channels::LastValue.new(key: Constants::PREVIOUS)
        },
        input_channels: START, output_channels: LangGraph::END, stream_channels: LangGraph::END,
        stream_mode: "updates", stream_eager: true, checkpointer: checkpointer, store: store,
        cache: cache, cache_policy: cache_policy, retry_policy: retry_policy || [],
        context_schema: context_schema, name: fn_name.to_s, auto_validate: true
      )
    end

    # Build an entrypoint Final value.
    def final(value:, save:)
      Final.new(value: value, save: save)
    end
  end

  def self.task(name = nil, **kwargs, &block)
    Functional.task(name, **kwargs, &block)
  end

  def self.entrypoint(**kwargs, &block)
    Functional.entrypoint(**kwargs, &block)
  end
end
