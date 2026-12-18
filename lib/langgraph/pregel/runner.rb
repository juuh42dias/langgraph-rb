# frozen_string_literal: true

module LangGraph
  class Pregel
    # Executes a set of Pregel tasks sequentially (synchronously), committing
    # their writes and handling interrupts/errors.
    class PregelRunner
      def initialize(put_writes:, node_error_handler_map: nil, schedule_error_handler: nil,
                     schedule_task: nil, loop: nil)
        @put_writes = put_writes
        @node_error_handler_map = node_error_handler_map || {}
        @error_handler_nodes = @node_error_handler_map.values.to_set
        @schedule_error_handler = schedule_error_handler
        @schedule_task = schedule_task
        @loop = loop
      end

      def should_route_to_error_handler?(task)
        return false if @error_handler_nodes.include?(task.name)

        @node_error_handler_map.key?(task.name)
      end

      # Build the CONFIG_KEY_CALL implementation injected into each task's
      # config, used by the functional API (task.call).
      def build_call_impl(parent_task)
        lambda do |func, input, retry_policy: nil, cache_policy: nil, timeout: nil|
          scratchpad = parent_task.config[Constants::CONF][Constants::CONFIG_KEY_SCRATCHPAD]
          idx = scratchpad.call_counter.call
          call = Call.new(func: func, input: input, retry_policy: retry_policy,
                          cache_policy: cache_policy, timeout: timeout)
          next_task = @schedule_task.call(parent_task, idx, call)
          raise RuntimeError, "Failed to schedule functional task call" if next_task.nil?

          Functional::TaskFuture.new(next_task, self, @loop)
        end
      end

      def task_configurable(task)
        conf = {}
        if @schedule_task
          conf[Constants::CONFIG_KEY_CALL] = build_call_impl(task)
        end
        conf
      end

      # Execute and commit a child functional task synchronously.
      def execute_child(child_task)
        Retry.run_with_retry(child_task, nil, configurable: task_configurable(child_task))
        commit(child_task, nil)
      rescue GraphInterrupt => e
        commit(child_task, e)
        raise
      rescue GraphBubbleUp
        raise
      rescue StandardError => e
        commit(child_task, e)
        raise
      end

      # tasks: Array<PregelExecutableTask>. Raises on unhandled failure or
      # raises GraphInterrupt with all collected interrupts at the end.
      def tick(tasks)
        task_list = tasks.to_a
        interrupts = []
        index = 0
        while index < task_list.size
          task = task_list[index]
          index += 1
          next unless task.writes.empty?

          begin
            Retry.run_with_retry(task, nil, configurable: task_configurable(task))
            commit(task, nil)
          rescue GraphInterrupt => e
            commit(task, e)
            interrupts.concat(e.interrupts || [])
          rescue GraphBubbleUp
            raise
          rescue StandardError => e
            commit(task, e)
            if should_route_to_error_handler?(task) && @schedule_error_handler
              handler_task = @schedule_error_handler.call(task, e)
              if handler_task
                task_list << handler_task
                next
              end
            end
            raise
          end
        end
        raise GraphInterrupt.new(interrupts) unless interrupts.empty?
      end

      def commit(task, exception)
        if exception
          case exception
          when GraphInterrupt
            if exception.interrupts && !exception.interrupts.empty?
              writes = [[Constants::INTERRUPT, exception.interrupts]]
              resumes = task.writes.select { |w| w[0] == Constants::RESUME }
              writes.concat(resumes)
              @put_writes.call(task.id, writes)
            end
          when GraphBubbleUp
            # exception will be raised by the caller
          else
            task.writes << [Constants::ERROR, exception]
            if should_route_to_error_handler?(task)
              task.writes << [Constants::ERROR_SOURCE_NODE, task.name]
            end
            @put_writes.call(task.id, task.writes)
          end
        else
          if task.writes.all? { |chan, _| TaskStatusReader::CONTROL_WRITES.include?(chan) }
            task.writes << [Constants::NO_WRITES, nil]
          end
          @put_writes.call(task.id, task.writes)
        end
      end
    end
  end
end
