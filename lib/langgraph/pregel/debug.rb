# frozen_string_literal: true

module LangGraph
  class Pregel
    # Payload builders for stream_mode "debug", "tasks" and "checkpoints".
    module Debug
      EXCLUDED_METADATA_KEYS = %w[
        thread_id checkpoint_id checkpoint_ns checkpoint_map
        langgraph_step langgraph_node langgraph_triggers langgraph_path langgraph_checkpoint_ns
      ].freeze

      module_function

      def user_metadata(config)
        return nil if config.nil?

        md = {}
        (config[:metadata] || {}).each do |k, v|
          next if EXCLUDED_METADATA_KEYS.include?(k.to_s)

          md[k.to_sym] = v
        end
        md
      end

      # Produce "task" events for stream_mode=debug.
      def map_debug_tasks(tasks)
        payloads = []
        tasks.each do |task|
          next if task.config && (task.config[:tags] || []).include?(Constants::TAG_HIDDEN)

          payload = {
            id: task.id,
            name: task.name,
            input: task.input,
            triggers: task.triggers,
            metadata: user_metadata(task.config)
          }
          payloads << payload
        end
        payloads
      end

      def map_task_result_writes(writes)
        result = {}
        writes.each do |channel, value|
          if result.key?(channel)
            existing = result[channel]
            channel_writes = existing.is_a?(Hash) && existing.key?(:$writes) ? existing[:$writes] : [existing]
            channel_writes = channel_writes.dup
            channel_writes << value
            result[channel] = { :$writes => channel_writes }
          else
            result[channel] = value
          end
        end
        result
      end

      # Produce the "task_result" payload for stream_mode=debug / "tasks".
      def map_debug_task_results(task, writes, stream_keys)
        stream_channels = Array(stream_keys)
        result_writes = writes.select { |c, _| stream_channels.include?(c) || c == Constants::RETURN }
        interrupts = []
        writes.each do |c, v|
          next unless c == Constants::INTERRUPT

          (v.is_a?(Array) ? v : [v]).each do |i|
            interrupts << (i.respond_to?(:to_h) ? i.to_h : i)
          end
        end
        error = writes.find { |c, _| c == Constants::ERROR }
        {
          id: task.id,
          name: task.name,
          error: error ? error[1] : nil,
          interrupts: interrupts,
          result: map_task_result_writes(result_writes)
        }
      end

      def rm_pregel_keys(config)
        return nil if config.nil?

        {
          configurable: (config[Constants::CONF] || {}).reject { |k, _| k.to_s.start_with?("__pregel_") }
        }
      end

      # Build the tasks list (with writes applied) for StateSnapshot / checkpoints stream.
      def tasks_w_writes(tasks, pending_writes, states, output_keys, live: false)
        statuses = TaskStatusReader.read_task_statuses(pending_writes || [])
        out = []
        tasks.each do |task|
          status = statuses[task.id] || TaskStatus.new
          rtn = status.output.find { |chan, _| chan == Constants::RETURN }
          task_writes = status.output.reject { |chan, _| chan == Constants::RETURN }
          task_result =
            if rtn
              rtn[1]
            elsif output_keys.is_a?(Symbol) || output_keys.is_a?(String)
              filtered = task_writes.select { |chan, _| chan == output_keys.to_sym }
              mapped = map_task_result_writes(filtered)
              mapped.empty? ? nil : mapped[output_keys.to_sym]
            else
              keys = Array(output_keys).map(&:to_sym)
              filtered = task_writes.select { |chan, _| keys.include?(chan) }
              filtered.empty? ? {} : map_task_result_writes(filtered)
            end
          out << PregelTask.new(
            task.id, task.name, task.path,
            error: status.error,
            interrupts: live ? status.pending_interrupts : status.interrupts,
            state: states && states[task.id],
            result: status.finished? ? task_result : nil
          )
        end
        out
      end

      def map_debug_checkpoint(config, channels, stream_channels, metadata, tasks, pending_writes,
                               parent_config, output_keys)
        task_states = {}
        payload = {
          config: rm_pregel_keys(ConfigUtil.patch_checkpoint_map(config, metadata)),
          parent_config: rm_pregel_keys(ConfigUtil.patch_checkpoint_map(parent_config, metadata)),
          values: IO.read_channels(channels, stream_channels),
          metadata: metadata,
          next: tasks.map(&:name),
          tasks: tasks_w_writes(tasks, pending_writes, task_states, output_keys).map do |t|
            h = { id: t.id, name: t.name, state: t.state, interrupts: t.interrupts.map { |i| i.respond_to?(:to_h) ? i.to_h : i } }
            if t.error
              h[:error] = t.error
            elsif !t.result.nil?
              h[:result] = t.result
            end
            h
          end
        }
        [payload]
      end
    end
  end
end
