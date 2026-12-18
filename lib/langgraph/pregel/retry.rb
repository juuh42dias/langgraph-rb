# frozen_string_literal: true

module LangGraph
  class Pregel
    module Retry
      module_function

      # Return the checkpoint namespace for the parent graph.
      def checkpoint_ns_for_parent_command(ns)
        parts = ns.to_s.split(Constants::NS_SEP)
        parts.pop while !parts.empty? && parts[-1].match?(/\A\d+\z/)
        parts.pop unless parts.empty?
        parts.pop while !parts.empty? && parts[-1].match?(/\A\d+\z/)
        parts.join(Constants::NS_SEP)
      end

      # Run a task with retries according to its retry policies.
      def run_with_retry(task, default_retry_policy, configurable: nil)
        policies = task.retry_policy && !task.retry_policy.empty? ? task.retry_policy : (default_retry_policy || [])
        attempts = 0
        first_attempt_time = Time.now.to_f
        config = task.config
        config = ConfigUtil.patch_configurable(config, configurable) if configurable

        loop do
          config = update_attempt(config, attempts, first_attempt_time)
          task.writes.clear
          begin
            return task.proc.invoke(task.input, config)
          rescue ParentCommand => exc
            ns = config[Constants::CONF][Constants::CONFIG_KEY_CHECKPOINT_NS].to_s
            cmd = exc.command
            targets = [ns, ConfigUtil.recast_checkpoint_ns(ns), task.name.to_s]
            if targets.include?(cmd.graph.to_s)
              task.writers.each { |w| w.invoke(cmd, config) }
              return nil
            elsif cmd.graph == Command::PARENT
              new_graph = checkpoint_ns_for_parent_command(ns)
              raise ParentCommand.new(
                Command.new(graph: new_graph, update: cmd.update, resume: cmd.resume, goto: cmd.goto)
              )
            end
            raise
          rescue GraphBubbleUp
            raise
          rescue StandardError => exc
            raise if policies.nil? || policies.empty?

            matching = policies.find { |policy| policy.retry_on?(exc) }
            raise unless matching

            attempts += 1
            raise if attempts >= matching.max_attempts

            interval = matching.initial_interval
            interval = [matching.max_interval, interval * (matching.backoff_factor**(attempts - 1))].min
            sleep_time = matching.jitter ? interval + rand : interval
            sleep(sleep_time) if sleep_time.positive?
            LangGraph.logger.info(
              "Retrying task #{task.name} after #{format('%.2f', sleep_time)} seconds " \
              "(attempt #{attempts}) after #{exc.class} #{exc.message}"
            )
            config = ConfigUtil.patch_configurable(config, Constants::CONFIG_KEY_RESUMING => true)
          end
        end
      end

      def update_attempt(config, attempts, first_attempt_time)
        runtime = (config[Constants::CONF] || {})[Constants::CONFIG_KEY_RUNTIME]
        return config unless runtime.is_a?(Runtime) && runtime.execution_info

        updated = runtime.patch_execution_info(
          node_attempt: attempts + 1,
          node_first_attempt_time: attempts.zero? ? first_attempt_time : runtime.execution_info.node_first_attempt_time
        )
        ConfigUtil.patch_configurable(config, Constants::CONFIG_KEY_RUNTIME => updated)
      end
    end
  end
end
