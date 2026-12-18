# frozen_string_literal: true

require "time"

module LangGraph
  class Pregel
    module CheckpointUtil
      module_function

      def empty_checkpoint
        Checkpoint::Helpers.empty_checkpoint
      end

      def copy_checkpoint(checkpoint)
        Checkpoint::Helpers.copy_checkpoint(checkpoint)
      end

      # Build a new checkpoint from the previous one and live channel state.
      def create_checkpoint(checkpoint, channels, step, id: nil, updated_channels: nil,
                            get_next_version: nil, trigger_to_nodes: nil)
        ts = Time.now.utc.iso8601(6)
        if channels.nil?
          values = checkpoint[:channel_values]
          channel_versions = checkpoint[:channel_versions]
        else
          values = {}
          channel_versions = (checkpoint[:channel_versions] || {}).dup
          channels.each do |k, ch|
            next unless channel_versions.key?(k)

            v = ch.checkpoint
            values[k] = v unless v.equal?(MISSING)
          end
        end
        {
          v: Checkpoint::LATEST_VERSION,
          ts: ts,
          id: id || LangGraph.uuid6(clock_seq: step),
          channel_values: values,
          channel_versions: channel_versions,
          versions_seen: checkpoint[:versions_seen] || {},
          updated_channels: updated_channels.nil? ? nil : updated_channels.to_a.sort_by(&:to_s)
        }
      end

      # Construct the live channels and managed-value specs from a checkpoint.
      def channels_from_checkpoint(specs, checkpoint)
        channels = {}
        managed = {}
        values = checkpoint[:channel_values] || {}
        specs.each do |k, spec|
          if Managed.is_managed_value?(spec)
            managed[k] = spec
          elsif values.key?(k)
            channels[k] = spec.from_checkpoint(LangGraph.deep_copy(values[k]))
          else
            channels[k] = spec.copy
          end
        end
        [channels, managed]
      end

      def get_new_channel_versions(previous, current)
        current.each_with_object({}) { |(k, v), h| h[k] = v if previous[k] != v }
      end

      def get_updated_channels_from_tasks(tasks)
        set = Set.new
        tasks.each do |task|
          task.writes.each { |c, _| set.add(c) unless c == Constants::PUSH }
        end
        set
      end

      def task_id_for(checkpoint_id_bytes, *parts)
        LangGraph.digest128(checkpoint_id_bytes.b + parts.map { |p| p.to_s.b }.join)
      end
    end
  end
end
