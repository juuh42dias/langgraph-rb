# frozen_string_literal: true

require "time"

module LangGraph
  module Checkpoint
    LATEST_VERSION = 4

    # A checkpoint together with its config, metadata and pending writes.
    CheckpointTuple = Struct.new(:config, :checkpoint, :metadata, :parent_config, :pending_writes, keyword_init: true)

    # @api private
    module Helpers
      EXCLUDED_METADATA_KEYS = %w[
        thread_id checkpoint_id checkpoint_ns checkpoint_map
        langgraph_step langgraph_node langgraph_triggers langgraph_path langgraph_checkpoint_ns
      ].freeze

      module_function

      def empty_checkpoint
        {
          v: LATEST_VERSION,
          id: LangGraph.uuid6(clock_seq: 0),
          ts: Time.now.utc.iso8601(6),
          channel_values: {},
          channel_versions: {},
          versions_seen: {},
          pending_sends: [],
          updated_channels: nil
        }
      end

      def copy_checkpoint(checkpoint)
        {
          v: checkpoint[:v],
          id: checkpoint[:id],
          ts: checkpoint[:ts],
          channel_values: LangGraph.deep_copy(checkpoint[:channel_values] || {}),
          channel_versions: (checkpoint[:channel_versions] || {}).dup,
          versions_seen: (checkpoint[:versions_seen] || {}).transform_values(&:dup),
          pending_sends: (checkpoint[:pending_sends] || []).dup,
          updated_channels: checkpoint[:updated_channels]&.dup
        }
      end

      def checkpoint_id(config)
        return nil if config.nil?

        (config[Constants::CONF] || {})[Constants::CONFIG_KEY_CHECKPOINT_ID]
      end

      def checkpoint_metadata(config, metadata)
        out = {}
        (metadata || {}).each do |k, v|
          out[k] = v.is_a?(String) ? v.delete("\u0000") : v
        end
        [config && config[:metadata], config && config[Constants::CONF]].compact.each do |obj|
          next unless obj.is_a?(Hash)

          obj.each do |key, value|
            key_s = key.to_s
            next if out.key?(key) || out.key?(key_s) ||
                    EXCLUDED_METADATA_KEYS.include?(key_s) || key_s.start_with?("__")

            case value
            when String then out[key] = value.delete("\u0000")
            when Integer, TrueClass, FalseClass, Float then out[key] = value
            end
          end
        end
        out
      end
    end

    # Base class for checkpoint savers.
    class BaseCheckpointSaver
      attr_reader :serde

      def initialize(serde: nil)
        @serde = serde
      end

      # Retrieve a checkpoint tuple for the given config (latest for the
      # thread/namespace, or the specific checkpoint_id if present).
      def get_tuple(_config)
        raise NotImplementedError
      end

      # List checkpoint tuples, newest first.
      def list(_config, filter: nil, before: nil, limit: nil)
        raise NotImplementedError
      end

      # Store a checkpoint. Returns the updated config.
      def put(_config, _checkpoint, _metadata, _new_versions)
        raise NotImplementedError
      end

      # Store pending writes for a task. Returns the updated config.
      def put_writes(_config, _writes, _task_id, task_path: "")
        raise NotImplementedError
      end

      # Delete all checkpoints and writes for a thread.
      def delete_thread(_thread_id)
        nil
      end

      # Return the next version for a channel.
      def get_next_version(current, _channel = nil)
        current.nil? ? 1 : current + 1
      end
    end
  end
end
