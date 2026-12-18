# frozen_string_literal: true

require_relative "base"

module LangGraph
  module Checkpoint
    # An in-memory checkpoint saver. Useful for tests and local development.
    class InMemorySaver < BaseCheckpointSaver
      def initialize(serde: nil)
        super
        @storage = {} # thread_id => { checkpoint_ns => { checkpoint_id => [checkpoint, metadata, parent_id] } }
        @writes = {}  # [thread_id, checkpoint_ns, checkpoint_id] => { [task_id, idx] => [task_id, channel, value, task_path] }
        @mutex = Mutex.new
      end

      def get_tuple(config)
        conf = config[Constants::CONF] || {}
        thread_id = conf[Constants::CONFIG_KEY_THREAD_ID]
        raise KeyError, "thread_id is required" if thread_id.nil?

        checkpoint_ns = (conf[Constants::CONFIG_KEY_CHECKPOINT_NS] || "").to_s
        checkpoint_id = Helpers.checkpoint_id(config)
        @mutex.synchronize do
          ns_store = (@storage[thread_id] || {})[checkpoint_ns]
          return nil unless ns_store && !ns_store.empty?

          if checkpoint_id
            saved = ns_store[checkpoint_id]
            return nil if saved.nil?
          else
            checkpoint_id = ns_store.keys.max
            saved = ns_store[checkpoint_id]
          end
          checkpoint, metadata, parent_id = saved
          build_tuple(thread_id, checkpoint_ns, checkpoint_id, checkpoint, metadata, parent_id,
                      with_id_config: true)
        end
      end

      def list(config, filter: nil, before: nil, limit: nil)
        result = []
        @mutex.synchronize do
          thread_ids = if config
                         [config[Constants::CONF][Constants::CONFIG_KEY_THREAD_ID]]
                       else
                         @storage.keys
                       end
          config_ns = config ? config[Constants::CONF][Constants::CONFIG_KEY_CHECKPOINT_NS] : nil
          config_id = config ? Helpers.checkpoint_id(config) : nil
          before_id = before ? Helpers.checkpoint_id(before) : nil
          thread_ids.each do |thread_id|
            (@storage[thread_id] || {}).each do |checkpoint_ns, ns_store|
              next if !config_ns.nil? && checkpoint_ns != config_ns

              ns_store.keys.sort.reverse_each do |checkpoint_id|
                next if config_id && checkpoint_id != config_id
                next if before_id && checkpoint_id >= before_id

                checkpoint, metadata, parent_id = ns_store[checkpoint_id]
                next if filter && !filter.all? { |k, v| metadata[k] == v || metadata[k.to_s] == v }

                if limit
                  break if limit <= 0

                  limit -= 1
                end
                result << build_tuple(thread_id, checkpoint_ns, checkpoint_id, checkpoint, metadata, parent_id,
                                      with_id_config: true)
              end
            end
          end
        end
        result
      end

      def put(config, checkpoint, metadata, _new_versions)
        conf = config[Constants::CONF] || {}
        thread_id = conf[Constants::CONFIG_KEY_THREAD_ID]
        checkpoint_ns = (conf[Constants::CONFIG_KEY_CHECKPOINT_NS] || "").to_s
        parent_id = conf[Constants::CONFIG_KEY_CHECKPOINT_ID]
        saved_metadata = Helpers.checkpoint_metadata(config, metadata)
        @mutex.synchronize do
          ns_store = ((@storage[thread_id] ||= {})[checkpoint_ns] ||= {})
          ns_store[checkpoint[:id]] = [
            LangGraph.deep_copy(checkpoint),
            LangGraph.deep_copy(saved_metadata),
            parent_id
          ]
        end
        {
          Constants::CONF => {
            Constants::CONFIG_KEY_THREAD_ID => thread_id,
            Constants::CONFIG_KEY_CHECKPOINT_NS => checkpoint_ns,
            Constants::CONFIG_KEY_CHECKPOINT_ID => checkpoint[:id]
          }
        }
      end

      def put_writes(config, writes, task_id, task_path: "")
        conf = config[Constants::CONF] || {}
        thread_id = conf[Constants::CONFIG_KEY_THREAD_ID]
        checkpoint_ns = (conf[Constants::CONFIG_KEY_CHECKPOINT_NS] || "").to_s
        checkpoint_id = conf[Constants::CONFIG_KEY_CHECKPOINT_ID]
        outer_key = [thread_id, checkpoint_ns, checkpoint_id]
        @mutex.synchronize do
          outer = (@writes[outer_key] ||= {})
          writes.each_with_index do |(channel, value), idx|
            inner_key = [task_id, Constants::WRITES_IDX_MAP.fetch(channel, idx)]
            next if inner_key[1] >= 0 && outer.key?(inner_key)

            outer[inner_key] = [task_id, channel, LangGraph.deep_copy(value), task_path]
          end
        end
        {
          Constants::CONF => {
            Constants::CONFIG_KEY_THREAD_ID => thread_id,
            Constants::CONFIG_KEY_CHECKPOINT_NS => checkpoint_ns,
            Constants::CONFIG_KEY_CHECKPOINT_ID => checkpoint_id
          }
        }
      end

      def list_threads
        @mutex.synchronize { @storage.keys }
      end

      def delete_thread(thread_id)
        @mutex.synchronize do
          @storage.delete(thread_id)
          @writes.delete_if { |k, _| k[0] == thread_id }
        end
        nil
      end

      private

      def ordered_writes(thread_id, checkpoint_ns, checkpoint_id)
        stored = @writes[[thread_id, checkpoint_ns, checkpoint_id]] || {}
        stored.sort_by do |(task_id, idx), (_tid, _channel, _value, task_path)|
          [task_path.to_s, task_id.to_s, idx.to_i]
        end.map(&:last)
      end

      def build_tuple(thread_id, checkpoint_ns, checkpoint_id, checkpoint, metadata, parent_id, with_id_config:)
        writes = ordered_writes(thread_id, checkpoint_ns, checkpoint_id)
        config = {
          Constants::CONF => {
            Constants::CONFIG_KEY_THREAD_ID => thread_id,
            Constants::CONFIG_KEY_CHECKPOINT_NS => checkpoint_ns
          }
        }
        config[Constants::CONF][Constants::CONFIG_KEY_CHECKPOINT_ID] = checkpoint_id if with_id_config
        parent_config = if parent_id
                          {
                            Constants::CONF => {
                              Constants::CONFIG_KEY_THREAD_ID => thread_id,
                              Constants::CONFIG_KEY_CHECKPOINT_NS => checkpoint_ns,
                              Constants::CONFIG_KEY_CHECKPOINT_ID => parent_id
                            }
                          }
                        end
        CheckpointTuple.new(
          config: config,
          checkpoint: LangGraph.deep_copy(checkpoint),
          metadata: LangGraph.deep_copy(metadata),
          parent_config: parent_config,
          pending_writes: writes.map { |tid, c, v, _| [tid, c, LangGraph.deep_copy(v)] }
        )
      end
    end

    # Alias kept for parity with the Python package.
    MemorySaver = InMemorySaver
  end
end
