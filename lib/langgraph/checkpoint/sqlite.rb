# frozen_string_literal: true

require "json"
require "time"
require_relative "base"

module LangGraph
  module Checkpoint
    # SQLite-backed checkpoint saver. Requires the `sqlite3` gem.
    #
    # @example
    #   saver = LangGraph::Checkpoint::SqliteSaver.new("checkpoints.sqlite")
    #   graph = builder.compile(checkpointer: saver)
    class SqliteSaver < BaseCheckpointSaver
      # Build a saver from a database path (or connection).
      def self.from_conn_string(conn_string)
        new(conn_string)
      end

      def initialize(conn_or_path = ":memory:", serde: nil)
        super(serde: serde)
        require "sqlite3"
        @db =
          if conn_or_path.is_a?(String)
            SQLite3::Database.new(conn_or_path)
          else
            conn_or_path
          end
        @mutex = Mutex.new
        setup
      end

      # Create the checkpoint tables if they don't exist.
      def setup
        @mutex.synchronize do
          @db.execute_batch(<<~SQL)
            CREATE TABLE IF NOT EXISTS checkpoints (
              thread_id TEXT NOT NULL,
              checkpoint_ns TEXT NOT NULL DEFAULT '',
              checkpoint_id TEXT NOT NULL,
              parent_checkpoint_id TEXT,
              type TEXT,
              checkpoint BLOB,
              metadata BLOB,
              PRIMARY KEY (thread_id, checkpoint_ns, checkpoint_id)
            );
            CREATE TABLE IF NOT EXISTS writes (
              thread_id TEXT NOT NULL,
              checkpoint_ns TEXT NOT NULL DEFAULT '',
              checkpoint_id TEXT NOT NULL,
              task_id TEXT NOT NULL,
              idx INTEGER NOT NULL,
              channel TEXT NOT NULL,
              type TEXT,
              value BLOB,
              task_path TEXT NOT NULL DEFAULT '',
              PRIMARY KEY (thread_id, checkpoint_ns, checkpoint_id, task_id, idx)
            );
          SQL
        end
        self
      end

      def get_tuple(config)
        conf = config[Constants::CONF] || {}
        thread_id = conf[Constants::CONFIG_KEY_THREAD_ID]
        raise KeyError, "thread_id is required" if thread_id.nil?

        checkpoint_ns = (conf[Constants::CONFIG_KEY_CHECKPOINT_NS] || "").to_s
        checkpoint_id = Helpers.checkpoint_id(config)
        @mutex.synchronize do
          rows =
            if checkpoint_id
              @db.execute(
                "SELECT thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, checkpoint, metadata " \
                "FROM checkpoints WHERE thread_id = ? AND checkpoint_ns = ? AND checkpoint_id = ?",
                [thread_id.to_s, checkpoint_ns, checkpoint_id]
              )
            else
              @db.execute(
                "SELECT thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, checkpoint, metadata " \
                "FROM checkpoints WHERE thread_id = ? AND checkpoint_ns = ? ORDER BY checkpoint_id DESC LIMIT 1",
                [thread_id.to_s, checkpoint_ns]
              )
            end
          return nil if rows.empty?

          row = rows[0]
          build_tuple(row, explicit_id: true)
        end
      end

      def list(config, filter: nil, before: nil, limit: nil)
        @mutex.synchronize do
          sql = +"SELECT thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, checkpoint, metadata FROM checkpoints WHERE 1=1"
          args = []
          if config
            conf = config[Constants::CONF] || {}
            sql << " AND thread_id = ?"
            args << conf[Constants::CONFIG_KEY_THREAD_ID].to_s
            ns = conf[Constants::CONFIG_KEY_CHECKPOINT_NS]
            unless ns.nil?
              sql << " AND checkpoint_ns = ?"
              args << ns.to_s
            end
            if (cid = Helpers.checkpoint_id(config))
              sql << " AND checkpoint_id = ?"
              args << cid
            end
          end
          if before && (before_id = Helpers.checkpoint_id(before))
            sql << " AND checkpoint_id < ?"
            args << before_id
          end
          sql << " ORDER BY checkpoint_id DESC"
          rows = @db.execute(sql, args)
          result = []
          rows.each do |row|
            metadata = load_blob(row[5])
            next if filter && !filter.all? { |k, v| metadata[k] == v || metadata[k.to_s] == v }

            if limit
              break if limit <= 0

              limit -= 1
            end
            result << build_tuple(row, explicit_id: true)
          end
          result
        end
      end

      def put(config, checkpoint, metadata, _new_versions)
        conf = config[Constants::CONF] || {}
        thread_id = conf[Constants::CONFIG_KEY_THREAD_ID].to_s
        checkpoint_ns = (conf[Constants::CONFIG_KEY_CHECKPOINT_NS] || "").to_s
        parent_id = conf[Constants::CONFIG_KEY_CHECKPOINT_ID]
        saved_metadata = Helpers.checkpoint_metadata(config, metadata)
        @mutex.synchronize do
          @db.execute(
            "INSERT OR REPLACE INTO checkpoints " \
            "(thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, type, checkpoint, metadata) " \
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            [thread_id, checkpoint_ns, checkpoint[:id], parent_id, "msgpack",
             dump_blob(checkpoint), dump_blob(saved_metadata)]
          )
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
        thread_id = conf[Constants::CONFIG_KEY_THREAD_ID].to_s
        checkpoint_ns = (conf[Constants::CONFIG_KEY_CHECKPOINT_NS] || "").to_s
        checkpoint_id = conf[Constants::CONFIG_KEY_CHECKPOINT_ID]
        @mutex.synchronize do
          writes.each_with_index do |(channel, value), idx|
            write_idx = Constants::WRITES_IDX_MAP.fetch(channel, idx)
            if write_idx >= 0
              @db.execute(
                "INSERT OR IGNORE INTO writes " \
                "(thread_id, checkpoint_ns, checkpoint_id, task_id, idx, channel, type, value, task_path) " \
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [thread_id, checkpoint_ns, checkpoint_id, task_id, write_idx, channel.to_s,
                 "msgpack", dump_blob(value), task_path.to_s]
              )
            else
              @db.execute(
                "INSERT OR REPLACE INTO writes " \
                "(thread_id, checkpoint_ns, checkpoint_id, task_id, idx, channel, type, value, task_path) " \
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                [thread_id, checkpoint_ns, checkpoint_id, task_id, write_idx, channel.to_s,
                 "msgpack", dump_blob(value), task_path.to_s]
              )
            end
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

      def delete_thread(thread_id)
        @mutex.synchronize do
          @db.execute("DELETE FROM checkpoints WHERE thread_id = ?", [thread_id.to_s])
          @db.execute("DELETE FROM writes WHERE thread_id = ?", [thread_id.to_s])
        end
        nil
      end

      # List distinct thread ids stored in this database.
      def list_threads
        @mutex.synchronize do
          @db.execute("SELECT DISTINCT thread_id FROM checkpoints ORDER BY thread_id").map(&:first)
        end
      end

      def close
        @db.close
      end

      private

      def build_tuple(row, explicit_id:)
        thread_id, checkpoint_ns, checkpoint_id, parent_id, checkpoint_blob, metadata_blob = row
        config = {
          Constants::CONF => {
            Constants::CONFIG_KEY_THREAD_ID => thread_id,
            Constants::CONFIG_KEY_CHECKPOINT_NS => checkpoint_ns
          }
        }
        config[Constants::CONF][Constants::CONFIG_KEY_CHECKPOINT_ID] = checkpoint_id if explicit_id
        parent_config = if parent_id && !parent_id.to_s.empty?
                          {
                            Constants::CONF => {
                              Constants::CONFIG_KEY_THREAD_ID => thread_id,
                              Constants::CONFIG_KEY_CHECKPOINT_NS => checkpoint_ns,
                              Constants::CONFIG_KEY_CHECKPOINT_ID => parent_id
                            }
                          }
                        end
        write_rows = @db.execute(
          "SELECT task_id, channel, value FROM writes " \
          "WHERE thread_id = ? AND checkpoint_ns = ? AND checkpoint_id = ? " \
          "ORDER BY task_path, task_id, idx",
          [thread_id, checkpoint_ns, checkpoint_id]
        )
        pending_writes = write_rows.map do |tid, channel, value_blob|
          [tid, channel.to_sym, load_blob(value_blob)]
        end
        CheckpointTuple.new(
          config: config,
          checkpoint: load_blob(checkpoint_blob),
          metadata: load_blob(metadata_blob),
          parent_config: parent_config,
          pending_writes: pending_writes
        )
      end

      def dump_blob(value)
        blob = Marshal.dump(value)
        SQLite3::Blob.new(blob)
      rescue TypeError, ArgumentError
        SQLite3::Blob.new(Marshal.dump({ "__unmarshalable__" => [value.class.name, value.to_s] }))
      end

      def load_blob(blob)
        return nil if blob.nil?

        data = blob.is_a?(String) ? blob : blob.to_s
        return nil if data.empty?

        value = Marshal.load(data) # rubocop:disable Security/MarshalLoad
        if value.is_a?(Hash) && value.key?("__unmarshalable__")
          klass_name, message = value["__unmarshalable__"]
          return RuntimeError.new(message)
        end
        value
      rescue TypeError, ArgumentError
        data
      end
    end

    # Async alias kept for API parity (all operations are synchronous).
    AsyncSqliteSaver = SqliteSaver
  end
end
