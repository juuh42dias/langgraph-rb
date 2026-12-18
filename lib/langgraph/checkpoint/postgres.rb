# frozen_string_literal: true

require "time"
require_relative "base"

module LangGraph
  module Checkpoint
    # Postgres-backed checkpoint saver. Requires the `pg` gem and a reachable
    # PostgreSQL database.
    #
    # Checkpoints, metadata and write values are serialized with Marshal and
    # stored as hex-encoded text so arbitrary Ruby values (Symbols, Interrupts,
    # Send packets, ...) round-trip faithfully.
    #
    # @example
    #   saver = LangGraph::Checkpoint::PostgresSaver.new(ENV.fetch("DATABASE_URL"))
    #   saver.setup
    #   graph = builder.compile(checkpointer: saver)
    class PostgresSaver < BaseCheckpointSaver
      attr_reader :conn, :schema

      # Build a saver from a Postgres connection string.
      def self.from_conn_string(conn_string, schema: "public")
        new(conn_string, schema: schema)
      end

      def initialize(conninfo = nil, schema: "public", conn: nil, serde: nil)
        super(serde: serde)
        require "pg"
        @conn = conn || PG.connect(conninfo || ENV["DATABASE_URL"] || "postgresql://localhost/postgres")
        @schema = schema.to_s
        @mutex = Mutex.new
        setup
      end

      # Create the checkpoint tables (and schema) if they don't exist.
      def setup
        @mutex.synchronize do
          @conn.exec("CREATE SCHEMA IF NOT EXISTS #{quoted_schema}")
          @conn.exec(<<~SQL)
            CREATE TABLE IF NOT EXISTS #{table("checkpoint_migrations")} (
              v INTEGER PRIMARY KEY
            );
            CREATE TABLE IF NOT EXISTS #{table("checkpoints")} (
              thread_id TEXT NOT NULL,
              checkpoint_ns TEXT NOT NULL DEFAULT '',
              checkpoint_id TEXT NOT NULL,
              parent_checkpoint_id TEXT,
              type TEXT,
              checkpoint TEXT NOT NULL,
              metadata TEXT NOT NULL DEFAULT '',
              PRIMARY KEY (thread_id, checkpoint_ns, checkpoint_id)
            );
            CREATE TABLE IF NOT EXISTS #{table("checkpoint_writes")} (
              thread_id TEXT NOT NULL,
              checkpoint_ns TEXT NOT NULL DEFAULT '',
              checkpoint_id TEXT NOT NULL,
              task_id TEXT NOT NULL,
              idx INTEGER NOT NULL,
              channel TEXT NOT NULL,
              type TEXT,
              value TEXT NOT NULL,
              task_path TEXT NOT NULL DEFAULT '',
              PRIMARY KEY (thread_id, checkpoint_ns, checkpoint_id, task_id, idx)
            );
            CREATE INDEX IF NOT EXISTS checkpoints_thread_id_idx ON #{table("checkpoints")} (thread_id);
            CREATE INDEX IF NOT EXISTS checkpoint_writes_thread_id_idx ON #{table("checkpoint_writes")} (thread_id);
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
          result =
            if checkpoint_id
              @conn.exec_params(
                "SELECT thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, checkpoint, metadata " \
                "FROM #{table('checkpoints')} WHERE thread_id = $1 AND checkpoint_ns = $2 AND checkpoint_id = $3",
                [thread_id.to_s, checkpoint_ns, checkpoint_id.to_s]
              )
            else
              @conn.exec_params(
                "SELECT thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, checkpoint, metadata " \
                "FROM #{table('checkpoints')} WHERE thread_id = $1 AND checkpoint_ns = $2 " \
                "ORDER BY checkpoint_id DESC LIMIT 1",
                [thread_id.to_s, checkpoint_ns]
              )
            end
          return nil if result.ntuples.zero?

          build_tuple(result[0], explicit_id: true)
        end
      end

      def list(config, filter: nil, before: nil, limit: nil)
        @mutex.synchronize do
          sql = +"SELECT thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, checkpoint, metadata " \
                 "FROM #{table('checkpoints')} WHERE 1=1"
          args = []
          if config
            conf = config[Constants::CONF] || {}
            args << conf[Constants::CONFIG_KEY_THREAD_ID].to_s
            sql << " AND thread_id = $#{args.size}"
            unless conf[Constants::CONFIG_KEY_CHECKPOINT_NS].nil?
              args << conf[Constants::CONFIG_KEY_CHECKPOINT_NS].to_s
              sql << " AND checkpoint_ns = $#{args.size}"
            end
            if (cid = Helpers.checkpoint_id(config))
              args << cid.to_s
              sql << " AND checkpoint_id = $#{args.size}"
            end
          end
          if before && (before_id = Helpers.checkpoint_id(before))
            args << before_id.to_s
            sql << " AND checkpoint_id < $#{args.size}"
          end
          sql << " ORDER BY checkpoint_id DESC"
          result = @conn.exec_params(sql, args)
          tuples = []
          result.each do |row|
            metadata = load_blob(row["metadata"])
            next if filter && !filter.all? { |k, v| metadata[k] == v || metadata[k.to_s] == v }

            if limit
              break if limit <= 0

              limit -= 1
            end
            tuples << build_tuple(row, explicit_id: true)
          end
          tuples
        end
      end

      def put(config, checkpoint, metadata, _new_versions)
        conf = config[Constants::CONF] || {}
        thread_id = conf[Constants::CONFIG_KEY_THREAD_ID].to_s
        checkpoint_ns = (conf[Constants::CONFIG_KEY_CHECKPOINT_NS] || "").to_s
        parent_id = conf[Constants::CONFIG_KEY_CHECKPOINT_ID]
        saved_metadata = Helpers.checkpoint_metadata(config, metadata)
        @mutex.synchronize do
          @conn.exec_params(
            "INSERT INTO #{table('checkpoints')} " \
            "(thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, type, checkpoint, metadata) " \
            "VALUES ($1, $2, $3, $4, $5, $6, $7) " \
            "ON CONFLICT (thread_id, checkpoint_ns, checkpoint_id) DO UPDATE SET " \
            "parent_checkpoint_id = EXCLUDED.parent_checkpoint_id, type = EXCLUDED.type, " \
            "checkpoint = EXCLUDED.checkpoint, metadata = EXCLUDED.metadata",
            [thread_id, checkpoint_ns, checkpoint[:id].to_s, parent_id, "msgpack",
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
              @conn.exec_params(
                "INSERT INTO #{table('checkpoint_writes')} " \
                "(thread_id, checkpoint_ns, checkpoint_id, task_id, idx, channel, type, value, task_path) " \
                "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) " \
                "ON CONFLICT (thread_id, checkpoint_ns, checkpoint_id, task_id, idx) DO NOTHING",
                [thread_id, checkpoint_ns, checkpoint_id.to_s, task_id.to_s, write_idx, channel.to_s,
                 "msgpack", dump_blob(value), task_path.to_s]
              )
            else
              @conn.exec_params(
                "INSERT INTO #{table('checkpoint_writes')} " \
                "(thread_id, checkpoint_ns, checkpoint_id, task_id, idx, channel, type, value, task_path) " \
                "VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) " \
                "ON CONFLICT (thread_id, checkpoint_ns, checkpoint_id, task_id, idx) DO UPDATE SET " \
                "channel = EXCLUDED.channel, type = EXCLUDED.type, value = EXCLUDED.value, task_path = EXCLUDED.task_path",
                [thread_id, checkpoint_ns, checkpoint_id.to_s, task_id.to_s, write_idx, channel.to_s,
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
          @conn.exec_params("DELETE FROM #{table('checkpoints')} WHERE thread_id = $1", [thread_id.to_s])
          @conn.exec_params("DELETE FROM #{table('checkpoint_writes')} WHERE thread_id = $1", [thread_id.to_s])
        end
        nil
      end

      def list_threads
        @mutex.synchronize do
          result = @conn.exec("SELECT DISTINCT thread_id FROM #{table('checkpoints')} ORDER BY thread_id")
          result.map { |row| row["thread_id"] }
        end
      end

      def close
        @conn.close unless @conn.finished?
      end

      private

      def quoted_schema
        PG::Connection.quote_ident(@schema)
      end

      def table(name)
        "#{quoted_schema}.#{PG::Connection.quote_ident(name)}"
      end

      def build_tuple(row, explicit_id:)
        thread_id = row["thread_id"]
        checkpoint_ns = row["checkpoint_ns"]
        checkpoint_id = row["checkpoint_id"]
        parent_id = row["parent_checkpoint_id"]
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
        writes_result = @conn.exec_params(
          "SELECT task_id, channel, value FROM #{table('checkpoint_writes')} " \
          "WHERE thread_id = $1 AND checkpoint_ns = $2 AND checkpoint_id = $3 " \
          "ORDER BY task_path, task_id, idx",
          [thread_id, checkpoint_ns, checkpoint_id]
        )
        pending_writes = writes_result.map do |w|
          [w["task_id"], w["channel"].to_sym, load_blob(w["value"])]
        end
        CheckpointTuple.new(
          config: config,
          checkpoint: load_blob(row["checkpoint"]),
          metadata: load_blob(row["metadata"]),
          parent_config: parent_config,
          pending_writes: pending_writes
        )
      end

      def dump_blob(value)
        Marshal.dump(value).unpack1("H*")
      rescue TypeError, ArgumentError
        Marshal.dump({ "__unmarshalable__" => [value.class.name, value.to_s] }).unpack1("H*")
      end

      def load_blob(text)
        return nil if text.nil? || text.empty?

        value = Marshal.load([text].pack("H*")) # rubocop:disable Security/MarshalLoad
        if value.is_a?(Hash) && value.key?("__unmarshalable__")
          _klass, message = value["__unmarshalable__"]
          return RuntimeError.new(message)
        end
        value
      rescue TypeError, ArgumentError
        text
      end
    end

    # Async alias kept for API parity (all operations are synchronous).
    AsyncPostgresSaver = PostgresSaver
  end
end
