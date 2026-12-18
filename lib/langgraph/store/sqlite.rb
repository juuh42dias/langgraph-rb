# frozen_string_literal: true

require "json"
require "time"
require_relative "../store"

module LangGraph
  module Store
    # SQLite-backed long-term memory store. Requires the `sqlite3` gem.
    #
    # Values are stored as JSON, so keys come back as strings after a
    # round-trip. Supports TTL expiry and simple metadata filters.
    class SqliteStore < Base
      def initialize(conn_or_path = ":memory:")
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

      def setup
        @mutex.synchronize do
          @db.execute_batch(<<~SQL)
            CREATE TABLE IF NOT EXISTS store (
              prefix TEXT NOT NULL,
              key TEXT NOT NULL,
              value TEXT NOT NULL,
              created_at REAL NOT NULL,
              updated_at REAL NOT NULL,
              expires_at REAL,
              PRIMARY KEY (prefix, key)
            );
            CREATE INDEX IF NOT EXISTS store_prefix_idx ON store (prefix);
          SQL
        end
        self
      end

      def put(namespace, key, value, index: nil, ttl: nil)
        ns = normalize_namespace(namespace)
        now = Time.now.to_f
        expires_at = ttl ? now + ttl.to_f : nil
        @mutex.synchronize do
          existing = @db.get_first_row("SELECT created_at FROM store WHERE prefix = ? AND key = ?", [ns.to_json, key.to_s])
          created_at = existing ? existing[0] : now
          @db.execute(
            "INSERT OR REPLACE INTO store (prefix, key, value, created_at, updated_at, expires_at) VALUES (?, ?, ?, ?, ?, ?)",
            [ns.to_json, key.to_s, JSON.generate(value), created_at, now, expires_at]
          )
        end
        nil
      end

      def get(namespace, key)
        ns = normalize_namespace(namespace)
        row = @mutex.synchronize do
          @db.get_first_row("SELECT prefix, key, value, created_at, updated_at, expires_at FROM store WHERE prefix = ? AND key = ?",
                            [ns.to_json, key.to_s])
        end
        return nil if row.nil?

        prefix, k, value_json, created_at, updated_at, expires_at = row
        if expires_at && expires_at < Time.now.to_f
          delete(ns, k)
          return nil
        end
        StoreItem.new(
          value: JSON.parse(value_json), key: k, namespace: JSON.parse(prefix),
          created_at: Time.at(created_at).utc, updated_at: Time.at(updated_at).utc
        )
      end

      def search(namespace_prefix, filter: nil, limit: 10, offset: 0, query: nil)
        prefix = normalize_namespace(namespace_prefix)
        now = Time.now.to_f
        rows = @mutex.synchronize do
          @db.execute(
            "SELECT prefix, key, value, created_at, updated_at, expires_at FROM store " \
            "WHERE (expires_at IS NULL OR expires_at > ?) ORDER BY updated_at DESC, key ASC",
            [now]
          )
        end
        items = []
        rows.each do |row|
          ns = JSON.parse(row[0])
          next unless prefix.each_with_index.all? { |part, i| ns[i] == part }

          value = JSON.parse(row[2])
          next if filter && !Store::Filter.matches?(value, filter)
          next if query && !row[2].downcase.include?(query.to_s.downcase)

          items << StoreItem.new(
            value: value, key: row[1], namespace: ns,
            created_at: Time.at(row[3]).utc, updated_at: Time.at(row[4]).utc
          )
        end
        items[offset, limit] || []
      end

      def delete(namespace, key)
        ns = normalize_namespace(namespace)
        @mutex.synchronize do
          @db.execute("DELETE FROM store WHERE prefix = ? AND key = ?", [ns.to_json, key.to_s])
        end
        nil
      end

      def list_namespaces(prefix: nil, suffix: nil, max_depth: nil, limit: 100, offset: 0)
        prefix = normalize_namespace(prefix)
        suffix = normalize_namespace(suffix)
        rows = @mutex.synchronize do
          @db.execute("SELECT DISTINCT prefix FROM store WHERE (expires_at IS NULL OR expires_at > ?)", [Time.now.to_f])
        end
        result = []
        rows.each do |row|
          ns = JSON.parse(row[0])
          next if ns.empty?
          next unless prefix.each_with_index.all? { |part, i| ns[i] == part }
          if !suffix.empty?
            next unless ns.size >= suffix.size && ns[-suffix.size..] == suffix
          end

          result << (max_depth ? ns[0, max_depth] : ns)
        end
        result.uniq.sort[offset, limit] || []
      end

      def batch(ops)
        results = []
        ops.each do |op|
          kind = (op[:type] || op["type"] || op[:op]).to_s
          args = op[:args] || op["args"] || op
          case kind
          when "put"
            put(args[:namespace] || args["namespace"], args[:key] || args["key"],
                args[:value] || args["value"], ttl: args[:ttl] || args["ttl"])
            results << nil
          when "get"
            results << get(args[:namespace] || args["namespace"], args[:key] || args["key"])
          when "search"
            results << search(args[:namespace_prefix] || args["namespace_prefix"] || args[:namespace] || args["namespace"],
                              filter: args[:filter] || args["filter"],
                              limit: args[:limit] || args["limit"] || 10,
                              offset: args[:offset] || args["offset"] || 0,
                              query: args[:query] || args["query"])
          when "delete"
            results << delete(args[:namespace] || args["namespace"], args[:key] || args["key"])
          when "list_namespaces"
            results << list_namespaces(prefix: args[:prefix] || args["prefix"],
                                       suffix: args[:suffix] || args["suffix"],
                                       max_depth: args[:max_depth] || args["max_depth"],
                                       limit: args[:limit] || args["limit"] || 100,
                                       offset: args[:offset] || args["offset"] || 0)
          else
            raise ArgumentError, "Unknown batch operation: #{kind.inspect}"
          end
        end
        results
      end

      def close
        @db.close
      end

      private

      def normalize_namespace(namespace)
        Array(namespace).map(&:to_s)
      end
    end

    # Shared filter matching logic for stores.
    module Filter
      module_function

      def matches?(value, filter)
        return false unless value.is_a?(Hash)

        filter.all? do |key, condition|
          actual = lookup(value, key.to_s)
          if condition.is_a?(Hash) && condition.keys.all? { |k| k.to_s.start_with?("$") }
            condition.all? { |op, operand| operator?(actual, op.to_s, operand) }
          else
            actual == condition
          end
        end
      end

      def lookup(value, path)
        path.split(".").reduce(value) do |cur, part|
          break nil unless cur.is_a?(Hash)

          cur.key?(part) ? cur[part] : cur[part.to_sym]
        end
      end

      def operator?(actual, op, operand)
        case op
        when "$eq" then actual == operand
        when "$ne" then actual != operand
        when "$gt" then !actual.nil? && actual > operand
        when "$gte" then !actual.nil? && actual >= operand
        when "$lt" then !actual.nil? && actual < operand
        when "$lte" then !actual.nil? && actual <= operand
        when "$in" then Array(operand).include?(actual)
        when "$nin" then !Array(operand).include?(actual)
        when "$exists" then operand ? !actual.nil? : actual.nil?
        else false
        end
      end
    end
  end
end
