# frozen_string_literal: true

module LangGraph
  # Key-value store used by graphs for long-term memory (`runtime.store`).
  module Store
    StoreItem = Struct.new(:value, :key, :namespace, :created_at, :updated_at, :score, keyword_init: true)

    # Base interface for stores.
    class Base
      def put(namespace, key, value, index: nil, ttl: nil)
        raise NotImplementedError
      end

      def get(namespace, key)
        raise NotImplementedError
      end

      def search(namespace_prefix, filter: nil, limit: 10, offset: 0, query: nil)
        raise NotImplementedError
      end

      def delete(namespace, key)
        raise NotImplementedError
      end

      def list_namespaces(prefix: nil, suffix: nil, max_depth: nil, limit: 100, offset: 0)
        raise NotImplementedError
      end

      def batch(ops)
        raise NotImplementedError
      end
    end

    # A simple thread-safe in-memory store.
    class InMemoryStore < Base
      def initialize
        @mutex = Mutex.new
        @data = {} # namespace_tuple => { key => { value:, created_at:, updated_at:, expires_at: } }
      end

      def put(namespace, key, value, index: nil, ttl: nil)
        ns = normalize_namespace(namespace)
        k = key.to_s
        now = Time.now.utc
        @mutex.synchronize do
          bucket = (@data[ns] ||= {})
          existing = bucket[k]
          bucket[k] = {
            value: LangGraph.deep_copy(value),
            created_at: existing ? existing[:created_at] : now,
            updated_at: now,
            expires_at: ttl ? now + ttl : nil
          }
        end
        nil
      end

      def get(namespace, key)
        ns = normalize_namespace(namespace)
        k = key.to_s
        @mutex.synchronize do
          bucket = @data[ns]
          entry = bucket && bucket[k]
          next nil if entry.nil?
          if entry[:expires_at] && entry[:expires_at] < Time.now.utc
            bucket.delete(k)
            next nil
          end
          StoreItem.new(value: LangGraph.deep_copy(entry[:value]), key: k, namespace: ns,
                        created_at: entry[:created_at], updated_at: entry[:updated_at])
        end
      end

      def search(namespace_prefix, filter: nil, limit: 10, offset: 0, query: nil)
        prefix = normalize_namespace(namespace_prefix)
        now = Time.now.utc
        items = []
        @mutex.synchronize do
          @data.each do |ns, bucket|
            next unless prefix.each_with_index.all? { |part, i| ns[i] == part }

            bucket.each do |k, entry|
              next if entry[:expires_at] && entry[:expires_at] < now
              next unless filter.nil? || filter_matches?(entry[:value], filter)

              items << StoreItem.new(
                value: LangGraph.deep_copy(entry[:value]), key: k, namespace: ns,
                created_at: entry[:created_at], updated_at: entry[:updated_at]
              )
            end
          end
        end
        items = items.sort_by { |i| [i.updated_at.to_f, i.key] }.reverse
        items = items.select { |i| query_matches?(i.value, query) } if query
        items[offset, limit]
      end

      def delete(namespace, key)
        ns = normalize_namespace(namespace)
        k = key.to_s
        @mutex.synchronize do
          bucket = @data[ns]
          bucket&.delete(k)
          @data.delete(ns) if bucket && bucket.empty?
        end
        nil
      end

      def list_namespaces(prefix: nil, suffix: nil, max_depth: nil, limit: 100, offset: 0)
        prefix = normalize_namespace(prefix)
        suffix = normalize_namespace(suffix)
        result = []
        @mutex.synchronize do
          @data.each_key do |ns|
            next if ns.empty?
            next unless prefix.each_with_index.all? { |part, i| ns[i] == part }
            if !suffix.empty?
              next unless ns.size >= suffix.size && ns[-suffix.size..] == suffix
            end
            result << (max_depth ? ns[0, max_depth] : ns)
          end
        end
        result.uniq.sort[offset, limit]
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

      private

      def normalize_namespace(namespace)
        Array(namespace).map(&:to_s)
      end

      def filter_matches?(value, filter)
        return false unless value.is_a?(Hash)

        filter.all? do |key, condition|
          actual = lookup_path(value, key.to_s)
          if condition.is_a?(Hash) && condition.keys.all? { |k| k.to_s.start_with?("$") }
            condition.all? { |op, operand| apply_operator?(actual, op.to_s, operand) }
          else
            actual == condition
          end
        end
      end

      def lookup_path(value, path)
        path.split(".").reduce(value) do |cur, part|
          break nil unless cur.is_a?(Hash)

          cur.key?(part) ? cur[part] : cur[part.to_sym]
        end
      end

      def apply_operator?(actual, op, operand)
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

      def query_matches?(value, query)
        haystack = value.is_a?(Hash) ? value.values.join(" ") : value.to_s
        haystack.downcase.include?(query.to_s.downcase)
      end
    end
  end
end
