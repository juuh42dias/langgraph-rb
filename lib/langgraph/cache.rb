# frozen_string_literal: true

module LangGraph
  # Node result cache used by CachePolicy.
  module Cache
    # Base interface for caches.
    class Base
      # keys: Array<CacheKey>. Returns a Hash of CacheKey => cached value.
      def get(keys)
        raise NotImplementedError
      end

      # pairs: Hash of CacheKey => value (or Array of [key, value]).
      def set(pairs)
        raise NotImplementedError
      end

      # prefixes: optional array of namespace tuples to clear (nil clears all).
      def clear(prefixes = nil)
        raise NotImplementedError
      end
    end

    # Thread-safe in-memory cache with optional per-entry TTL.
    class InMemoryCache < Base
      def initialize(maxsize: nil, default_ttl: nil)
        @mutex = Mutex.new
        @data = {} # CacheKey => [value, expires_at]
        @maxsize = maxsize
        @default_ttl = default_ttl
      end

      def get(keys)
        now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        result = {}
        @mutex.synchronize do
          keys.each do |key|
            entry = @data[key]
            next if entry.nil?

            if entry[1] && entry[1] < now
              @data.delete(key)
              next
            end
            result[key] = entry[0]
          end
        end
        result
      end

      def set(pairs)
        pairs = pairs.to_a
        now = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        @mutex.synchronize do
          pairs.each do |key, value|
            ttl = key.respond_to?(:ttl) ? key.ttl : nil
            ttl = @default_ttl if ttl.nil?
            expires_at = ttl ? now + ttl : nil
            @data.delete(key)
            @data[key] = [value, expires_at]
          end
          while @maxsize && @data.size > @maxsize
            @data.shift
          end
        end
        nil
      end

      def clear(prefixes = nil)
        @mutex.synchronize do
          if prefixes.nil?
            @data.clear
          else
            prefixes.each do |prefix|
              prefix = Array(prefix)
              @data.delete_if do |key, _|
                ns = key.respond_to?(:ns) ? key.ns : (key.is_a?(Array) ? key[0] : nil)
                ns.is_a?(Array) && ns[0, prefix.size] == prefix
              end
            end
          end
        end
        nil
      end
    end
  end
end
