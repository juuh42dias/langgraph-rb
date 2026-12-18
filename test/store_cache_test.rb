# frozen_string_literal: true

require_relative "test_helper"

class StoreTest < Minitest::Test
  def setup
    @store = LangGraph::Store::InMemoryStore.new
  end

  def test_put_get_delete
    @store.put(["users"], "u1", { "name" => "Alice", "age" => 30 })
    item = @store.get(["users"], "u1")
    assert_equal "u1", item.key
    assert_equal ["users"], item.namespace
    assert_equal "Alice", item.value["name"]
    assert_nil @store.get(["users"], "missing")
    @store.delete(["users"], "u1")
    assert_nil @store.get(["users"], "u1")
  end

  def test_namespace_strings_normalized
    @store.put(:users, :u1, { "name" => "Bob" })
    assert_equal "Bob", @store.get(["users"], "u1").value["name"]
  end

  def test_search_with_prefix_and_filter
    @store.put(["users", "1"], "a", { "role" => "admin", "age" => 30 })
    @store.put(["users", "1"], "b", { "role" => "user", "age" => 20 })
    @store.put(["users", "2"], "c", { "role" => "admin", "age" => 40 })
    @store.put(["teams"], "t", { "role" => "admin" })

    all = @store.search(["users"])
    assert_equal %w[a b c], all.map(&:key).sort
    admins = @store.search(["users"], filter: { "role" => "admin" })
    assert_equal %w[a c], admins.map(&:key).sort
    older = @store.search(["users"], filter: { "age" => { "$gte" => 30 } })
    assert_equal %w[a c], older.map(&:key).sort
    limited = @store.search(["users"], limit: 1)
    assert_equal 1, limited.size
  end

  def test_list_namespaces
    @store.put(["users", "1", "mem"], "a", { "v" => 1 })
    @store.put(["users", "2", "mem"], "b", { "v" => 2 })
    @store.put(["teams", "1"], "c", { "v" => 3 })
    namespaces = @store.list_namespaces
    assert_includes namespaces, %w[teams 1]
    assert_includes namespaces, %w[users 1 mem]
    assert_equal [%w[users 1 mem], %w[users 2 mem]], @store.list_namespaces(prefix: ["users"])
    assert_equal [%w[users 1 mem], %w[users 2 mem]], @store.list_namespaces(suffix: ["mem"])
    assert_equal [%w[teams 1], %w[users 1], %w[users 2]], @store.list_namespaces(max_depth: 2)
  end

  def test_ttl_expiry
    @store.put(["temp"], "k", { "v" => 1 }, ttl: 0.01)
    sleep 0.02
    assert_nil @store.get(["temp"], "k")
  end

  def test_batch
    results = @store.batch([
                             { type: "put", args: { namespace: ["ns"], key: "k", value: { "v" => 1 } } },
                             { type: "get", args: { namespace: ["ns"], key: "k" } },
                             { type: "search", args: { namespace_prefix: ["ns"] } }
                           ])
    assert_nil results[0]
    assert_equal({ "v" => 1 }, results[1].value)
    assert_equal 1, results[2].size
  end
end

class CacheTest < Minitest::Test
  def test_cache_set_get_clear
    cache = LangGraph::Cache::InMemoryCache.new
    k1 = LangGraph::CacheKey.new(ns: [:a, "n1"], key: "k1", ttl: nil)
    k2 = LangGraph::CacheKey.new(ns: [:a, "n2"], key: "k2", ttl: nil)
    k3 = LangGraph::CacheKey.new(ns: [:b, "n1"], key: "k3", ttl: nil)
    cache.set({ k1 => "v1", k2 => "v2", k3 => "v3" })
    assert_equal({ k1 => "v1", k2 => "v2" }, cache.get([k1, k2, LangGraph::CacheKey.new(ns: [:x], key: "y", ttl: nil)]))
    cache.clear([[:a]])
    assert_empty cache.get([k1, k2])
    assert_equal({ k3 => "v3" }, cache.get([k3]))
    cache.clear
    assert_empty cache.get([k3])
  end

  def test_cache_expiry
    cache = LangGraph::Cache::InMemoryCache.new
    k = LangGraph::CacheKey.new(ns: [:a], key: "k", ttl: 0.01)
    cache.set({ k => "v" })
    sleep 0.02
    assert_empty cache.get([k])
  end
end
