# frozen_string_literal: true

require_relative "test_helper"
require "langgraph/store/sqlite"

class SqliteStoreTest < Minitest::Test
  def setup
    @store = LangGraph::Store::SqliteStore.new(":memory:")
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

  def test_put_updates_value_preserves_created_at
    @store.put(["ns"], "k", { "v" => 1 })
    first = @store.get(["ns"], "k")
    sleep 0.005
    @store.put(["ns"], "k", { "v" => 2 })
    second = @store.get(["ns"], "k")
    assert_equal 2, second.value["v"]
    assert_equal first.created_at.to_f, second.created_at.to_f
    assert second.updated_at >= first.updated_at
  end

  def test_search_filter_and_prefix
    @store.put(["users", "1"], "a", { "role" => "admin", "age" => 30 })
    @store.put(["users", "1"], "b", { "role" => "user", "age" => 20 })
    @store.put(["users", "2"], "c", { "role" => "admin", "age" => 40 })
    @store.put(["teams"], "t", { "role" => "admin" })
    assert_equal %w[a b c], @store.search(["users"]).map(&:key).sort
    assert_equal %w[a c], @store.search(["users"], filter: { "role" => "admin" }).map(&:key).sort
    assert_equal %w[a c], @store.search(["users"], filter: { "age" => { "$gte" => 30 } }).map(&:key).sort
    assert_equal 1, @store.search(["users"], limit: 1).size
  end

  def test_ttl
    @store.put(["temp"], "k", { "v" => 1 }, ttl: 0.01)
    sleep 0.02
    assert_nil @store.get(["temp"], "k")
    assert_equal [], @store.search(["temp"])
  end

  def test_list_namespaces
    @store.put(["users", "1", "mem"], "a", { "v" => 1 })
    @store.put(["users", "2", "mem"], "b", { "v" => 2 })
    @store.put(["teams", "1"], "c", { "v" => 3 })
    assert_includes @store.list_namespaces, %w[teams 1]
    assert_equal [%w[users 1 mem], %w[users 2 mem]], @store.list_namespaces(prefix: ["users"])
    assert_equal [%w[users 1 mem], %w[users 2 mem]], @store.list_namespaces(suffix: ["mem"])
    assert_equal [%w[teams 1], %w[users 1], %w[users 2]], @store.list_namespaces(max_depth: 2)
  end

  def test_batch_and_persistence_file
    @store.batch([
                   { type: "put", args: { namespace: ["ns"], key: "k", value: { "v" => 1 } } },
                   { type: "get", args: { namespace: ["ns"], key: "k" } }
                 ])
    assert_equal 1, @store.get(["ns"], "k").value["v"]

    path = File.join(Dir.mktmpdir, "store.sqlite")
    s1 = LangGraph::Store::SqliteStore.new(path)
    s1.put(["persist"], "k", { "v" => 42 })
    s1.close
    s2 = LangGraph::Store::SqliteStore.new(path)
    assert_equal 42, s2.get(["persist"], "k").value["v"]
    s2.close
  end
end
