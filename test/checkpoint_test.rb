# frozen_string_literal: true

require_relative "test_helper"

# Behaviour shared by every BaseCheckpointSaver implementation.
module CheckpointerContract
  def test_saver_put_get_list_delete
    saver = new_saver
    config = { configurable: { thread_id: "t1", checkpoint_ns: "" } }
    cp = LangGraph::Checkpoint::Helpers.empty_checkpoint
    cp[:channel_values] = { x: 1 }
    cp[:channel_versions] = { x: 1 }
    saved = saver.put(config, cp, { source: "input", step: -1 }, { x: 1 })
    assert_equal cp[:id], saved[:configurable][:checkpoint_id]

    tuple = saver.get_tuple(config)
    refute_nil tuple
    assert_equal cp[:id], tuple.checkpoint[:id]
    assert_equal 1, tuple.checkpoint[:channel_values][:x]
    assert_equal "input", tuple.metadata[:source]

    # second checkpoint referencing the first as parent
    cp2 = LangGraph::Checkpoint::Helpers.empty_checkpoint
    cp2[:channel_values] = { x: 2 }
    cp2[:channel_versions] = { x: 2 }
    config2 = { configurable: { thread_id: "t1", checkpoint_ns: "", checkpoint_id: cp[:id] } }
    saver.put(config2, cp2, { source: "loop", step: 0 }, { x: 2 })

    latest = saver.get_tuple(config)
    assert_equal cp2[:id], latest.checkpoint[:id]
    assert_equal cp[:id], latest.parent_config[:configurable][:checkpoint_id]

    listed = saver.list(config)
    assert_equal [cp2[:id], cp[:id]], listed.map { |t| t.checkpoint[:id] }

    filtered = saver.list(config, filter: { source: "input" })
    assert_equal [cp[:id]], filtered.map { |t| t.checkpoint[:id] }

    refute_nil saver.get_tuple({ configurable: { thread_id: "t1", checkpoint_ns: "", checkpoint_id: cp[:id] } })
    assert_nil saver.get_tuple({ configurable: { thread_id: "missing", checkpoint_ns: "" } })

    config_cp2 = { configurable: { thread_id: "t1", checkpoint_ns: "", checkpoint_id: cp2[:id] } }
    saver.put_writes(config_cp2, [[:"__resume__", "yes"]], "task-1", task_path: "~a")
    saver.put_writes(config_cp2, [[:"__resume__", "no"]], "task-1", task_path: "~a")
    # special writes overwrite
    assert_equal "no", saver.get_tuple(config_cp2).pending_writes[0][2]

    saver.delete_thread("t1")
    assert_nil saver.get_tuple(config)
  end

  def test_saver_regular_writes_are_not_overwritten
    saver = new_saver
    config = { configurable: { thread_id: "t", checkpoint_ns: "" } }
    cp = LangGraph::Checkpoint::Helpers.empty_checkpoint
    saved = saver.put(config, cp, { source: "input", step: -1 }, {})
    puts_cfg = { configurable: { thread_id: "t", checkpoint_ns: "", checkpoint_id: saved[:configurable][:checkpoint_id] } }
    saver.put_writes(puts_cfg, [[:x, 1], [:x, 2]], "task-1", task_path: "~n1")
    tuple = saver.get_tuple({ configurable: { thread_id: "t", checkpoint_ns: "", checkpoint_id: saved[:configurable][:checkpoint_id] } })
    assert_equal [[:x, 1], [:x, 2]], tuple.pending_writes.map { |w| [w[1], w[2]] }
  end

  def test_graph_with_checkpointer_persists_across_threads
    saver = new_saver
    state = build_state(x: 0, log: { reducer: :+, default: -> { [] } })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:inc) { |s| { x: s[:x] + 1, log: [s[:x] + 1] } }
    builder.set_entry_point(:inc)
    builder.set_finish_point(:inc)
    graph = builder.compile(checkpointer: saver)

    cfg1 = thread_config("thread-a")
    cfg2 = thread_config("thread-b")
    assert_equal({ x: 1, log: [1] }, graph.invoke({}, cfg1))
    assert_equal({ x: 2, log: [1, 2] }, graph.invoke({}, cfg1))
    assert_equal({ x: 1, log: [1] }, graph.invoke({}, cfg2))
  end

  def test_graph_state_snapshot_and_history
    saver = new_saver
    state = build_state(x: 0, log: { reducer: :+, default: -> { [] } })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:a) { |s| { x: s[:x] + 1, log: ["a"] } }
    builder.add_node(:b) { |s| { x: s[:x] * 2, log: ["b"] } }
    builder.add_edge(LangGraph::START, :a)
    builder.add_edge(:a, :b)
    builder.add_edge(:b, LangGraph::END)
    graph = builder.compile(checkpointer: saver)
    cfg = thread_config("hist")

    assert_equal({ x: 4, log: %w[a b] }, graph.invoke({ x: 1, log: [] }, cfg))
    snapshot = graph.get_state(cfg)
    assert_equal({ x: 4, log: %w[a b] }, snapshot.values)
    assert_equal [], snapshot.next
    assert_equal [], snapshot.interrupts
    assert snapshot.created_at
    assert snapshot.config[:configurable][:checkpoint_id]

    history = graph.get_state_history(cfg)
    assert_equal ["loop", "loop", "loop", "input"], history.map { |s| s.metadata[:source] }
    assert_equal({ x: 4, log: %w[a b] }, history[0].values)
    assert_equal({ x: 2, log: ["a"] }, history[1].values)
    assert_equal [:b], history[1].next
    assert_equal({ x: 1, log: [] }, history[2].values)
    assert_equal [:a], history[2].next

    # limit
    limited = graph.get_state_history(cfg, limit: 2)
    assert_equal 2, limited.size

    # specific checkpoint snapshot via config checkpoint_id
    earlier_id = history[1].config[:configurable][:checkpoint_id]
    earlier = graph.get_state({ configurable: { thread_id: "hist", checkpoint_id: earlier_id } })
    assert_equal({ x: 2, log: ["a"] }, earlier.values)
    assert_equal [:b], earlier.next
  end

  def test_graph_update_state
    saver = new_saver
    state = build_state(x: 0, log: { reducer: :+, default: -> { [] } })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:a) { |s| { x: s[:x] + 1 } }
    builder.add_node(:b) { |s| { x: s[:x] * 10 } }
    builder.add_edge(LangGraph::START, :a)
    builder.add_edge(:a, :b)
    builder.add_edge(:b, LangGraph::END)
    graph = builder.compile(checkpointer: saver)
    cfg = thread_config("upd")
    graph.invoke({ x: 1 }, cfg)

    graph.update_state(cfg, { x: 100 }, as_node: :a)
    assert_equal({ x: 100, log: [] }, graph.get_state(cfg).values)
    assert_equal [:b], graph.get_state(cfg).next
    assert_equal({ x: 1000, log: [] }, graph.invoke(nil, cfg))

    # update as input
    graph.update_state(cfg, { x: 7 }, as_node: :__input__)
    st = graph.get_state(cfg)
    assert_equal [:__start__], st.next

    # update with a Command (branching)
    cmd_state = build_state(x: 0)
    cb = LangGraph::StateGraph.new(cmd_state)
    cb.add_node(:a) { |s| { x: s[:x] + 1 } }
    cb.add_node(:b) { |s| { x: s[:x] + 10 } }
    cb.add_node(:c) { |s| { x: s[:x] + 100 } }
    cb.add_edge(LangGraph::START, :a)
    cb.add_edge(:b, LangGraph::END)
    cb.add_edge(:c, LangGraph::END)
    cg = cb.compile(checkpointer: saver)
    cfg2 = thread_config("upd-command")
    cg.invoke({ x: 1 }, cfg2) # x=2
    cg.update_state(cfg2, LangGraph::Command.new(goto: :c), as_node: :a)
    st2 = cg.get_state(cfg2)
    assert_equal [:c], st2.next
    assert_equal({ x: 102 }, cg.invoke(nil, cfg2))
  end

  def test_graph_update_state_clears_when_values_nil_as_end
    saver = new_saver
    state = build_state(x: 0)
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:a) { |s| { x: s[:x] + 1 } }
    builder.add_node(:b) { |s| { x: s[:x] * 10 } }
    builder.add_edge(LangGraph::START, :a)
    builder.add_edge(:a, :b)
    builder.add_edge(:b, LangGraph::END)
    graph = builder.compile(checkpointer: saver, interrupt_before: [:b])
    cfg = thread_config("clear")
    graph.invoke({ x: 1 }, cfg)
    assert_equal [:b], graph.get_state(cfg).next
    graph.update_state(cfg, nil, as_node: LangGraph::END)
    assert_equal [], graph.get_state(cfg).next
  end

  def test_graph_update_state_errors
    saver = new_saver
    state = build_state(x: 0)
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:a) { |s| { x: s[:x] + 1 } }
    builder.add_edge(LangGraph::START, :a)
    builder.add_edge(:a, LangGraph::END)
    graph = builder.compile(checkpointer: saver)
    cfg = thread_config("err")
    graph.invoke({ x: 1 }, cfg)
    assert_raises(LangGraph::InvalidUpdateError) { graph.update_state(cfg, { x: 1 }, as_node: :nope) }
  end

  def test_time_travel_fork
    saver = new_saver
    state = build_state(x: 0, log: { reducer: :+, default: -> { [] } })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:a) { |s| { x: s[:x] + 1, log: ["a"] } }
    builder.add_node(:b) { |s| { x: s[:x] * 10, log: ["b"] } }
    builder.add_edge(LangGraph::START, :a)
    builder.add_edge(:a, :b)
    builder.add_edge(:b, LangGraph::END)
    graph = builder.compile(checkpointer: saver)
    cfg = thread_config("tt")
    graph.invoke({ x: 1, log: [] }, cfg) # x=20
    history = graph.get_state_history(cfg)
    # find the checkpoint right after node a (x=2, next [:b])
    after_a = history.find { |s| s.values[:x] == 2 && s.values[:log] == ["a"] }
    refute_nil after_a
    fork_cfg = { configurable: { thread_id: "tt", checkpoint_id: after_a.config[:configurable][:checkpoint_id] } }
    # rerun from that checkpoint with a different node b behavior isn't possible, so just
    # verify replaying produces a new checkpoint whose parent is the addressed one
    result = graph.invoke({ x: 100 }, fork_cfg)
    # Replaying from the checkpoint re-executes START -> a -> b with the new input.
    assert_equal({ x: 1010, log: %w[a a b] }, result)
    fork_config_id = graph.get_state(cfg).config[:configurable][:checkpoint_id]
    refute_equal after_a.config[:configurable][:checkpoint_id], fork_config_id
  end

  def test_update_state_on_historical_checkpoint_forks
    saver = new_saver
    state = build_state(x: 0, log: { reducer: :+, default: -> { [] } })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:a) { |s| { x: s[:x] + 1, log: ["a"] } }
    builder.add_node(:b) { |s| { x: s[:x] * 10, log: ["b"] } }
    builder.add_edge(LangGraph::START, :a)
    builder.add_edge(:a, :b)
    builder.add_edge(:b, LangGraph::END)
    graph = builder.compile(checkpointer: saver)
    cfg = thread_config("state-fork")
    graph.invoke({ x: 1, log: [] }, cfg) # x=20
    after_a = graph.get_state_history(cfg)[1]
    old_id = after_a.config[:configurable][:checkpoint_id]
    graph.update_state({ configurable: { thread_id: "state-fork", checkpoint_id: old_id } }, { x: 50 }, as_node: :a)
    snapshot = graph.get_state(cfg)
    assert_equal({ x: 50, log: ["a"] }, snapshot.values)
    assert_equal [:b], snapshot.next
    assert_equal({ x: 500, log: %w[a b] }, graph.invoke(nil, cfg))
  end

  def test_durability_exit
    saver = new_saver
    state = build_state(x: 0)
    calls = 0
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:a) { |s| { x: s[:x] + 1 } }
    builder.add_node(:b) { |s| { x: s[:x] * 10 } }
    builder.add_edge(LangGraph::START, :a)
    builder.add_edge(:a, :b)
    builder.add_edge(:b, LangGraph::END)
    graph = builder.compile(checkpointer: saver)
    cfg = thread_config("exit")
    result = graph.invoke({ x: 1 }, cfg, durability: "exit")
    assert_equal({ x: 20 }, result)
    snapshot = graph.get_state(cfg)
    assert_equal({ x: 20 }, snapshot.values)
    # only the final checkpoint was persisted
    assert_equal 1, graph.get_state_history(cfg).size
  end
end

class MemorySaverTest < Minitest::Test
  include CheckpointerContract

  def new_saver
    LangGraph::Checkpoint::InMemorySaver.new
  end
end

class SqliteSaverTest < Minitest::Test
  include CheckpointerContract

  def new_saver
    LangGraph::Checkpoint::SqliteSaver.new(":memory:")
  end
end


class PostgresSaverTest < Minitest::Test
  include CheckpointerContract

  def new_saver
    require "securerandom"
    @schema = "lg_test_#{Process.pid}_#{SecureRandom.hex(4)}"
    LangGraph::Checkpoint::PostgresSaver.new(schema: @schema)
  rescue LoadError, StandardError => e
    skip "Postgres not available: #{e.message}"
  end

  def teardown
    return unless @schema

    require "pg"
    conn = PG.connect(ENV["DATABASE_URL"] || "postgresql://localhost/postgres")
    conn.exec("SET client_min_messages TO WARNING")
    conn.exec("DROP SCHEMA IF EXISTS #{@schema} CASCADE")
    conn.close
  rescue StandardError
    nil
  end
end
