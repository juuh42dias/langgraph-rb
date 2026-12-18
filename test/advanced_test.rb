# frozen_string_literal: true

require_relative "test_helper"

class AdvancedTest < Minitest::Test
  def test_parent_command_from_subgraph
    state = build_state(foo: "")
    child_builder = LangGraph::StateGraph.new(state)
    child_builder.add_node(:handoff) do |s|
      LangGraph::Command.new(graph: LangGraph::Command::PARENT, goto: :echo, update: { foo: "#{s[:foo]}!" })
    end
    child_builder.add_edge(LangGraph::START, :handoff)
    child_builder.add_edge(:handoff, LangGraph::END)
    child = child_builder.compile

    parent_builder = LangGraph::StateGraph.new(state)
    parent_builder.add_node(:noop) { |_s| {} }
    parent_builder.add_node(:sub, child)
    parent_builder.add_node(:echo) { |s| { foo: "#{s[:foo]}?" } }
    parent_builder.add_edge(LangGraph::START, :noop)
    parent_builder.add_edge(:noop, :sub)
    parent_builder.add_edge(:sub, LangGraph::END)
    parent = parent_builder.compile

    assert_equal({ foo: "hi!?" }, parent.invoke({ foo: "hi" }))
  end

  def test_manual_subgraph_invoke_inherits_checkpointer_and_interrupts
    saver = LangGraph::Checkpoint::InMemorySaver.new
    sub_state = LangGraph::State.build { field :bar, default: ""; field :baz }
    child_builder = LangGraph::StateGraph.new(sub_state)
    child_builder.add_node(:n1) do |_s|
      baz_value = LangGraph.interrupt("Provide baz value")
      { baz: baz_value }
    end
    child_builder.add_node(:n2) { |s| { bar: s[:bar] + s[:baz] } }
    child_builder.add_edge(LangGraph::START, :n1)
    child_builder.add_edge(:n1, :n2)
    child_builder.add_edge(:n2, LangGraph::END)
    subgraph = child_builder.compile(checkpointer: true)

    parent_state = build_state(foo: "")
    builder = LangGraph::StateGraph.new(parent_state)
    builder.add_node(:node_1) { |s| { foo: "hi! #{s[:foo]}" } }
    builder.add_node(:node_2) do |s|
      response = subgraph.invoke({ bar: s[:foo] })
      { foo: response[:bar] }
    end
    builder.add_edge(LangGraph::START, :node_1)
    builder.add_edge(:node_1, :node_2)
    builder.add_edge(:node_2, LangGraph::END)
    graph = builder.compile(checkpointer: saver)
    cfg = thread_config("manual-sub")

    first = graph.invoke({ foo: "foo" }, cfg)
    assert_equal "hi! foo", first[:foo]
    assert_equal "Provide baz value", first[:__interrupt__].first.value

    snapshot = graph.get_state(cfg, subgraphs: true)
    task = snapshot.tasks.first
    assert_equal :node_2, task.name
    assert_kind_of LangGraph::StateSnapshot, task.state
    assert_equal({ bar: "hi! foo" }, task.state.values)

    assert_equal({ foo: "hi! foobaz" }, graph.invoke(LangGraph::Command.new(resume: "baz"), cfg))
  end

  def test_mixed_command_and_dict_return
    state = build_state(foo: { reducer: :+, default: -> { "" } })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:my_node) do
      [LangGraph::Command.new(update: { foo: "a" }), { foo: "b" }]
    end
    builder.add_edge(LangGraph::START, :my_node)
    builder.add_edge(:my_node, LangGraph::END)
    assert_equal({ foo: "ab" }, builder.compile.invoke({ foo: "" }))
  end

  def test_input_and_output_schemas
    full = build_state(q: "", mid: "", a: "")
    input_schema = build_state(q: "")
    output_schema = build_state(a: "")
    builder = LangGraph::StateGraph.new(full, input_schema: input_schema, output_schema: output_schema)
    builder.add_node(:n1) { |s| { mid: "#{s[:q]}-m", q: s[:q] } }
    builder.add_node(:n2) { |s| { a: "#{s[:mid]}-a" } }
    builder.add_edge(LangGraph::START, :n1)
    builder.add_edge(:n1, :n2)
    builder.add_edge(:n2, LangGraph::END)
    graph = builder.compile
    assert_equal({ a: "Q-m-a" }, graph.invoke({ q: "Q" }))
  end

  def test_drain_via_run_control
    state = build_state(x: 0)
    control = LangGraph::RunControl.new
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:a) do |s, runtime:|
      runtime.control.request_drain("sigterm")
      { x: s[:x] + 1 }
    end
    builder.add_node(:b) { |s| { x: s[:x] * 10 } }
    builder.add_edge(LangGraph::START, :a)
    builder.add_edge(:a, :b)
    builder.add_edge(:b, LangGraph::END)
    graph = builder.compile
    error = assert_raises(LangGraph::GraphDrained) { graph.invoke({ x: 1 }, control: control) }
    assert_equal "sigterm", error.reason
    assert control.drain_requested?
  end

  def test_with_config
    state = build_state(x: 0)
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:inc) { |s| { x: s[:x] + 1 } }
    builder.add_edge(LangGraph::START, :inc)
    builder.add_conditional_edges(:inc, ->(_) { :inc })
    graph = builder.compile
    limited = graph.with_config(recursion_limit: 3)
    assert_raises(LangGraph::GraphRecursionError) { limited.invoke({ x: 0 }) }
    assert_raises(LangGraph::GraphRecursionError) { graph.with_config({ recursion_limit: 3 }).invoke({ x: 0 }) }
  end

  def test_get_state_history_filter_and_before
    saver = LangGraph::Checkpoint::InMemorySaver.new
    state = build_state(x: 0)
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:a) { |s| { x: s[:x] + 1 } }
    builder.set_entry_point(:a)
    builder.set_finish_point(:a)
    graph = builder.compile(checkpointer: saver)
    cfg = thread_config("filter")
    graph.invoke({ x: 1 }, cfg)
    graph.update_state(cfg, { x: 10 }, as_node: :a)
    all = graph.get_state_history(cfg)
    assert_equal 4, all.size
    updates_only = graph.get_state_history(cfg, filter: { source: "update" })
    assert_equal 1, updates_only.size
    assert_equal({ x: 10 }, updates_only.first.values)
    before_cfg = { configurable: { thread_id: "filter", checkpoint_id: all[0].config[:configurable][:checkpoint_id] } }
    older = graph.get_state_history(cfg, before: before_cfg)
    assert_equal all.size - 1, older.size
  end

  def test_root_channel_graph_with_command_routing
    builder = LangGraph::StateGraph.new(Hash)
    builder.add_node(:a) { |state| LangGraph::Command.new(update: state.merge(x: state[:x] + 1), goto: :b) }
    builder.add_node(:b) { |state| state.merge(x: state[:x] * 10) }
    builder.add_edge(LangGraph::START, :a)
    builder.add_edge(:b, LangGraph::END)
    graph = builder.compile
    assert_equal({ x: 20 }, graph.invoke({ x: 1 }))
  end

  def test_checkpoint_false_subgraph_is_not_listed_as_subgraph
    saver = LangGraph::Checkpoint::InMemorySaver.new
    state = build_state(x: 0)
    child_builder = LangGraph::StateGraph.new(state)
    child_builder.add_node(:inc) { |s| { x: s[:x] + 1 } }
    child_builder.add_edge(LangGraph::START, :inc)
    child_builder.add_edge(:inc, LangGraph::END)
    child = child_builder.compile(checkpointer: false)
    parent_builder = LangGraph::StateGraph.new(state)
    parent_builder.add_node(:child, child)
    parent_builder.add_edge(LangGraph::START, :child)
    parent_builder.add_edge(:child, LangGraph::END)
    parent = parent_builder.compile(checkpointer: saver)
    assert_equal({ x: 2 }, parent.invoke({ x: 1 }, thread_config("no-cp-sub")))
    # the child did not persist any checkpoint in its own namespace
    tuples = saver.list(nil)
    assert tuples.all? { |t| t.config[:configurable][:checkpoint_ns] == "" }
  end

  def test_stream_subgraph_namespaces_and_interrupt
    saver = LangGraph::Checkpoint::InMemorySaver.new
    state = build_state(x: 0)
    child_builder = LangGraph::StateGraph.new(state)
    child_builder.add_node(:ask) do |s|
      v = LangGraph.interrupt("q")
      { x: s[:x] + v }
    end
    child_builder.add_edge(LangGraph::START, :ask)
    child_builder.add_edge(:ask, LangGraph::END)
    child = child_builder.compile
    parent_builder = LangGraph::StateGraph.new(state)
    parent_builder.add_node(:child, child)
    parent_builder.add_edge(LangGraph::START, :child)
    parent_builder.add_edge(:child, LangGraph::END)
    parent = parent_builder.compile(checkpointer: saver)
    cfg = thread_config("sub-stream")
    events = parent.stream({ x: 1 }, cfg, stream_mode: "updates", subgraphs: true).to_a
    # child update is namespaced under the child node's task namespace
    resolved = events.find { |ns, payload| ns.size == 1 && payload.key?(:__interrupt__) }
    refute_nil resolved
    assert_equal "q", resolved[1][:__interrupt__].first.value
    res = parent.invoke(LangGraph::Command.new(resume: 4), cfg)
    assert_equal({ x: 5 }, res)
  end
end
