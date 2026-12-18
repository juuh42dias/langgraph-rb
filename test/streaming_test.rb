# frozen_string_literal: true

require_relative "test_helper"

class StreamingTest < Minitest::Test
  def make_graph(checkpointer: nil, **opts)
    state = build_state(x: 0, log: { reducer: :+, default: -> { [] } })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:a) do |s, writer:|
      writer.call({ progress: "a:#{s[:x]}" })
      { x: s[:x] + 1, log: ["a"] }
    end
    builder.add_node(:b) do |s|
      { x: s[:x] * 2, log: ["b"] }
    end
    builder.add_edge(LangGraph::START, :a)
    builder.add_edge(:a, :b)
    builder.add_edge(:b, LangGraph::END)
    builder.compile(checkpointer: checkpointer, **opts)
  end

  def test_stream_updates
    chunks = make_graph.stream({ x: 1 }, stream_mode: "updates").to_a
    assert_equal [{ a: { x: 2, log: ["a"] } }, { b: { x: 4, log: ["b"] } }], chunks
  end

  def test_stream_values
    chunks = make_graph.stream({ x: 1 }, stream_mode: "values").to_a
    assert_equal [{ x: 1, log: [] }, { x: 2, log: ["a"] }, { x: 4, log: %w[a b] }], chunks
  end

  def test_stream_custom
    chunks = make_graph.stream({ x: 5 }, stream_mode: "custom").to_a
    assert_equal [{ progress: "a:5" }], chunks
  end

  def test_stream_multiple_modes_yields_pairs
    chunks = make_graph.stream({ x: 1 }, stream_mode: [:updates, :values]).to_a
    assert chunks.all? { |c| c.is_a?(Array) && c.size == 2 && c[0].is_a?(String) }
    modes = chunks.map(&:first).uniq
    assert_equal %w[updates values], modes.sort
  end

  def test_stream_v2_parts
    parts = make_graph.stream({ x: 1 }, stream_mode: "updates", version: "v2").to_a
    assert_equal 2, parts.size
    assert_equal "updates", parts[0][:type]
    assert_equal [], parts[0][:ns]
    assert_equal({ a: { x: 2, log: ["a"] } }, parts[0][:data])

    value_parts = make_graph.stream({ x: 1 }, stream_mode: "values", version: "v2").to_a
    assert value_parts.all? { |p| p[:type] == "values" && p.key?(:interrupts) }
    assert_equal({ x: 4, log: %w[a b] }, value_parts.last[:data])
  end

  def test_invoke_non_values_returns_chunks
    result = make_graph.invoke({ x: 1 }, stream_mode: "updates")
    assert_equal [{ a: { x: 2, log: ["a"] } }, { b: { x: 4, log: ["b"] } }], result
  end

  def test_invoke_v2_returns_graph_output
    output = make_graph.invoke({ x: 1 }, version: "v2")
    assert_kind_of LangGraph::GraphOutput, output
    assert_equal({ x: 4, log: %w[a b] }, output.value)
    assert_equal [], output.interrupts
  end

  def test_stream_tasks_and_debug
    saver = LangGraph::Checkpoint::InMemorySaver.new
    graph = make_graph(checkpointer: saver)
    cfg = thread_config("stream-debug")
    tasks = graph.stream({ x: 1 }, cfg, stream_mode: "tasks").to_a
    names = tasks.map { |t| [t[:name], t.key?(:result) || t.key?(:error)] }
    assert_equal [[:a, false], [:a, true], [:b, false], [:b, true]], names
    assert_equal({ x: 2, log: ["a"] }, tasks[1][:result])

    debug = graph.stream({ x: 1 }, thread_config("stream-debug2"), stream_mode: "debug").to_a
    types = debug.map { |d| d[:type] }.uniq
    assert_includes types, "task"
    assert_includes types, "task_result"
    assert_includes types, "checkpoint"
    assert debug.all? { |d| d.key?(:step) && d.key?(:timestamp) && d.key?(:payload) }
  end

  def test_stream_checkpoints
    saver = LangGraph::Checkpoint::InMemorySaver.new
    graph = make_graph(checkpointer: saver)
    chunks = graph.stream({ x: 1 }, thread_config("stream-cp"), stream_mode: "checkpoints").to_a
    sources = chunks.map { |c| c[:metadata][:source] }
    assert_equal %w[input loop loop loop], sources
    assert chunks.all? { |c| c.key?(:values) && c.key?(:config) && c.key?(:next) && c.key?(:tasks) }
  end

  def test_stream_subgraphs
    state = build_state(x: 0, log: { reducer: :+, default: -> { [] } })
    child_builder = LangGraph::StateGraph.new(state)
    child_builder.add_node(:inc) { |s| { x: s[:x] + 1, log: ["child"] } }
    child_builder.add_edge(LangGraph::START, :inc)
    child_builder.add_edge(:inc, LangGraph::END)
    child = child_builder.compile

    parent_builder = LangGraph::StateGraph.new(state)
    parent_builder.add_node(:child, child)
    parent_builder.add_node(:after) { |s| { x: s[:x] * 2, log: ["after"] } }
    parent_builder.add_edge(LangGraph::START, :child)
    parent_builder.add_edge(:child, :after)
    parent_builder.add_edge(:after, LangGraph::END)
    parent = parent_builder.compile

    chunks = parent.stream({ x: 1, log: [] }, stream_mode: "updates", subgraphs: true).to_a
    namespaces = chunks.map { |ns, payload| [ns.size, payload.keys.first] }
    # child events are namespaced under the calling node's task namespace
    assert chunks.any? { |ns, payload| ns.size == 1 && payload.key?(:inc) }
    assert chunks.any? { |ns, payload| ns.empty? && (payload.key?(:child) || payload.key?(:after)) }
    assert namespaces.any?
  end

  def test_stream_interrupt_from_generator_in_thread
    saver = LangGraph::Checkpoint::InMemorySaver.new
    state = build_state(log: { reducer: :+, default: -> { [] } })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:n) do |s, writer:|
      writer.call("before")
      ans = LangGraph.interrupt("q")
      { log: [ans] }
    end
    builder.set_entry_point(:n)
    builder.set_finish_point(:n)
    graph = builder.compile(checkpointer: saver)
    chunks = []
    graph.stream({ log: [] }, thread_config("gen"), stream_mode: ["custom", "updates"]) do |mode, payload|
      chunks << [mode, payload]
    end
    assert_equal ["custom", "before"], chunks[0]
    assert chunks.any? { |mode, payload| mode == "updates" && payload.key?(:__interrupt__) }
  end
end
