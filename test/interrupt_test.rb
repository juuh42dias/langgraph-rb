# frozen_string_literal: true

require_relative "test_helper"

class InterruptTest < Minitest::Test
  def test_dynamic_interrupt_and_resume
    saver = LangGraph::Checkpoint::InMemorySaver.new
    state = build_state(x: 0, answer: nil, log: { reducer: :+, default: -> { [] } })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:ask) do |_s|
      answer = LangGraph.interrupt({ question: "what is your age?" })
      { answer: answer, log: ["asked"] }
    end
    builder.add_node(:after) { |s| { x: s[:x] + s[:answer].to_i, log: ["after"] } }
    builder.add_edge(LangGraph::START, :ask)
    builder.add_edge(:ask, :after)
    builder.add_edge(:after, LangGraph::END)
    graph = builder.compile(checkpointer: saver)
    cfg = thread_config("int-1")

    result = graph.invoke({ x: 1 }, cfg)
    interrupts = result[:__interrupt__]
    assert_equal 1, interrupts.size
    assert_equal({ question: "what is your age?" }, interrupts.first.value)
    assert_equal 32, interrupts.first.id.length

    snapshot = graph.get_state(cfg)
    assert_equal [:ask], snapshot.next
    assert_equal 1, snapshot.interrupts.size
    assert_equal interrupts.first.id, snapshot.interrupts.first.id
    assert_equal({ x: 1, answer: nil, log: [] }, snapshot.values)

    # resuming with a command
    resumed = graph.invoke(LangGraph::Command.new(resume: 30), cfg)
    assert_equal({ x: 31, answer: 30, log: %w[asked after] }, resumed)
    assert_equal [], graph.get_state(cfg).next
    assert_equal [], graph.get_state(cfg).interrupts
  end

  def test_interrupt_raises_graph_interrupt
    saver = LangGraph::Checkpoint::InMemorySaver.new
    state = build_state(x: 0)
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:n) { LangGraph.interrupt("hello") }
    builder.add_edge(LangGraph::START, :n)
    builder.add_edge(:n, LangGraph::END)
    graph = builder.compile(checkpointer: saver)
    chunks = graph.stream({ x: 0 }, thread_config("i"), stream_mode: "updates").to_a
    ints = chunks.find { |c| c.key?(:__interrupt__) }
    refute_nil ints
    assert_equal "hello", ints[:__interrupt__].first.value
  end

  def test_resume_without_checkpointer_raises
    state = build_state(x: 0)
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:n) { |s| s }
    builder.add_edge(LangGraph::START, :n)
    builder.add_edge(:n, LangGraph::END)
    graph = builder.compile
    assert_raises(RuntimeError) { graph.invoke(LangGraph::Command.new(resume: 1)) }
  end

  def test_multiple_interrupts_in_one_node
    saver = LangGraph::Checkpoint::InMemorySaver.new
    state = build_state(my_key: { reducer: :+, default: -> { "" } })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:node) do |_s|
      answer = LangGraph.interrupt({ value: 1 })
      answer2 = LangGraph.interrupt({ value: 2 })
      { my_key: "#{answer} #{answer2}" }
    end
    builder.add_edge(LangGraph::START, :node)
    builder.add_edge(:node, LangGraph::END)
    graph = builder.compile(checkpointer: saver)
    cfg = thread_config("multi")

    result = graph.stream({ my_key: "DE" }, cfg).to_a
    assert_equal 1, result.size
    first_id = result[0][:__interrupt__][0].id
    assert_equal({ value: 1 }, result[0][:__interrupt__][0].value)

    result2 = graph.stream(LangGraph::Command.new(resume: "answer 1", update: { my_key: " foofoo " }), cfg).to_a
    assert_equal 1, result2.size
    second_id = result2[0][:__interrupt__][0].id
    assert_equal({ value: 2 }, result2[0][:__interrupt__][0].value)
    refute_equal first_id, second_id

    values = graph.stream(LangGraph::Command.new(resume: "answer 2"), cfg, stream_mode: "values").to_a
    assert_equal "DE foofoo answer 1 answer 2", values.last[:my_key]
  end

  def test_multiple_interrupts_with_resume_map
    saver = LangGraph::Checkpoint::InMemorySaver.new
    state = build_state(my_key: { reducer: :+, default: -> { "" } })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:node) do |_s|
      a = LangGraph.interrupt("q1")
      b = LangGraph.interrupt("q2")
      { my_key: "#{a}-#{b}" }
    end
    builder.add_edge(LangGraph::START, :node)
    builder.add_edge(:node, LangGraph::END)
    graph = builder.compile(checkpointer: saver)
    cfg = thread_config("map")

    first = graph.invoke({ my_key: "" }, cfg)[:__interrupt__].first
    second = graph.invoke(LangGraph::Command.new(resume: { first.id => "A" }), cfg)[:__interrupt__].first
    assert_equal "q2", second.value
    result = graph.invoke(LangGraph::Command.new(resume: { second.id => "B" }), cfg)
    assert_equal "A-B", result[:my_key]
  end

  def test_static_interrupt_before_and_after
    saver = LangGraph::Checkpoint::InMemorySaver.new
    state = build_state(x: 0)
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:a) { |s| { x: s[:x] + 1 } }
    builder.add_node(:b) { |s| { x: s[:x] * 10 } }
    builder.add_edge(LangGraph::START, :a)
    builder.add_edge(:a, :b)
    builder.add_edge(:b, LangGraph::END)
    graph = builder.compile(checkpointer: saver, interrupt_before: [:b])
    cfg = thread_config("static")
    assert_equal({ x: 2 }, graph.invoke({ x: 1 }, cfg))
    assert_equal [:b], graph.get_state(cfg).next
    assert_equal({ x: 20 }, graph.invoke(nil, cfg))
    assert_equal({ x: 20 }, graph.get_state(cfg).values)

    # interrupt_after
    graph2 = builder.compile(checkpointer: saver, interrupt_after: [:a])
    cfg2 = thread_config("static-after")
    assert_equal({ x: 2 }, graph2.invoke({ x: 1 }, cfg2))
    st = graph2.get_state(cfg2)
    assert_equal({ x: 2 }, st.values)
    assert_equal [:b], st.next
    assert_equal({ x: 20 }, graph2.invoke(nil, cfg2))
  end

  def test_interrupt_all_nodes
    saver = LangGraph::Checkpoint::InMemorySaver.new
    state = build_state(x: 0)
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:a) { |s| { x: s[:x] + 1 } }
    builder.add_node(:b) { |s| { x: s[:x] * 10 } }
    builder.add_edge(LangGraph::START, :a)
    builder.add_edge(:a, :b)
    builder.add_edge(:b, LangGraph::END)
    graph = builder.compile(checkpointer: saver, interrupt_before: "*")
    cfg = thread_config("all")
    assert_equal({ x: 1 }, graph.invoke({ x: 1 }, cfg))
    assert_equal [:a], graph.get_state(cfg).next
    assert_equal({ x: 2 }, graph.invoke(nil, cfg))
    assert_equal [:b], graph.get_state(cfg).next
    assert_equal({ x: 20 }, graph.invoke(nil, cfg))
  end

  def test_interrupt_inside_subgraph
    saver = LangGraph::Checkpoint::InMemorySaver.new
    state = build_state(baz: "")
    child_builder = LangGraph::StateGraph.new(state)
    child_builder.add_node(:bar) do |_s|
      value = LangGraph.interrupt("Please provide baz value:")
      { baz: value }
    end
    child_builder.add_edge(LangGraph::START, :bar)
    child_builder.add_edge(:bar, LangGraph::END)
    child = child_builder.compile

    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:foo) { |_s| { baz: "foo" } }
    builder.add_node(:bar, child)
    builder.add_edge(LangGraph::START, :foo)
    builder.add_edge(:foo, :bar)
    graph = builder.compile(checkpointer: saver)
    cfg = thread_config("sub-int")

    res = graph.invoke({ baz: "" }, cfg)
    assert_equal "Please provide baz value:", res[:__interrupt__].first.value
    res2 = graph.invoke(LangGraph::Command.new(resume: "bar"), cfg)
    assert_equal "bar", res2[:baz]
  end

  def test_parallel_interrupts_with_resume_map
    saver = LangGraph::Checkpoint::InMemorySaver.new
    child_state = build_state(prompt: nil, human_input: nil, human_inputs: { reducer: :+, default: -> { [] } })
    child_builder = LangGraph::StateGraph.new(child_state)
    child_builder.add_node(:get_human_input) do |s|
      human_input = LangGraph.interrupt(s[:prompt])
      { human_input: human_input, human_inputs: [human_input] }
    end
    child_builder.add_edge(LangGraph::START, :get_human_input)
    child_builder.add_edge(:get_human_input, LangGraph::END)
    child = child_builder.compile

    parent_state = build_state(prompts: { default: -> { [] } }, human_inputs: { reducer: :+, default: -> { [] } })
    parent_builder = LangGraph::StateGraph.new(parent_state)
    parent_builder.add_node(:child_graph, child)
    parent_builder.add_node(:cleanup) { |_s| {} }
    parent_builder.add_conditional_edges(LangGraph::START, lambda { |s|
      s[:prompts].map { |prompt| LangGraph::Send.new(:child_graph, { prompt: prompt }) }
    }, [:child_graph])
    parent_builder.add_edge(:child_graph, :cleanup)
    parent_builder.add_edge(:cleanup, LangGraph::END)
    parent = parent_builder.compile(checkpointer: saver)
    cfg = thread_config("par-int")

    res = parent.invoke({ prompts: %w[a b] }, cfg)
    interrupts = res[:__interrupt__]
    assert_equal 2, interrupts.size
    assert_equal %w[a b], interrupts.map(&:value).sort
    resume_map = interrupts.each_with_object({}) { |i, h| h[i.id] = "answer-#{i.value}" }
    res2 = parent.invoke(LangGraph::Command.new(resume: resume_map), cfg)
    assert_equal %w[answer-a answer-b], res2[:human_inputs].sort
  end

  def test_interrupt_twice_same_node_resumed_stepwise
    saver = LangGraph::Checkpoint::InMemorySaver.new
    state = build_state(log: { reducer: :+, default: -> { [] } })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:loop) do |s|
      ans = LangGraph.interrupt("next?")
      { log: [ans] }
    end
    builder.add_edge(LangGraph::START, :loop)
    builder.add_conditional_edges(:loop, ->(s) { s[:log].size < 3 ? :loop : LangGraph::END })
    graph = builder.compile(checkpointer: saver)
    cfg = thread_config("twice")
    r = graph.invoke({ log: [] }, cfg)
    assert_equal "next?", r[:__interrupt__].first.value
    r = graph.invoke(LangGraph::Command.new(resume: 1), cfg)
    assert_equal "next?", r[:__interrupt__].first.value
    r = graph.invoke(LangGraph::Command.new(resume: 2), cfg)
    assert_equal "next?", r[:__interrupt__].first.value
    r = graph.invoke(LangGraph::Command.new(resume: 3), cfg)
    assert_equal [1, 2, 3], r[:log]
  end

  def test_multiple_nodes_before_interrupt_resume
    saver = LangGraph::Checkpoint::InMemorySaver.new
    state = build_state(a: 0, b: 0)
    $calls = []
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:first) { |s| $calls << :first; { a: s[:a] + 1 } }
    builder.add_node(:second) { |s| $calls << :second; { b: s[:b] + 1 } }
    builder.add_node(:human) do |s|
      $calls << :human
      ans = LangGraph.interrupt("ok?")
      { a: s[:a] + ans }
    end
    builder.add_edge(LangGraph::START, :first)
    builder.add_edge(:first, :second)
    builder.add_edge(:second, :human)
    builder.add_edge(:human, LangGraph::END)
    graph = builder.compile(checkpointer: saver)
    cfg = thread_config("nodes-before")

    graph.invoke({}, cfg)
    assert_equal %i[first second human], $calls
    $calls = []
    res = graph.invoke(LangGraph::Command.new(resume: 10), cfg)
    assert_equal %i[human], $calls
    assert_equal 11, res[:a]
    assert_equal 1, res[:b]
  end

  def test_interrupt_in_parallel_graph_branches
    saver = LangGraph::Checkpoint::InMemorySaver.new
    state = build_state(a: { reducer: :+, default: -> { [] } }, b: { reducer: :+, default: -> { [] } })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:n1) do |_s|
      v = LangGraph.interrupt("q1")
      { a: [v] }
    end
    builder.add_node(:n2) do |_s|
      v = LangGraph.interrupt("q2")
      { b: [v] }
    end
    builder.add_edge(LangGraph::START, :n1)
    builder.add_edge(LangGraph::START, :n2)
    builder.add_edge(:n1, LangGraph::END)
    builder.add_edge(:n2, LangGraph::END)
    graph = builder.compile(checkpointer: saver)
    cfg = thread_config("par")

    res = graph.invoke({}, cfg)
    ints = res[:__interrupt__]
    assert_equal 2, ints.size
    resume_map = ints.each_with_object({}) { |i, h| h[i.id] = "ans-#{i.value}" }
    res2 = graph.invoke(LangGraph::Command.new(resume: resume_map), cfg)
    assert_equal ["ans-q1"], res2[:a]
    assert_equal ["ans-q2"], res2[:b]
  end

  def test_command_goto_with_static_breakpoints
    state = build_state(foo: { reducer: :+, default: -> { "" } })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:node1) { |_s| { foo: "|node-1" } }
    builder.add_node(:node2) { |_s| { foo: "|node-2" } }
    builder.add_edge(LangGraph::START, :node1)
    builder.add_edge(:node1, :node2)
    graph = builder.compile(checkpointer: LangGraph::Checkpoint::InMemorySaver.new, interrupt_before: [:node1])
    config = thread_config("cmd-static")
    assert_equal({ foo: "abc" }, graph.invoke({ foo: "abc" }, config))
    # node1 still runs from its pending branch; Command(goto) adds node2 as well,
    # and node1's static edge schedules node2 once more.
    assert_equal({ foo: "abc|node-1|node-2|node-2" }, graph.invoke(LangGraph::Command.new(goto: [:node2]), config))
  end

  def test_stream_interrupt_values_mode
    saver = LangGraph::Checkpoint::InMemorySaver.new
    state = build_state(x: 0)
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:n) do |s|
      LangGraph.interrupt("waiting")
      { x: 99 }
    end
    builder.add_edge(LangGraph::START, :n)
    builder.add_edge(:n, LangGraph::END)
    graph = builder.compile(checkpointer: saver)
    chunks = graph.stream({ x: 1 }, thread_config("vals"), stream_mode: "values").to_a
    last = chunks.last
    assert_equal "waiting", last[:__interrupt__].first.value
    chunks2 = graph.stream(LangGraph::Command.new(resume: :go), thread_config("vals"), stream_mode: "values").to_a
    assert_equal({ x: 99 }, chunks2.last)
  end
end
