# frozen_string_literal: true

require_relative "test_helper"

class GraphTest < Minitest::Test
  START = LangGraph::START
  END_NODE = LangGraph::END

  def test_simple_linear_graph
    state = build_state(x: 0, log: { reducer: :+, default: -> { [] } })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:a) { |s| { x: s[:x] + 1, log: ["a"] } }
    builder.add_node(:b) { |s| { x: s[:x] * 2, log: ["b"] } }
    builder.add_edge(START, :a)
    builder.add_edge(:a, :b)
    builder.add_edge(:b, END_NODE)
    graph = builder.compile

    assert_equal({ x: 8, log: %w[a b] }, graph.invoke({ x: 3 }))
  end

  def test_string_input_keys_are_normalized
    state = build_state(count: 0)
    graph = simple_graph(state) { |s| { count: s[:count] + 1 } }
    assert_equal({ count: 2 }, graph.invoke({ "count" => 1 }))
    assert_equal({ count: 1 }, graph.invoke({}))
  end

  def test_unknown_input_keys_ignored
    graph = simple_graph { |s| { x: s[:x] + 1 } }
    assert_equal({ x: 2 }, graph.invoke({ x: 1, bogus: 99 }))
  end

  def test_root_channel_graph_with_plain_object
    builder = LangGraph::StateGraph.new(Hash)
    builder.add_node(:add_one) { |state| state.merge(count: state[:count] + 1) }
    builder.add_edge(START, :add_one)
    builder.add_edge(:add_one, END_NODE)
    graph = builder.compile
    assert_equal({ count: 2 }, graph.invoke({ count: 1 }))
  end

  def test_root_channel_graph_with_scalar
    builder = LangGraph::StateGraph.new(Hash)
    builder.add_node(:inc) { |x| x + 1 }
    builder.set_entry_point(:inc)
    builder.set_finish_point(:inc)
    graph = builder.compile
    assert_equal 2, graph.invoke(1)
  end

  def test_validation_errors
    state = build_state(x: 0)
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:a) { |s| s }
    assert_raises(ArgumentError) { builder.add_node(:a) { |s| s } }
    assert_raises(ArgumentError) { builder.add_node(START) { |s| s } }
    assert_raises(ArgumentError) { builder.add_node(:"bad:name") { |s| s } }
    assert_raises(ArgumentError) { builder.compile } # no entrypoint

    builder2 = LangGraph::StateGraph.new(state)
    assert_raises(ArgumentError) { builder2.add_edge(:missing, :a) }
    assert_raises(ArgumentError) { builder2.add_edge(START, :missing) }
    assert_raises(ArgumentError) { builder2.add_edge(END_NODE, :a) }
  end

  def test_add_sequence
    state = build_state(log: { reducer: :+, default: -> { [] } }, x: 0)
    builder = LangGraph::StateGraph.new(state)
    builder.add_sequence([
      [:one, ->(s) { { x: s[:x] + 1, log: ["one"] } }],
      [:two, ->(s) { { x: s[:x] * 10, log: ["two"] } }]
    ])
    builder.add_edge(START, :one)
    builder.add_edge(:two, END_NODE)
    graph = builder.compile
    assert_equal({ x: 20, log: %w[one two] }, graph.invoke({ x: 1 }))
  end

  def test_conditional_edges_and_end
    state = build_state(x: 0)
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:start) { |s| { x: s[:x] + 1 } }
    builder.add_node(:even) { |s| { x: s[:x] + 10 } }
    builder.add_node(:odd) { |s| { x: s[:x] + 20 } }
    builder.set_entry_point(:start)
    builder.add_conditional_edges(:start, ->(s) { s[:x].even? ? :even : :odd })
    builder.add_edge(:even, END_NODE)
    builder.add_edge(:odd, END_NODE)
    graph = builder.compile
    assert_equal({ x: 12 }, graph.invoke({ x: 1 }))
    assert_equal({ x: 23 }, graph.invoke({ x: 2 }))
  end

  def test_conditional_edges_path_map
    state = build_state(x: 0)
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:route) { |s| s }
    builder.add_node(:yes) { |s| { x: s[:x] + 1 } }
    builder.add_node(:no) { |s| { x: s[:x] - 1 } }
    builder.set_entry_point(:route)
    builder.add_conditional_edges(:route, ->(s) { s[:x].positive? ? :y : :n }, { y: :yes, n: :no })
    builder.add_edge(:yes, END_NODE)
    builder.add_edge(:no, END_NODE)
    graph = builder.compile
    assert_equal({ x: 2 }, graph.invoke({ x: 1 }))
    assert_equal({ x: -2 }, graph.invoke({ x: -1 }))
  end

  def test_conditional_edge_to_end
    state = build_state(x: 0)
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:maybe) { |s| { x: s[:x] + 1 } }
    builder.set_entry_point(:maybe)
    builder.add_conditional_edges(:maybe, ->(s) { s[:x] >= 3 ? END_NODE : :maybe })
    graph = builder.compile
    assert_equal({ x: 3 }, graph.invoke({ x: 0 }))
  end

  def test_send_fan_out_map_reduce
    state = build_state(
      subjects: { default: -> { [] } },
      jokes: { reducer: :+, default: -> { [] } }
    )
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:generate_joke) { |s| { jokes: ["Joke about #{s[:subject]}"] } }
    builder.add_conditional_edges(START, lambda { |s|
      s[:subjects].map { |subject| LangGraph::Send.new(:generate_joke, { subject: subject }) }
    })
    builder.add_edge(:generate_joke, END_NODE)
    graph = builder.compile
    result = graph.invoke({ subjects: %w[cats dogs] })
    assert_equal %w[cats dogs], result[:subjects]
    assert_equal ["Joke about cats", "Joke about dogs"], result[:jokes]
  end

  def test_parallel_fan_out_and_join
    state = build_state(x: 0, log: { reducer: :+, default: -> { [] } })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:a) { |s| { x: s[:x] + 1, log: ["a"] } }
    builder.add_node(:b1) { |_s| { log: ["b1"] } }
    builder.add_node(:b2) { |_s| { log: ["b2"] } }
    builder.add_node(:c) { |s| { x: s[:x] * 100, log: ["c"] } }
    builder.add_edge(START, :a)
    builder.add_edge(:a, :b1)
    builder.add_edge(:a, :b2)
    builder.add_edge([:b1, :b2], :c)
    builder.add_edge(:c, END_NODE)
    graph = builder.compile
    result = graph.invoke({ x: 1, log: [] })
    assert_equal 200, result[:x]
    assert_equal %w[a b1 b2 c], result[:log]
  end

  def test_parallel_writes_to_last_value_raise
    state = build_state(x: 0)
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:a) { |_s| { x: 1 } }
    builder.add_node(:b) { |_s| { x: 2 } }
    builder.add_edge(START, :a)
    builder.add_edge(START, :b)
    builder.add_edge(:a, END_NODE)
    builder.add_edge(:b, END_NODE)
    graph = builder.compile
    assert_raises(LangGraph::InvalidUpdateError) { graph.invoke({}) }
  end

  def test_command_goto_and_update
    state = build_state(x: 0, note: nil)
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:a) { |s| LangGraph::Command.new(update: { x: s[:x] + 1, note: "hi" }, goto: :b) }
    builder.add_node(:b) { |s| { x: s[:x] + 100 } }
    builder.add_edge(START, :a)
    graph = builder.compile
    assert_equal({ x: 101, note: "hi" }, graph.invoke({ x: 0 }))
  end

  def test_command_goto_send_and_end
    state = build_state(xs: { default: -> { [] } }, out: { reducer: :+, default: -> { [] } })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:worker) { |s| { out: [s[:v] * 2] } }
    builder.add_node(:dispatch) do |s|
      LangGraph::Command.new(goto: s[:xs].map { |v| LangGraph::Send.new(:worker, { v: v }) })
    end
    builder.add_edge(START, :dispatch)
    builder.add_edge(:worker, END_NODE)
    graph = builder.compile
    assert_equal [2, 4, 6], graph.invoke({ xs: [1, 2, 3] })[:out]
  end

  def test_invalid_node_return_raises
    graph = simple_graph { |_s| 42 }
    assert_raises(LangGraph::InvalidUpdateError) { graph.invoke({ x: 0 }) }
  end

  def test_managed_values
    state = LangGraph::State.build do
      field :x, default: 0
      field :is_last_step, managed: :is_last_step
      field :remaining_steps, managed: :remaining_steps
    end
    seen = []
    graph = simple_graph(state) do |s|
      seen << [s[:is_last_step], s[:remaining_steps]]
      { x: s[:x] + 1 }
    end
    assert_equal({ x: 1 }, graph.invoke({ x: 0 }, { recursion_limit: 5 }))
    # step 1 (START is step 0) with recursion_limit 5
    is_last, remaining = seen.first
    assert_includes [true, false], is_last
    assert_kind_of Integer, remaining
  end

  def test_runtime_context_and_config_injection
    state = build_state(greeting: nil, thread: nil)
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:greet) do |s, runtime:, config:|
      { greeting: "Hello #{runtime.context[:name]}", thread: config[:configurable][:thread_id] }
    end
    builder.set_entry_point(:greet)
    builder.set_finish_point(:greet)
    graph = builder.compile
    result = graph.invoke({}, { configurable: { thread_id: "abc" } }, context: { name: "Ju" })
    assert_equal({ greeting: "Hello Ju", thread: "abc" }, result)
  end

  def test_second_positional_argument_is_runtime
    graph = simple_graph do |_s, runtime|
      { x: runtime.context[:magic] }
    end
    assert_equal({ x: 42 }, graph.invoke({}, context: { magic: 42 }))
  end

  def test_get_config_and_get_stream_writer_inside_node
    graph = simple_graph do |_s|
      conf = LangGraph.get_config
      writer = LangGraph.get_stream_writer
      writer.call({ progress: 1 })
      { x: conf[:configurable][:thread_id].to_i }
    end
    chunks = []
    result = nil
    graph.stream({}, { configurable: { thread_id: "7" } }, stream_mode: ["custom", "values"]) do |mode, payload|
      chunks << [mode, payload]
      result = payload if mode == "values"
    end
    assert_equal({ x: 7 }, result)
    assert_includes chunks, ["custom", { progress: 1 }]
  end

  def test_subgraph_as_node
    state = build_state(x: 0)
    child_builder = LangGraph::StateGraph.new(state)
    child_builder.add_node(:inc) { |s| { x: s[:x] + 1 } }
    child_builder.add_edge(START, :inc)
    child_builder.add_edge(:inc, END_NODE)
    child = child_builder.compile

    parent_builder = LangGraph::StateGraph.new(state)
    parent_builder.add_node(:child, child)
    parent_builder.add_node(:after) { |s| { x: s[:x] * 10 } }
    parent_builder.add_edge(START, :child)
    parent_builder.add_edge(:child, :after)
    parent_builder.add_edge(:after, END_NODE)
    assert_equal({ x: 30 }, parent_builder.compile.invoke({ x: 2 }))
  end

  def test_recursion_limit
    state = build_state(x: 0)
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:inc) { |s| { x: s[:x] + 1 } }
    builder.add_edge(START, :inc)
    builder.add_conditional_edges(:inc, ->(_s) { :inc })
    graph = builder.compile
    error = assert_raises(LangGraph::GraphRecursionError) { graph.invoke({ x: 0 }, { recursion_limit: 5 }) }
    assert_match(/Recursion limit of 5/, error.message)
  end

  def test_retry_policy
    state = build_state(x: 0)
    attempts = 0
    policy = LangGraph::RetryPolicy.new(max_attempts: 3, initial_interval: 0.001, jitter: false,
                                        retry_on: ->(_e) { true })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:flaky, retry_policy: policy) do |_s|
      attempts += 1
      raise "boom" if attempts < 3

      { x: attempts }
    end
    builder.set_entry_point(:flaky)
    builder.set_finish_point(:flaky)
    graph = builder.compile
    assert_equal({ x: 3 }, graph.invoke({}))
    assert_equal 3, attempts
  end

  def test_retry_policy_exhausted
    state = build_state(x: 0)
    attempts = 0
    policy = LangGraph::RetryPolicy.new(max_attempts: 2, initial_interval: 0.001, jitter: false,
                                        retry_on: ->(_e) { true })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:always_fails, retry_policy: policy) do |_s|
      attempts += 1
      raise "nope"
    end
    builder.set_entry_point(:always_fails)
    builder.set_finish_point(:always_fails)
    graph = builder.compile
    assert_raises(RuntimeError) { graph.invoke({}) }
    assert_equal 2, attempts
  end

  def test_error_handler_with_command
    state = build_state(foo: "")
    builder = LangGraph::StateGraph.new(state)
    captured = {}
    handler = lambda do |_state, error:|
      captured[:node] = error.node
      captured[:error] = error.error
      LangGraph::Command.new(update: { foo: "handled" }, goto: :after_handler)
    end
    builder.add_node(:failing, error_handler: handler) { |_s| raise ArgumentError, "kaput" }
    builder.add_node(:after_handler) { |s| { foo: "#{s[:foo]}_after" } }
    builder.add_edge(START, :failing)
    builder.add_edge(:after_handler, END_NODE)
    graph = builder.compile
    assert_equal({ foo: "handled_after" }, graph.invoke({ foo: "" }))
    assert_equal :failing, captured[:node]
    assert_kind_of ArgumentError, captured[:error]
  end

  def test_error_handler_failure_fails_run
    state = build_state(foo: "")
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:failing, error_handler: ->(_s) { raise "handler failed" }) { |_s| raise "boom" }
    builder.add_edge(START, :failing)
    graph = builder.compile
    error = assert_raises(RuntimeError) { graph.invoke({ foo: "" }) }
    assert_match(/handler failed/, error.message)
  end

  def test_node_cache_policy
    state = build_state(x: 0)
    calls = 0
    policy = LangGraph::CachePolicy.new
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:expensive, cache_policy: policy) do |s|
      calls += 1
      { x: s[:x] * 2 }
    end
    builder.set_entry_point(:expensive)
    builder.set_finish_point(:expensive)
    graph = builder.compile(cache: LangGraph::Cache::InMemoryCache.new)
    assert_equal({ x: 4 }, graph.invoke({ x: 2 }))
    assert_equal({ x: 4 }, graph.invoke({ x: 2 }))
    assert_equal 1, calls
    assert_equal({ x: 6 }, graph.invoke({ x: 3 }))
    assert_equal 2, calls
  end

  def test_defer_node_waits_for_other_branches
    state = build_state(log: { reducer: :+, default: -> { [] } })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:a) { |_s| { log: ["a"] } }
    builder.add_node(:slow) { |_s| { log: ["slow"] } }
    builder.add_node(:finish, defer: true) { |s| { log: ["finish:#{s[:log].sort.join(',')}"] } }
    builder.add_edge(START, :a)
    builder.add_edge(START, :slow)
    builder.add_edge([:a, :slow], :finish)
    builder.add_edge(:finish, END_NODE)
    graph = builder.compile
    result = graph.invoke({ log: [] })
    assert_includes result[:log], "finish:a,slow"
    assert_equal "finish:a,slow", result[:log].last
  end

  def test_and_edge_join
    state = build_state(log: { reducer: :+, default: -> { [] } })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:a) { |_s| { log: ["a"] } }
    builder.add_node(:b) { |_s| { log: ["b"] } }
    builder.add_node(:c) { |_s| { log: ["c"] } }
    builder.add_edge(START, :a)
    builder.add_edge(START, :b)
    builder.add_edge(:a, :c)
    builder.add_edge(:b, :c)
    builder.add_edge(:c, END_NODE)
    graph = builder.compile
    assert_equal %w[a b c], graph.invoke({ log: [] })[:log]
  end

  def test_graph_draw_mermaid
    graph = simple_graph { |s| s }
    mermaid = graph.get_graph.draw_mermaid
    assert_includes mermaid, "graph TD"
    assert_includes mermaid, "node"
    assert_includes graph.get_graph.to_json, "nodes"
  end

  def test_callable_object_and_method_nodes
    incrementer_class = Class.new do
      def call(state, runtime: nil)
        { x: state[:x] + 1 }
      end
    end
    helper = Module.new do
      def self.mul(state, config: nil)
        { x: state[:x] * 10 }
      end
    end
    state = build_state(x: 0)
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:inc, incrementer_class.new)
    builder.add_node(:mul, helper.method(:mul))
    builder.add_edge(START, :inc)
    builder.add_edge(:inc, :mul)
    builder.add_edge(:mul, END_NODE)
    graph = builder.compile
    assert_equal({ x: 30 }, graph.invoke({ x: 2 }))
  end

  def test_conditional_edge_returning_multiple_destinations
    state = build_state(x: 0, log: { reducer: :+, default: -> { [] } })
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:start) { |s| { x: s[:x] + 1 } }
    builder.add_node(:p) { |_s| { log: ["p"] } }
    builder.add_node(:q) { |_s| { log: ["q"] } }
    builder.add_edge(START, :start)
    builder.add_conditional_edges(:start, ->(_s) { %i[p q] })
    builder.add_edge(:p, END_NODE)
    builder.add_edge(:q, END_NODE)
    graph = builder.compile
    assert_equal({ x: 1, log: %w[p q] }, graph.invoke({}))
  end

  def test_node_returning_nil_emits_nil_update
    state = build_state(x: 0)
    builder = LangGraph::StateGraph.new(state)
    builder.add_node(:set) { |s| { x: s[:x] + 1 } }
    builder.add_node(:noop) { |_s| nil }
    builder.add_edge(START, :set)
    builder.add_edge(:set, :noop)
    builder.add_edge(:noop, END_NODE)
    graph = builder.compile
    assert_equal({ x: 1 }, graph.invoke({ x: 0 }))
    assert_equal [{ set: { x: 1 } }, { noop: nil }], graph.stream({ x: 0 }, stream_mode: "updates").to_a
  end
end
