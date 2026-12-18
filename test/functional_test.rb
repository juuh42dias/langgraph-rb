# frozen_string_literal: true

require_relative "test_helper"

class FunctionalTest < Minitest::Test
  def test_entrypoint_with_tasks
    double = LangGraph.task(:double) { |x| x * 2 }
    add_one = LangGraph.task(:add_one) { |x| x + 1 }
    workflow = LangGraph.entrypoint do |input|
      a = double.call(input)
      b = add_one.call(a.result)
      b.result
    end
    assert_equal 7, workflow.invoke(3)
    assert_equal 16, LangGraph.entrypoint { |x| double.call(x).result * 2 }.invoke(4)
  end

  def test_entrypoint_previous_and_final
    saver = LangGraph::Checkpoint::InMemorySaver.new
    workflow = LangGraph.entrypoint(checkpointer: saver) do |input, previous: nil|
      a = LangGraph.task(:sum) { |x, y| x + y }.call(input, previous || 0)
      a.result
    end
    cfg = thread_config("fn-prev")
    assert_equal 3, workflow.invoke(3, cfg)
    assert_equal 5, workflow.invoke(2, cfg) # 2 + previous 3

    saver2 = LangGraph::Checkpoint::InMemorySaver.new
    final_wf = LangGraph.entrypoint(checkpointer: saver2) do |num, previous: nil|
      prev = previous || 0
      LangGraph::Functional.final(value: prev, save: num * 2)
    end
    cfg2 = thread_config("fn-final")
    assert_equal 0, final_wf.invoke(3, cfg2)
    assert_equal 6, final_wf.invoke(1, cfg2)
  end

  def test_entrypoint_streaming
    double = LangGraph.task(:double) { |x| x * 2 }
    workflow = LangGraph.entrypoint do |input|
      double.call(input).result
    end
    assert_equal [8], workflow.stream(4, stream_mode: "values").to_a
    updates = workflow.stream(4, stream_mode: "updates").to_a
    assert_equal [{ double: 8 }, { entrypoint: 8 }], updates
  end

  def test_task_cache_policy
    calls = 0
    double = LangGraph.task(:double, cache_policy: LangGraph::CachePolicy.new) do |x|
      calls += 1
      x * 2
    end
    workflow = LangGraph.entrypoint(cache: LangGraph::Cache::InMemoryCache.new) do |x|
      f1 = double.call(x)
      f2 = double.call(f1.result)
      f2.result
    end
    assert_equal 8, workflow.invoke(2)
    assert_equal 2, calls
    assert_equal 8, workflow.invoke(2)
    assert_equal 2, calls
    assert_equal 12, workflow.invoke(3)
    assert_equal 4, calls
  end

  def test_task_retry_policy
    attempts = 0
    flaky = LangGraph.task(:flaky,
                           retry_policy: LangGraph::RetryPolicy.new(max_attempts: 3, initial_interval: 0.001,
                                                                    jitter: false, retry_on: ->(_e) { true })) do |x|
      attempts += 1
      raise "fail" if attempts < 3

      x + 1
    end
    workflow = LangGraph.entrypoint { |x| flaky.call(x).result }
    assert_equal 11, workflow.invoke(10)
    assert_equal 3, attempts
  end

  def test_task_error_propagates
    workflow = LangGraph.entrypoint do |x|
      LangGraph.task(:bad) { |_| raise ArgumentError, "nope" }.call(x).result
    end
    error = assert_raises(ArgumentError) { workflow.invoke(1) }
    assert_equal "nope", error.message
  end

  def test_interrupt_inside_task
    saver = LangGraph::Checkpoint::InMemorySaver.new
    ask = LangGraph.task(:ask) { |q| LangGraph.interrupt(q) }
    workflow = LangGraph.entrypoint(checkpointer: saver) do |q|
      ans = ask.call(q).result
      "answer=#{ans}"
    end
    cfg = thread_config("fn-int")
    first = workflow.invoke("name?", cfg)
    assert_equal "name?", first[:__interrupt__].first.value
    snapshot = workflow.get_state(cfg)
    assert_equal [:entrypoint], snapshot.next
    assert_equal 1, snapshot.interrupts.size
    assert_equal "answer=Ju", workflow.invoke(LangGraph::Command.new(resume: "Ju"), cfg)
  end

  def test_multiple_interrupts_in_entrypoint
    saver = LangGraph::Checkpoint::InMemorySaver.new
    workflow = LangGraph.entrypoint(checkpointer: saver) do |_input|
      a = LangGraph.interrupt("q1")
      b = LangGraph.interrupt("q2")
      "#{a}-#{b}"
    end
    cfg = thread_config("fn-multi")
    first = workflow.invoke(1, cfg)[:__interrupt__].first
    assert_equal "q1", first.value
    second = workflow.invoke(LangGraph::Command.new(resume: "A"), cfg)[:__interrupt__].first
    assert_equal "q2", second.value
    assert_equal "A-B", workflow.invoke(LangGraph::Command.new(resume: "B"), cfg)
  end

  def test_entrypoint_get_stream_writer_and_context
    workflow = LangGraph.entrypoint do |x, runtime: nil|
      writer = LangGraph.get_stream_writer
      writer.call({ echo: x })
      "#{runtime.context[:prefix]}#{x}"
    end
    chunks = workflow.stream(5, stream_mode: ["custom", "values"], context: { prefix: "v" }).to_a
    assert_includes chunks, ["custom", { echo: 5 }]
    assert_equal "v5", chunks.last[1]
  end

  def test_entrypoint_store_access
    store = LangGraph::Store::InMemoryStore.new
    store.put(["memories"], "u1", { "name" => "Alice" })
    workflow = LangGraph.entrypoint(store: store) do |_input|
      item = LangGraph.get_store.get(["memories"], "u1")
      "Hello #{item.value['name']}"
    end
    assert_equal "Hello Alice", workflow.invoke(1)
  end

  def test_task_called_outside_graph_raises
    t = LangGraph.task(:t) { |x| x }
    assert_raises(RuntimeError) { t.call(1) }
  end

  def test_nested_tasks
    leaf = LangGraph.task(:leaf) { |x| x * 3 }
    mid = LangGraph.task(:mid) do |x|
      f = leaf.call(x)
      f.result + 1
    end
    workflow = LangGraph.entrypoint { |x| mid.call(x).result }
    assert_equal 13, workflow.invoke(4)
  end
end
