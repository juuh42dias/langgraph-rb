# frozen_string_literal: true

require_relative "test_helper"
require "langgraph/prebuilt"
require "json"
require "open3"
require "rbconfig"

class PrebuiltTest < Minitest::Test
  M = LangGraph::Prebuilt::Messages
  PB = LangGraph::Prebuilt
  START = LangGraph::START
  END_NODE = LangGraph::END

  FakeInvokeModel = Class.new do
    attr_reader :bound_tools, :seen

    def initialize(reply)
      @reply = reply
      @seen = []
    end

    def bind_tools(tools)
      @bound_tools = tools
      self
    end

    def invoke(messages, config: nil)
      @seen << [messages, config]
      @reply
    end
  end

  FakeMessage = Struct.new(:role, :content, :tool_calls, keyword_init: true)

  def test_message_helpers_and_normalization
    human = M.human("hello")
    assert_equal({ role: :user, content: "hello" }, human)
    assert_equal({ role: :system, content: "be nice" }, M.system("be nice"))
    assert_equal({ role: :assistant, content: "hi", tool_calls: [] }, M.ai("hi"))
    assert_equal "", M.ai(nil)[:content]

    ai = M.ai(
      "",
      tool_calls: [
        { "id" => "call_1", "name" => "add", "arguments" => '{"a": 1, "b": 2}' },
        { function: { name: "echo", arguments: { text: "x" } }, id: "call_2" }
      ]
    )
    assert_equal "call_1", ai[:tool_calls][0][:id]
    assert_equal "add", ai[:tool_calls][0][:name]
    assert_equal({ a: 1, b: 2 }, ai[:tool_calls][0][:args])
    assert_equal "echo", ai[:tool_calls][1][:name]
    assert_equal({ text: "x" }, ai[:tool_calls][1][:args])

    tool = M.tool("ok", tool_call_id: "call_1", name: "add")
    assert_equal({ role: :tool, content: "ok", tool_call_id: "call_1", name: "add" }, tool)
    assert_equal({ role: :tool, content: "ok", tool_call_id: "call_1" },
                 M.tool("ok", tool_call_id: "call_1"))

    assert_equal :user, M.role({ "role" => "human", "content" => "x" })
    assert_equal :assistant, M.role(role: :ai, content: "x")
    assert_equal :tool, M.role(type: "tool", content: "x")
    assert_equal "x", M.content({ content: "x" })
    assert_equal "x", M.content(FakeMessage.new(role: :user, content: "x", tool_calls: []))
    assert_equal [], M.tool_calls(FakeMessage.new(role: :user, content: "x", tool_calls: nil))

    object_message = FakeMessage.new(
      role: :assistant, content: "obj",
      tool_calls: [{ id: "c1", name: "t", args: { "k" => "v" } }]
    )
    assert_equal :assistant, M.role(object_message)
    assert_equal "obj", M.content(object_message)
    assert_equal [{ id: "c1", name: "t", args: { k: "v" } }], M.tool_calls(object_message)

    normalized = M.normalize({ "type" => "human", "content" => "hi" })
    assert_equal({ role: :user, content: "hi" }, normalized)
    assert_equal M.human("last"), M.last_message([M.human("first"), M.human("last")])
    assert_nil M.last_message([])
  end

  def test_add_messages_appends_single_and_replaces_by_id
    first = M.human("first")
    second = M.ai("second")

    assert_equal [M.human("a"), M.human("b")],
                 PB.add_messages([M.human("a")], [M.human("b")])
    assert_equal [M.human("a"), M.human("b")],
                 PB.add_messages([M.human("a")], M.human("b"))
    assert_equal [M.human("a")], PB.add_messages(nil, M.human("a"))
    assert_equal [], PB.add_messages([], nil)

    existing = [{ role: :user, content: "hi", id: "m1" }, { role: :assistant, content: "yo", id: "m2" }]
    replacement = { role: :user, content: "updated", id: "m1" }
    added = { role: :user, content: "new", id: "m3" }
    merged = PB.add_messages(existing, [replacement, added])
    assert_equal ["updated", "yo", "new"], merged.map { |m| m[:content] }
    assert_equal %w[m1 m2 m3], merged.map { |m| m[:id] }
    assert_equal "hi", existing[0][:content], "existing array must not be mutated"

    # Messages without ids are appended; a single replacement by id in place.
    tagged_first = first.merge(id: "f1")
    tagged_second = second.merge(id: "s1")
    merged2 = PB.add_messages([tagged_first, tagged_second], [tagged_second.merge(content: "second!")])
    assert_equal 2, merged2.length
    assert_equal "second!", merged2.last[:content]
    assert_equal ["first", "second!"], merged2.map { |m| m[:content] }
  end

  def test_messages_state_reducer_with_state_graph
    builder = LangGraph::StateGraph.new(PB::MessagesState)
    builder.add_node(:assistant) { |_state| { messages: M.ai("hello") } }
    builder.add_edge(START, :assistant)
    builder.add_edge(:assistant, END_NODE)
    graph = builder.compile

    result = graph.invoke({ messages: [{ "role" => "human", "content" => "hi" }] })
    assert_equal 2, result[:messages].length
    assert_equal :user, result[:messages][0][:role]
    assert_equal "hi", result[:messages][0][:content]
    assert_equal M.ai("hello"), result[:messages][1]
  end

  def test_tool_node_executes_keyword_tool_and_bare_method
    add_tool = { name: "add", description: "add", func: ->(a:, b:) { a + b } }
    node = PB::ToolNode.new([add_tool])
    assert_equal ["add"], node.tools_by_name.keys
    assert_equal :tools, node.name

    result = node.invoke([
      M.ai("", tool_calls: [{ id: "call_1", name: "add", args: { "a" => 2, "b" => 3 } }])
    ])
    assert_equal [{ role: :tool, content: "5", tool_call_id: "call_1", name: "add" }],
                 result[:messages]

    method_node = PB::ToolNode.new([method(:echo_tool)])
    assert_equal ["echo_tool"], method_node.tools_by_name.keys
    echoed = method_node.invoke({ "messages" => [M.ai("", tool_calls: [{ id: "c2", name: "echo_tool", args: { text: "yo" } }])] })
    assert_equal "echo:yo", echoed[:messages].first[:content]
    assert_equal "c2", echoed[:messages].first[:tool_call_id]
  end

  def test_tool_node_multiple_calls_and_single_hash_tool
    tools = [
      { name: "weather", func: ->(args) { "#{args[:city]} is sunny" } },
      { name: "multiply", func: ->(a, b) { a * b } },
      { name: "now", func: -> { "12:00" } }
    ]
    node = PB::ToolNode.new(tools, messages_key: :chat)
    state = {
      chat: [
        M.human("hi"),
        M.ai("", tool_calls: [
               { id: "1", name: "weather", args: { city: "Paris" } },
               { id: "2", name: "multiply", args: { a: 3, b: 4 } },
               { id: "3", name: "now", args: {} }
             ])
      ]
    }
    result = node.invoke(state)
    assert_equal 3, result[:chat].length
    assert_equal ["Paris is sunny", "12", "12:00"], result[:chat].map { |m| m[:content] }
    assert_equal %w[1 2 3], result[:chat].map { |m| m[:tool_call_id] }
    assert_equal %w[weather multiply now], result[:chat].map { |m| m[:name] }
  end

  def test_tool_node_direct_tool_calls_input_and_empty_calls
    node = PB::ToolNode.new([{ name: "add", func: ->(a:, b:) { a + b } }])
    direct = node.invoke([{ "name" => "add", "args" => { "a" => 4, "b" => 5 }, "id" => "d1" }])
    assert_equal [{ role: :tool, content: "9", tool_call_id: "d1", name: "add" }], direct[:messages]

    empty = node.invoke({ messages: [M.ai("no calls")] })
    assert_equal({ messages: [] }, empty)
  end

  def test_tool_node_injects_runtime_config_state_store
    tool = {
      name: "inspect",
      func: lambda do |note:, state:, runtime:, config:, store:, previous:|
        "note=#{note} msgs=#{state[:messages].size} user=#{runtime.context[:user]} " \
          "store=#{store} prev=#{previous} thread=#{config[:configurable][:thread_id]}"
      end
    }
    node = PB::ToolNode.new([tool])
    runtime = LangGraph::Runtime.new(context: { user: "ada" }, store: :fake_store, previous: 7)
    state = { messages: [M.ai("", tool_calls: [{ id: "i1", name: "inspect", args: { note: "x" } }])] }
    result = node.invoke(state, { configurable: { thread_id: "t1" } }, runtime: runtime)
    assert_equal "note=x msgs=1 user=ada store=fake_store prev=7 thread=t1",
                 result[:messages].first[:content]
  end

  def test_tool_node_unknown_tool_handling
    node = PB::ToolNode.new([{ name: "add", func: ->(a:, b:) { a + b } }])
    state = { messages: [M.ai("", tool_calls: [{ id: "u1", name: "nope", args: {} }])] }
    result = node.invoke(state)
    msg = result[:messages].first
    assert_equal :tool, msg[:role]
    assert_equal :error, msg[:status]
    assert_equal "nope", msg[:name]
    assert_equal "u1", msg[:tool_call_id]
    assert_equal "Error: nope is not a valid tool, try one of [add].", msg[:content]

    strict = PB::ToolNode.new([{ name: "add", func: ->(a:, b:) { a + b } }], handle_tool_errors: false)
    error = assert_raises(ArgumentError) { strict.invoke(state) }
    assert_includes error.message, "not a valid tool"
  end

  def test_tool_node_tool_exception_handling_variants
    boom = { name: "boom", func: -> { raise RuntimeError, "kaboom" } }
    bad_arg = { name: "bad_arg", func: -> { raise ArgumentError, "bad arg" } }
    boom_call = { messages: [M.ai("", tool_calls: [{ id: "e1", name: "boom", args: {} }])] }
    arg_call = { messages: [M.ai("", tool_calls: [{ id: "e2", name: "bad_arg", args: {} }])] }

    handled = PB::ToolNode.new([boom]).invoke(boom_call)[:messages].first
    assert_equal :error, handled[:status]
    assert_includes handled[:content], "Error: kaboom"

    assert_raises(RuntimeError) do
      PB::ToolNode.new([boom], handle_tool_errors: false).invoke(boom_call)
    end

    class_handled = PB::ToolNode.new([boom], handle_tool_errors: RuntimeError).invoke(boom_call)[:messages].first
    assert_equal :error, class_handled[:status]
    assert_includes class_handled[:content], "kaboom"
    assert_raises(RuntimeError) do
      PB::ToolNode.new([boom], handle_tool_errors: ArgumentError).invoke(boom_call)
    end
    arg_handled = PB::ToolNode.new([bad_arg], handle_tool_errors: ArgumentError).invoke(arg_call)[:messages].first
    assert_equal :error, arg_handled[:status]

    assert_equal :error,
                 PB::ToolNode.new([boom], handle_tool_errors: [KeyError, RuntimeError]).invoke(boom_call)[:messages].first[:status]
    assert_raises(RuntimeError) do
      PB::ToolNode.new([boom], handle_tool_errors: [KeyError, TypeError]).invoke(boom_call)
    end

    custom = PB::ToolNode.new([boom], handle_tool_errors: "Custom failure").invoke(boom_call)[:messages].first
    assert_equal "Custom failure", custom[:content]
    templated = PB::ToolNode.new([boom], handle_tool_errors: "failed: %{error}").invoke(boom_call)[:messages].first
    assert_equal "failed: kaboom", templated[:content]

    matcher_string = lambda { |e| e.is_a?(RuntimeError) ? "handled: #{e.message}" : false }
    node = PB::ToolNode.new([boom], handle_tool_errors: matcher_string)
    assert_equal "handled: kaboom", node.invoke(boom_call)[:messages].first[:content]
    strict_node = PB::ToolNode.new([bad_arg], handle_tool_errors: matcher_string)
    assert_raises(ArgumentError) { strict_node.invoke(arg_call) }

    matcher_bool = ->(e) { e.is_a?(RuntimeError) }
    node2 = PB::ToolNode.new([boom], handle_tool_errors: matcher_bool)
    assert_equal :error, node2.invoke(boom_call)[:messages].first[:status]
    strict_node2 = PB::ToolNode.new([bad_arg], handle_tool_errors: matcher_bool)
    assert_raises(ArgumentError) { strict_node2.invoke(arg_call) }
  end

  def echo_tool(text:)
    "echo:#{text}"
  end

  def test_tools_condition
    with_calls = M.ai("", tool_calls: [{ id: "t1", name: "add", args: {} }])
    assert_equal :tools, PB.tools_condition({ messages: [M.human("hi"), with_calls] })
    assert_equal :tools, PB.tools_condition({ "messages" => [with_calls] })
    assert_equal :tools, PB.tools_condition([M.human("hi"), with_calls])
    assert_equal END_NODE, PB.tools_condition({ messages: [M.human("hi"), M.ai("done")] })
    assert_equal END_NODE, PB.tools_condition({ messages: [] })
    assert_equal END_NODE, PB.tools_condition({})
    assert_equal END_NODE, PB.tools_condition([M.ai("empty", tool_calls: [])])
  end

  def test_create_react_agent_no_tools_and_string_response
    seen = []
    model = lambda do |messages, runtime: nil|
      seen << [messages, runtime]
      "Hello #{M.content(messages.last)}"
    end
    agent = PB.create_react_agent(model)
    result = agent.invoke({ messages: [M.human("World")] })

    assert_equal 2, result[:messages].length
    assert_equal M.human("World"), result[:messages][0]
    assert_equal M.ai("Hello World"), result[:messages][1]
    assert_instance_of LangGraph::Runtime, seen.first[1]
  end

  def test_create_react_agent_model_object_bind_tools
    model = FakeInvokeModel.new(M.ai("object reply"))
    tool = { name: "add", description: "add numbers", func: ->(a:, b:) { a + b } }
    agent = PB.create_react_agent(model, [tool])
    result = agent.invoke({ messages: [M.human("hi")] })

    assert_equal 2, result[:messages].length
    assert_equal "object reply", M.content(result[:messages].last)
    assert_equal ["add"], model.bound_tools.map(&:name)
    assert_equal "add numbers", model.bound_tools.first.description
    assert_equal 1, model.seen.length
    assert_instance_of Hash, model.seen.first[1]
  end

  def test_create_react_agent_tool_loop_scripted_model
    calls = []
    tools = [
      { name: "add", func: ->(a:, b:) { a + b } },
      { name: "greet", func: ->(args) { "hello #{args[:name]}" } }
    ]
    model = lambda do |messages|
      calls << messages.map { |m| M.role(m) }
      if messages.any? { |m| M.role(m) == :tool }
        results = messages.select { |m| M.role(m) == :tool }.map { |m| M.content(m) }
        M.ai("done: #{results.join(' / ')}")
      else
        M.ai("", tool_calls: [
               { id: "c1", name: "add", args: { a: 2, b: 3 } },
               { id: "c2", name: "greet", args: { name: "Ada" } }
             ])
      end
    end
    agent = PB.create_react_agent(model, tools)
    result = agent.invoke({ messages: [M.human("please")] })

    assert_equal 2, calls.length
    assert_equal %i[user assistant tool tool assistant], result[:messages].map { |m| M.role(m) }
    assert_equal ["5", "hello Ada"], result[:messages][2..3].map { |m| M.content(m) }
    assert_equal "done: 5 / hello Ada", M.content(result[:messages].last)
  end

  def test_create_react_agent_prompt_string_hash_and_callable
    seen = []
    model = lambda do |messages|
      seen << messages
      M.ai("ok")
    end

    agent = PB.create_react_agent(model, [], prompt: "System prompt")
    result = agent.invoke({ messages: [M.human("q")] })
    assert_equal :system, M.role(seen.last.first)
    assert_equal "System prompt", M.content(seen.last.first)
    assert_equal ["q", "ok"], result[:messages].map { |m| M.content(m) }

    hash_agent = PB.create_react_agent(model, [], prompt: { content: "Hash prompt" })
    hash_agent.invoke({ messages: [M.human("q2")] })
    assert_equal({ role: :system, content: "Hash prompt" }, seen.last.first)

    callable_prompt = lambda do |state, runtime: nil|
      "count=#{state[:messages].size} tone=#{runtime.context && runtime.context[:tone]}"
    end
    call_agent = PB.create_react_agent(model, [], prompt: callable_prompt)
    call_agent.invoke({ messages: [M.human("q3")] }, nil, context: { tone: "calm" })
    assert_equal "count=1 tone=calm", M.content(seen.last.first)
    assert_equal :system, M.role(seen.last.first)

    array_prompt = ->(_state) { [M.system("a"), M.ai("few-shot")] }
    arr_agent = PB.create_react_agent(model, [], prompt: array_prompt)
    arr_agent.invoke({ messages: [M.human("q4")] })
    assert_equal %i[system assistant user], seen.last.map { |m| M.role(m) }
    assert_equal "few-shot", M.content(seen.last[1])
  end

  def test_create_react_agent_dynamic_model
    dynamic = lambda do |state, runtime|
      tone = runtime.context && runtime.context[:tone]
      count = state[:messages].length
      ->(messages) { M.ai("#{tone}:#{count}:#{M.content(messages.last)}") }
    end
    agent = PB.create_react_agent(dynamic, [])
    result = agent.invoke({ messages: [M.human("hello")] }, nil, context: { tone: "pirate" })
    assert_equal "pirate:1:hello", M.content(result[:messages].last)
  end

  def test_create_react_agent_custom_state_schema
    schema = LangGraph::State.build do
      field :messages, reducer: LangGraph::Prebuilt::MESSAGES_REDUCER, default: -> { [] }
      field :turns, default: 0
    end
    model = ->(_messages) { M.ai("ok") }
    pre_hook = ->(state) { { turns: state[:turns] + 1 } }
    agent = PB.create_react_agent(model, [], pre_model_hook: pre_hook, state_schema: schema)
    result = agent.invoke({ messages: [M.human("hi")] })
    assert_equal 1, result[:turns]
    assert_equal %i[user assistant], result[:messages].map { |m| M.role(m) }

    no_messages = LangGraph::State.build { field :x, default: 0 }
    assert_raises(ArgumentError) do
      PB.create_react_agent(model, [], state_schema: no_messages)
    end

    # A messages field without a reducer is upgraded with add_messages.
    plain_schema = LangGraph::State.build do
      field :messages, default: -> { [] }
      field :extra, default: "kept"
    end
    upgraded = PB.create_react_agent(model, [], state_schema: plain_schema)
    upgraded_result = upgraded.invoke({ messages: [M.human("hello")] })
    assert_equal ["hello", "ok"], upgraded_result[:messages].map { |m| M.content(m) }
    assert_equal "kept", upgraded_result[:extra]
  end

  def test_create_react_agent_pre_model_hook_llm_input_messages
    seen = nil
    model = lambda do |messages|
      seen = messages
      M.ai("reply")
    end
    pre_hook = lambda do |state|
      { llm_input_messages: [M.system("trimmed")] + state[:messages].last(1) }
    end
    agent = PB.create_react_agent(model, [], pre_model_hook: pre_hook)
    result = agent.invoke({ messages: [M.human("first"), M.human("second")] })

    assert_equal %i[system user], seen.map { |m| M.role(m) }
    assert_equal "trimmed", M.content(seen.first)
    assert_equal "second", M.content(seen.last)
    assert_equal ["first", "second", "reply"], result[:messages].map { |m| M.content(m) }
  end

  def test_create_react_agent_post_model_hook_state_and_message
    schema = LangGraph::State.build do
      field :messages, reducer: LangGraph::Prebuilt::MESSAGES_REDUCER, default: -> { [] }
      field :checks, default: 0
    end
    model = lambda do |messages|
      if messages.any? { |m| M.role(m) == :tool }
        M.ai("pong done")
      else
        M.ai("", tool_calls: [{ id: "c1", name: "ping", args: {} }])
      end
    end
    tool = { name: "ping", func: -> { "pong" } }
    post_hook = ->(state) { { checks: state[:checks] + 1 } }
    agent = PB.create_react_agent(model, [tool], post_model_hook: post_hook, state_schema: schema)
    result = agent.invoke({ messages: [M.human("ping?")] })
    assert_equal 2, result[:checks]
    assert_equal "pong done", M.content(result[:messages].last)

    audit_agent = PB.create_react_agent(
      ->(_messages) { M.ai("main") },
      [],
      post_model_hook: ->(_state) { M.ai("audit") }
    )
    audit_result = audit_agent.invoke({ messages: [M.human("hi")] })
    assert_equal ["hi", "main", "audit"], audit_result[:messages].map { |m| M.content(m) }
  end

  def test_create_react_agent_checkpointer_persistence
    saver = LangGraph::Checkpoint::InMemorySaver.new
    model = ->(messages) { M.ai("reply to #{M.content(messages.last)}") }
    agent = PB.create_react_agent(model, [], checkpointer: saver)
    cfg = thread_config("thread-a")

    first = agent.invoke({ messages: [M.human("one")] }, cfg)
    assert_equal ["one", "reply to one"], first[:messages].map { |m| M.content(m) }

    second = agent.invoke({ messages: [M.human("two")] }, cfg)
    assert_equal ["one", "reply to one", "two", "reply to two"],
                 second[:messages].map { |m| M.content(m) }

    other = agent.invoke({ messages: [M.human("fresh")] }, thread_config("thread-b"))
    assert_equal ["fresh", "reply to fresh"], other[:messages].map { |m| M.content(m) }
  end

  def test_create_react_agent_interrupt_in_tool_and_resume
    saver = LangGraph::Checkpoint::InMemorySaver.new
    tool = {
      name: "approve",
      func: lambda do |item:|
        ok = LangGraph.interrupt({ action: "approve", item: item })
        ok ? "approved #{item}" : "rejected #{item}"
      end
    }
    model = lambda do |messages|
      tool_messages = messages.select { |m| M.role(m) == :tool }
      if tool_messages.empty?
        M.ai("", tool_calls: [{ id: "call_1", name: "approve", args: { item: "book" } }])
      else
        M.ai("Result: #{M.content(tool_messages.last)}")
      end
    end
    agent = PB.create_react_agent(model, [tool], checkpointer: saver)
    cfg = thread_config("approval")

    interrupted = agent.invoke({ messages: [M.human("approve book")] }, cfg)
    interrupts = interrupted[:__interrupt__]
    assert_equal 1, interrupts.length
    assert_equal({ action: "approve", item: "book" }, interrupts.first.value)
    assert_includes agent.get_state(cfg).next, :tools

    resumed = agent.invoke(LangGraph::Command.new(resume: true), cfg)
    refute resumed.key?(:__interrupt__)
    assert_equal "Result: approved book", M.content(resumed[:messages].last)
    assert_equal %i[user assistant tool assistant], resumed[:messages].map { |m| M.role(m) }
  end

  def test_create_react_agent_interrupt_in_model_and_resume
    saver = LangGraph::Checkpoint::InMemorySaver.new
    model = lambda do |_messages|
      decision = LangGraph.interrupt("confirm?")
      M.ai("decision=#{decision}")
    end
    agent = PB.create_react_agent(model, [], checkpointer: saver)
    cfg = thread_config("model-interrupt")

    first = agent.invoke({ messages: [M.human("go")] }, cfg)
    assert_equal "confirm?", first[:__interrupt__].first.value
    resumed = agent.invoke(LangGraph::Command.new(resume: "yes"), cfg)
    assert_equal "decision=yes", M.content(resumed[:messages].last)
  end

  def test_create_react_agent_interrupt_before_tools
    saver = LangGraph::Checkpoint::InMemorySaver.new
    tool = { name: "add", func: ->(a:, b:) { a + b } }
    model = lambda do |messages|
      if messages.any? { |m| M.role(m) == :tool }
        M.ai("final")
      else
        M.ai("", tool_calls: [{ id: "c1", name: "add", args: { a: 1, b: 2 } }])
      end
    end
    agent = PB.create_react_agent(model, [tool], checkpointer: saver, interrupt_before: [:tools])
    cfg = thread_config("before-tools")

    first = agent.invoke({ messages: [M.human("add")] }, cfg)
    assert_equal %i[user assistant], first[:messages].map { |m| M.role(m) }
    assert_equal [:tools], agent.get_state(cfg).next

    resumed = agent.invoke(nil, cfg)
    assert_equal "final", M.content(resumed[:messages].last)
    assert_equal %i[user assistant tool assistant], resumed[:messages].map { |m| M.role(m) }
  end

  def test_create_react_agent_response_format
    model = ->(_messages) { M.ai('{"answer": 42}') }

    callable_agent = PB.create_react_agent(
      model, [], response_format: ->(text) { JSON.parse(text)["answer"] }
    )
    callable_result = callable_agent.invoke({ messages: [M.human("question")] })
    assert_equal 42, callable_result[:structured_response]

    schema = { required: [:answer], properties: { answer: { type: :integer } } }
    schema_agent = PB.create_react_agent(model, [], response_format: schema)
    schema_result = schema_agent.invoke({ messages: [M.human("question")] })
    assert_equal({ answer: 42 }, schema_result[:structured_response])

    shorthand_agent = PB.create_react_agent(model, [], response_format: { answer: :integer })
    shorthand_result = shorthand_agent.invoke({ messages: [M.human("question")] })
    assert_equal({ answer: 42 }, shorthand_result[:structured_response])

    assert_raises(ArgumentError) { PB.create_react_agent(model, [], version: "v3") }
  end

  def test_validation_node_valid_and_invalid_tool_calls
    schemas = {
      "add" => { required: [:a, :b], properties: { a: { type: :integer }, b: { type: :integer } } },
      "search" => [:query]
    }
    node = PB::ValidationNode.new(schemas)
    assert_equal :validation, node.name
    assert_equal %w[add search], node.schemas_by_name.keys

    state = {
      messages: [
        M.ai("", tool_calls: [
               { id: "v1", name: "add", args: { a: 1, b: 2 } },
               { id: "v2", name: "add", args: { a: "oops" } },
               { id: "v3", name: "search", args: {} },
               { id: "v4", name: "missing", args: {} }
             ])
      ]
    }
    result = node.invoke(state)
    messages = result[:messages]
    assert_equal 4, messages.length
    assert_equal '{"a":1,"b":2}', messages[0][:content]
    refute messages[0].key?(:status)
    assert_equal :error, messages[1][:status]
    assert_includes messages[1][:content], "missing required key(s): b"
    assert_includes messages[1][:content], "a"
    assert_equal :error, messages[2][:status]
    assert_includes messages[2][:content], "missing required key(s): query"
    assert_equal :error, messages[3][:status]
    assert_includes messages[3][:content], "missing is not a valid tool"
    assert_includes messages[3][:content], "add, search"

    formatted = PB::ValidationNode.new(
      { "add" => { required: [:a, :b] } },
      format_error: ->(error) { "bad: #{error.message}" }
    )
    bad = formatted.invoke({ messages: [M.ai("", tool_calls: [{ id: "x", name: "add", args: { a: 1 } }])] })
    assert_equal "bad: missing required key(s): b", bad[:messages].first[:content]
    assert_equal({ is_error: true }, bad[:messages].first[:additional_kwargs])

    assert_raises(ArgumentError) { node.invoke({ messages: [M.human("not an ai message")] }) }
  end

  def test_example_react_agent_runs
    root = File.expand_path("..", __dir__)
    stdout, stderr, status = Open3.capture3(
      RbConfig.ruby, "-Ilib", "examples/react_agent.rb", chdir: root
    )
    assert status.success?, "example failed: #{stderr}"
    assert_includes stdout, "tool [add]: 5"
    assert_includes stdout, "tool [weather]: Sunny, 22C"
    assert_includes stdout, "Output: Final answer: add=5, weather=Sunny, 22C."
  end
end
