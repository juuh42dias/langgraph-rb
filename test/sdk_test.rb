# frozen_string_literal: true

require_relative "test_helper"
require "langgraph/sdk"
require "stringio"

# Recording transport used to exercise the SDK without network access.
class SDKFakeTransport < LangGraph::SDK::Transport::Base
  attr_reader :requests, :stream_finished

  def initialize(responses: [], stream_events: nil, stream_chunks: nil)
    super()
    @responses = responses.dup
    @stream_events = stream_events
    @stream_chunks = stream_chunks
    @requests = []
    @stream_finished = false
  end

  def request(method, path, params: nil, json: nil, data: nil, headers: nil)
    @requests << {
      method: method.to_s.upcase,
      path: path,
      params: params,
      json: json,
      data: data,
      headers: headers
    }
    response = @responses.shift
    raise response if response.is_a?(Exception)

    if response.is_a?(LangGraph::SDK::Transport::Response)
      response
    elsif response.is_a?(Hash) && response.key?(:status)
      LangGraph::SDK::Transport::Response.new(
        status: response[:status],
        headers: response[:headers] || {},
        body: response[:body]
      )
    else
      LangGraph::SDK::Transport::Response.new(status: 200, headers: {}, body: response)
    end
  end

  def stream(method, path, params: nil, json: nil, headers: nil, &block)
    @requests << {
      method: method.to_s.upcase,
      path: path,
      params: params,
      json: json,
      headers: headers
    }
    unless block
      return enum_for(:stream, method, path, params: params, json: json, headers: headers)
    end

    if @stream_chunks
      @stream_chunks.each { |chunk| block.call(chunk) }
    else
      (@stream_events || []).each { |event| block.call(event) }
    end
    @stream_finished = true
    nil
  end
end

class SDKTest < Minitest::Test
  def build_client(transport, **opts)
    LangGraph::SDK::Client.new(
      url: "http://localhost:8123",
      api_key: "secret-key",
      transport: transport,
      **opts
    )
  end

  def last_request(transport)
    transport.requests.last
  end

  # --- Client configuration & transport plumbing ---

  def test_version_and_resource_wiring
    transport = SDKFakeTransport.new
    client = build_client(transport)

    assert_equal "0.4.17", LangGraph::SDK::VERSION
    assert_same transport, client.transport
    assert_instance_of LangGraph::SDK::Assistants, client.assistants
    assert_instance_of LangGraph::SDK::Threads, client.threads
    assert_instance_of LangGraph::SDK::Runs, client.runs
    assert_instance_of LangGraph::SDK::Crons, client.crons
    assert_instance_of LangGraph::SDK::Store, client.store
  end

  def test_url_normalization_and_default_headers
    transport = SDKFakeTransport.new
    client = LangGraph::SDK::Client.new(
      url: "http://localhost:8123///",
      api_key: "key-123",
      headers: { "X-Custom" => "yes" },
      transport: transport
    )
    client.info

    req = last_request(transport)
    assert_equal "http://localhost:8123", client.url
    assert_equal 30, client.timeout
    assert_equal "GET", req[:method]
    assert_equal "/info", req[:path]
    assert_equal "key-123", req[:headers]["x-api-key"]
    assert_equal "yes", req[:headers]["X-Custom"]
    assert_equal "application/json", req[:headers]["Accept"]
    assert_match(/\Alanggraph-sdk-rb\/0\.4\.17\z/, req[:headers]["User-Agent"])
    assert_equal "key-123", client.headers["x-api-key"]
  end

  def test_default_transport_is_net_http_without_network_call
    client = LangGraph::SDK::Client.new(url: "http://example.test:8123/", api_key: nil)
    transport = client.transport

    assert_instance_of LangGraph::SDK::Transport::NetHttp, transport
    assert_equal "http://example.test:8123", transport.base_url
    assert_equal 30, transport.timeout
    refute client.headers.key?("x-api-key")
  end

  def test_custom_headers_api_key_override_and_per_request_headers
    transport = SDKFakeTransport.new
    client = LangGraph::SDK::Client.new(
      url: "http://localhost:8123",
      api_key: nil,
      headers: { "x-api-key" => "from-header", "X-Trace" => "t1" },
      transport: transport
    )
    client.assistants.get("a1")
    headers = last_request(transport)[:headers]
    assert_equal "from-header", headers["x-api-key"]
    assert_equal "t1", headers["X-Trace"]

    client.assistants.get("a1", headers: { "X-Trace" => "t2", "Accept" => "application/vnd.test+json" })
    overridden = last_request(transport)[:headers]
    assert_equal "t2", overridden["X-Trace"]
    assert_equal "application/vnd.test+json", overridden["Accept"]
  end

  def test_request_headers_for_get_json_and_stream
    transport = SDKFakeTransport.new(stream_chunks: ["event: end\ndata: {}\n\n"])
    client = build_client(transport)

    client.assistants.get("a1")
    get_headers = last_request(transport)[:headers]
    assert_equal "application/json", get_headers["Accept"]
    refute get_headers.key?("Content-Type")

    client.assistants.create(graph_id: "agent")
    post_headers = last_request(transport)[:headers]
    assert_equal "application/json", post_headers["Accept"]
    assert_equal "application/json", post_headers["Content-Type"]

    client.runs.stream("t1", "a1", input: {}) { |_event| }
    stream_headers = last_request(transport)[:headers]
    assert_equal "text/event-stream", stream_headers["Accept"]
    assert_equal "no-store", stream_headers["Cache-Control"]
    assert_equal "application/json", stream_headers["Content-Type"]
  end

  def test_build_query_encoding
    client = build_client(SDKFakeTransport.new)
    query = client.build_query(
      metadata: { a: 1 },
      config: { tags: %w[x y] },
      flag: true,
      off: false,
      skip: nil,
      select: %w[a b],
      filters: [{ field: "x" }],
      limit: 5
    )
    pairs = URI.decode_www_form(query)

    assert_includes pairs, %w[limit 5]
    assert_includes pairs, %w[flag true]
    assert_includes pairs, %w[off false]
    assert_equal %w[a b], pairs.select { |key, _| key == "select" }.map(&:last)
    refute pairs.any? { |key, _| key == "skip" }
    assert_equal({ "a" => 1 }, JSON.parse(pairs.assoc("metadata").last))
    assert_equal({ "tags" => %w[x y] }, JSON.parse(pairs.assoc("config").last))
    assert_equal([{ "field" => "x" }], JSON.parse(pairs.assoc("filters").last))
    assert_nil client.build_query({})
    assert_nil client.build_query(nil)
    assert_nil client.build_query(skip: nil)
  end

  # --- Errors ---

  def test_api_error_raised_by_client_on_error_status
    transport = SDKFakeTransport.new(responses: [
      { status: 404, body: { detail: "Assistant not found" } },
      { status: 500, body: "internal failure" }
    ])
    client = build_client(transport)

    error = assert_raises(LangGraph::SDK::APIError) { client.assistants.get("missing") }
    assert_equal 404, error.status
    assert_equal({ detail: "Assistant not found" }, error.body)
    assert_includes error.message, "HTTP 404"
    assert_includes error.message, "Assistant not found"

    error2 = assert_raises(LangGraph::SDK::APIError) { client.assistants.get("boom") }
    assert_equal 500, error2.status
    assert_equal "internal failure", error2.body
    assert_equal "HTTP 500: internal failure", error2.message
  end

  def test_api_error_raised_by_transport_propagates
    transport = SDKFakeTransport.new(responses: [
      LangGraph::SDK::APIError.new(status: 502, body: { detail: "bad gateway" })
    ])
    client = build_client(transport)

    error = assert_raises(LangGraph::SDK::APIError) { client.threads.get("t1") }
    assert_equal 502, error.status
    assert_equal({ detail: "bad gateway" }, error.body)
    assert_equal "HTTP 502: bad gateway", error.message
  end

  # --- Assistants ---

  def test_assistants_create_payload_and_opts
    transport = SDKFakeTransport.new(responses: [{ assistant_id: "a1" }])
    client = build_client(transport)

    result = client.assistants.create(
      graph_id: "agent",
      config: { tags: ["x"] },
      metadata: { n: 1 },
      assistant_id: "a1",
      if_exists: "do_nothing",
      name: "Helper",
      description: "desc",
      **{ "custom_option" => true }
    )

    assert_equal({ assistant_id: "a1" }, result)
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/assistants", req[:path]
    assert_equal(
      {
        graph_id: "agent",
        config: { tags: ["x"] },
        metadata: { n: 1 },
        assistant_id: "a1",
        if_exists: "do_nothing",
        name: "Helper",
        description: "desc",
        custom_option: true
      },
      req[:json]
    )
    refute req[:json].key?(:context)
  end

  def test_assistants_get_graph_schemas_subgraphs
    transport = SDKFakeTransport.new(responses: [{}, {}, {}, {}, {}])
    client = build_client(transport)

    client.assistants.get("a1")
    assert_equal "/assistants/a1", last_request(transport)[:path]
    assert_nil last_request(transport)[:params]

    client.assistants.get_graph("a1", xray: 2)
    assert_equal "/assistants/a1/graph", last_request(transport)[:path]
    assert_equal({ xray: 2 }, last_request(transport)[:params])

    client.assistants.get_schemas("a1")
    assert_equal "/assistants/a1/schemas", last_request(transport)[:path]

    client.assistants.get_subgraphs("a1", recurse: true)
    assert_equal "/assistants/a1/subgraphs", last_request(transport)[:path]
    assert_equal({ recurse: true }, last_request(transport)[:params])

    client.assistants.get_subgraphs("a1", namespace: "ns/1")
    assert_equal "/assistants/a1/subgraphs/ns%2F1", last_request(transport)[:path]
    assert_nil last_request(transport)[:params]
  end

  def test_assistants_versions_latest_search_count_delete
    transport = SDKFakeTransport.new(responses: [{}, {}, [], 3, nil])
    client = build_client(transport)

    client.assistants.get_versions("a1", metadata: { v: 1 }, limit: 5, offset: 2)
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/assistants/a1/versions", req[:path]
    assert_equal({ limit: 5, offset: 2, metadata: { v: 1 } }, req[:json])

    client.assistants.set_latest("a1", 3)
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/assistants/a1/latest", req[:path]
    assert_equal({ version: 3 }, req[:json])

    client.assistants.search(
      metadata: { x: 1 }, graph_id: "agent", limit: 5, offset: 1,
      sort_by: "created_at", sort_order: "desc", name: "Help"
    )
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/assistants/search", req[:path]
    assert_equal(
      {
        limit: 5, offset: 1, metadata: { x: 1 }, graph_id: "agent",
        name: "Help", sort_by: "created_at", sort_order: "desc"
      },
      req[:json]
    )

    client.assistants.count(graph_id: "agent", metadata: { x: 1 })
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/assistants/count", req[:path]
    assert_equal({ metadata: { x: 1 }, graph_id: "agent" }, req[:json])

    client.assistants.delete("a1", delete_threads: true)
    req = last_request(transport)
    assert_equal "DELETE", req[:method]
    assert_equal "/assistants/a1", req[:path]
    assert_equal({ delete_threads: true }, req[:params])
  end

  def test_assistants_search_object_response_format
    transport = SDKFakeTransport.new(responses: [
      LangGraph::SDK::Transport::Response.new(
        status: 200,
        headers: { "x-pagination-next" => "cursor-2" },
        body: [{ assistant_id: "a1" }]
      )
    ])
    client = build_client(transport)

    result = client.assistants.search(limit: 1, response_format: "object")
    assert_equal({ assistants: [{ assistant_id: "a1" }], next: "cursor-2" }, result)
    assert_raises(ArgumentError) { client.assistants.search(response_format: "invalid") }
  end

  def test_assistants_update_patch
    transport = SDKFakeTransport.new(responses: [{ assistant_id: "a1", name: "New" }])
    client = build_client(transport)

    result = client.assistants.update(
      "a1", graph_id: "g2", config: {}, context: { model: "x" },
      metadata: { k: 2 }, name: "New", description: "desc"
    )
    assert_equal "New", result[:name]
    req = last_request(transport)
    assert_equal "PATCH", req[:method]
    assert_equal "/assistants/a1", req[:path]
    assert_equal(
      {
        graph_id: "g2", config: {}, context: { model: "x" },
        metadata: { k: 2 }, name: "New", description: "desc"
      },
      req[:json]
    )
  end

  # --- Threads ---

  def test_threads_create_payload
    transport = SDKFakeTransport.new(responses: [{ thread_id: "t1" }, {}, {}])
    client = build_client(transport)

    client.threads.create(thread_id: "t1", metadata: { user: "u" }, if_exists: "do_nothing", ttl: 60)
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/threads", req[:path]
    assert_equal(
      {
        thread_id: "t1",
        metadata: { user: "u" },
        if_exists: "do_nothing",
        ttl: { ttl: 60, strategy: "delete" }
      },
      req[:json]
    )

    client.threads.create(metadata: { user: "u" }, graph_id: "agent", ttl: { ttl: 5, strategy: "keep_latest" })
    req = last_request(transport)
    assert_equal(
      {
        metadata: { user: "u", graph_id: "agent" },
        ttl: { ttl: 5, strategy: "keep_latest" }
      },
      req[:json]
    )

    client.threads.create
    assert_equal({}, last_request(transport)[:json])
  end

  def test_threads_get_update_delete
    transport = SDKFakeTransport.new(responses: [{ thread_id: "t1" }, {}, nil])
    client = build_client(transport)

    client.threads.get("t1", include: %w[ttl])
    req = last_request(transport)
    assert_equal "GET", req[:method]
    assert_equal "/threads/t1", req[:path]
    assert_equal({ include: "ttl" }, req[:params])

    client.threads.update("t1", metadata: { a: 1 }, ttl: 30, return_minimal: true)
    req = last_request(transport)
    assert_equal "PATCH", req[:method]
    assert_equal "/threads/t1", req[:path]
    assert_equal({ metadata: { a: 1 }, ttl: { ttl: 30, strategy: "delete" } }, req[:json])
    assert_equal "return=minimal", req[:headers]["Prefer"]

    client.threads.delete("t1")
    req = last_request(transport)
    assert_equal "DELETE", req[:method]
    assert_equal "/threads/t1", req[:path]
  end

  def test_threads_search_count_copy_prune
    transport = SDKFakeTransport.new(responses: [[], 2, nil, { pruned_count: 2 }, { pruned_count: 1 }])
    client = build_client(transport)

    client.threads.search(
      metadata: { a: 1 }, status: "idle", limit: 5, offset: 2,
      sort_by: "created_at", sort_order: "asc", values: { x: 1 }
    )
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/threads/search", req[:path]
    assert_equal(
      {
        limit: 5, offset: 2, metadata: { a: 1 }, status: "idle",
        sort_by: "created_at", sort_order: "asc", values: { x: 1 }
      },
      req[:json]
    )

    assert_equal 2, client.threads.count(status: "busy")
    req = last_request(transport)
    assert_equal "/threads/count", req[:path]
    assert_equal({ status: "busy" }, req[:json])

    client.threads.copy("t1")
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/threads/t1/copy", req[:path]
    assert_nil req[:json]

    result = client.threads.prune(%w[t1 t2])
    assert_equal({ pruned_count: 2 }, result)
    assert_equal({ thread_ids: %w[t1 t2] }, last_request(transport)[:json])

    client.threads.prune(%w[t1], strategy: "keep_latest")
    assert_equal({ thread_ids: ["t1"], strategy: "keep_latest" }, last_request(transport)[:json])
  end

  def test_threads_get_state_variants
    transport = SDKFakeTransport.new(responses: [{}, {}, {}, {}])
    client = build_client(transport)

    client.threads.get_state("t1")
    req = last_request(transport)
    assert_equal "GET", req[:method]
    assert_equal "/threads/t1/state", req[:path]
    assert_equal({ subgraphs: false }, req[:params])

    client.threads.get_state("t1", subgraphs: true, select: ["values.messages"])
    req = last_request(transport)
    assert_equal "/threads/t1/state", req[:path]
    assert_equal({ subgraphs: true, select: ["values.messages"] }, req[:params])

    client.threads.get_state("t1", checkpoint_id: "c1")
    req = last_request(transport)
    assert_equal "GET", req[:method]
    assert_equal "/threads/t1/state/c1", req[:path]
    assert_equal({ subgraphs: false }, req[:params])

    checkpoint = { thread_id: "t1", checkpoint_ns: "", checkpoint_id: "c2" }
    client.threads.get_state("t1", checkpoint: checkpoint, subgraphs: true)
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/threads/t1/state/checkpoint", req[:path]
    assert_equal({ checkpoint: checkpoint, subgraphs: true }, req[:json])
  end

  def test_threads_update_state_history_and_alias
    transport = SDKFakeTransport.new(responses: [{ checkpoint: { checkpoint_id: "c9" } }, [], []])
    client = build_client(transport)

    result = client.threads.update_state(
      "t1", values: { messages: [] }, as_node: "agent", checkpoint_id: "c1"
    )
    assert_equal "c9", result[:checkpoint][:checkpoint_id]
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/threads/t1/state", req[:path]
    assert_equal({ values: { messages: [] }, checkpoint_id: "c1", as_node: "agent" }, req[:json])

    client.threads.get_history(
      "t1", limit: 5, before: "c1", metadata: { step: 1 }, checkpoint: { checkpoint_id: "c0" }
    )
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/threads/t1/history", req[:path]
    assert_equal(
      { limit: 5, before: "c1", metadata: { step: 1 }, checkpoint: { checkpoint_id: "c0" } },
      req[:json]
    )

    client.threads.get_state_history("t1", limit: 1)
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/threads/t1/history", req[:path]
    assert_equal({ limit: 1 }, req[:json])
  end

  # --- Runs ---

  def test_runs_create_thread_and_stateless
    transport = SDKFakeTransport.new(responses: [{ run_id: "r1" }, { run_id: "r2" }])
    client = build_client(transport)

    result = client.runs.create(
      "t1", "a1",
      input: { x: 1 },
      command: { resume: "ok", goto: nil },
      metadata: { m: 1 },
      webhook: "http://hook",
      durability: "async",
      **{ "after_seconds" => 10 }
    )
    assert_equal "r1", result[:run_id]
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/threads/t1/runs", req[:path]
    assert_equal(
      {
        input: { x: 1 },
        command: { resume: "ok" },
        stream_mode: "updates",
        stream_subgraphs: false,
        stream_eager: false,
        metadata: { m: 1 },
        assistant_id: "a1",
        on_disconnect: "continue",
        multitask_strategy: "enqueue",
        if_not_exists: "reject",
        webhook: "http://hook",
        durability: "async",
        after_seconds: 10
      },
      req[:json]
    )

    client.runs.create(nil, "a1", input: { x: 2 }, stream_mode: "values", if_not_exists: "create")
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/runs", req[:path]
    assert_equal "a1", req[:json][:assistant_id]
    assert_equal "values", req[:json][:stream_mode]
    assert_equal "create", req[:json][:if_not_exists]
    refute req[:json].key?(:thread_id)
  end

  def test_runs_wait_returns_parsed_body
    transport = SDKFakeTransport.new(responses: [
      { messages: [{ role: "assistant", content: "hi" }], ok: true },
      { stateless: true }
    ])
    client = build_client(transport)

    result = client.runs.wait(
      "t1", "a1", input: { q: "hello" }, command: { resume: 1 }, if_not_exists: "create"
    )
    assert_equal({ messages: [{ role: "assistant", content: "hi" }], ok: true }, result)
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/threads/t1/runs/wait", req[:path]
    assert_equal(
      {
        input: { q: "hello" },
        command: { resume: 1 },
        assistant_id: "a1",
        multitask_strategy: "enqueue",
        if_not_exists: "create"
      },
      req[:json]
    )

    result2 = client.runs.wait(nil, "a1", input: { q: "again" })
    assert_equal({ stateless: true }, result2)
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/runs/wait", req[:path]
    assert_equal "a1", req[:json][:assistant_id]
    assert_equal "reject", req[:json][:if_not_exists]
    refute req[:json].key?(:stream_mode)
  end

  def test_runs_stream_yields_parsed_events_and_is_lazy
    chunks = [
      "event: metadata\nid: 1\ndata: {\"run_id\":\"r1\"}\n\n",
      "event: values\ndata: {\"messages\":\n",
      "data: [{\"type\":\"ai\"}]}\n\n",
      "event: end\ndata: {\"status\":\"success\"}\n\n"
    ]
    transport = SDKFakeTransport.new(stream_chunks: chunks)
    client = build_client(transport)

    stream = client.runs.stream("t1", "a1", input: { x: 1 }, stream_mode: "values")
    assert_instance_of Enumerator, stream
    assert_empty transport.requests

    events = stream.to_a
    assert_equal 1, transport.requests.size
    assert transport.stream_finished
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/threads/t1/runs/stream", req[:path]
    assert_equal "a1", req[:json][:assistant_id]
    assert_equal({ x: 1 }, req[:json][:input])
    assert_equal "values", req[:json][:stream_mode]
    assert_equal "text/event-stream", req[:headers]["Accept"]
    assert_equal "application/json", req[:headers]["Content-Type"]

    expected = [
      { event: "metadata", data: { run_id: "r1" }, id: "1" },
      { event: "values", data: { messages: [{ type: "ai" }] }, id: "1" },
      { event: "end", data: { status: "success" }, id: "1" }
    ]
    assert_equal expected, events
  end

  def test_runs_stream_block_form_and_stateless_path
    transport = SDKFakeTransport.new(stream_chunks: [
      "event: values\ndata: {\"step\": 1}\n\n",
      "event: end\ndata: {\"status\": \"success\"}\n\n"
    ])
    client = build_client(transport)

    yielded = []
    result = client.runs.stream(nil, "a1", input: { x: 2 }) { |event| yielded << event }
    assert_nil result
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/runs/stream", req[:path]
    assert_equal "a1", req[:json][:assistant_id]
    assert_equal(
      [
        { event: "values", data: { step: 1 }, id: nil },
        { event: "end", data: { status: "success" }, id: nil }
      ],
      yielded
    )

    decoded_transport = SDKFakeTransport.new(
      stream_events: [{ event: "custom", data: { ok: true }, id: "9" }]
    )
    decoded_client = build_client(decoded_transport)
    assert_equal(
      [{ event: "custom", data: { ok: true }, id: "9" }],
      decoded_client.runs.stream("t1", "a1").to_a
    )
  end

  def test_runs_get_list_cancel_join_delete
    transport = SDKFakeTransport.new(responses: [
      { run_id: "r1" }, [{ run_id: "r1" }], nil, nil, { ok: true }, { joined: true }, nil
    ])
    client = build_client(transport)

    assert_equal({ run_id: "r1" }, client.runs.get("t1", "r1"))
    req = last_request(transport)
    assert_equal "GET", req[:method]
    assert_equal "/threads/t1/runs/r1", req[:path]

    client.runs.list("t1", limit: 5, offset: 2, status: "running")
    req = last_request(transport)
    assert_equal "GET", req[:method]
    assert_equal "/threads/t1/runs", req[:path]
    assert_equal({ limit: 5, offset: 2, status: "running" }, req[:params])

    client.runs.cancel("t1", "r1")
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/threads/t1/runs/r1/cancel", req[:path]
    assert_equal({ wait: 0, action: "interrupt" }, req[:params])

    client.runs.cancel("t1", "r1", wait: true, action: "rollback")
    req = last_request(transport)
    assert_equal({ wait: 1, action: "rollback" }, req[:params])

    client.runs.join("t1", "r1")
    req = last_request(transport)
    assert_equal "GET", req[:method]
    assert_equal "/threads/t1/runs/r1/join", req[:path]
    assert_nil req[:params]

    assert_equal({ joined: true }, client.runs.join("t1", "r1", cancel_on_disconnect: true))
    assert_equal({ cancel_on_disconnect: true }, last_request(transport)[:params])

    client.runs.delete("t1", "r1")
    req = last_request(transport)
    assert_equal "DELETE", req[:method]
    assert_equal "/threads/t1/runs/r1", req[:path]
  end

  def test_runs_join_stream
    transport = SDKFakeTransport.new(stream_chunks: ["event: values\ndata: {\"n\": 1}\n\n"])
    client = build_client(transport)

    yielded = []
    client.runs.join_stream("t1", "r1", stream_mode: "values", last_event_id: "evt-1") do |event|
      yielded << event
    end
    assert_equal [{ event: "values", data: { n: 1 }, id: nil }], yielded
    req = last_request(transport)
    assert_equal "GET", req[:method]
    assert_equal "/threads/t1/runs/r1/stream", req[:path]
    assert_equal({ cancel_on_disconnect: false, stream_mode: "values" }, req[:params])
    assert_equal "evt-1", req[:headers]["Last-Event-ID"]
  end

  # --- Crons ---

  def test_crons_create_and_create_for_thread
    transport = SDKFakeTransport.new(responses: [{ cron_id: "c1" }, { cron_id: "c2" }])
    client = build_client(transport)

    result = client.crons.create(
      "a1",
      schedule: "0 9 * * *",
      input: { q: "hi" },
      metadata: { m: 1 },
      end_time: Time.utc(2030, 1, 1),
      enabled: true,
      stream_mode: %w[updates values],
      stream_subgraphs: true,
      interrupt_before: ["n1"],
      webhook: "http://hook",
      timezone: "UTC",
      durability: "async",
      multitask_strategy: "interrupt"
    )
    assert_equal "c1", result[:cron_id]
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/runs/crons", req[:path]
    assert_equal(
      {
        schedule: "0 9 * * *",
        input: { q: "hi" },
        metadata: { m: 1 },
        assistant_id: "a1",
        interrupt_before: ["n1"],
        webhook: "http://hook",
        end_time: "2030-01-01T00:00:00Z",
        enabled: true,
        timezone: "UTC",
        stream_mode: %w[updates values],
        stream_subgraphs: true,
        durability: "async",
        multitask_strategy: "interrupt"
      },
      req[:json]
    )

    client.crons.create_for_thread("t1", "a1", schedule: "*/5 * * * *", input: { x: 1 })
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/threads/t1/runs/crons", req[:path]
    assert_equal(
      { schedule: "*/5 * * * *", input: { x: 1 }, assistant_id: "a1" },
      req[:json]
    )
    refute req[:json].key?(:thread_id)
  end

  def test_crons_get_delete_update_search_count
    transport = SDKFakeTransport.new(responses: [{ cron_id: "c1" }, nil, {}, {}, {}, {}, 4])
    client = build_client(transport)

    assert_equal({ cron_id: "c1" }, client.crons.get("c1"))
    assert_equal "GET", last_request(transport)[:method]
    assert_equal "/runs/crons/c1", last_request(transport)[:path]

    client.crons.delete("c1")
    req = last_request(transport)
    assert_equal "DELETE", req[:method]
    assert_equal "/runs/crons/c1", req[:path]

    client.crons.update("c1", schedule: "0 10 * * *", enabled: false)
    req = last_request(transport)
    assert_equal "PATCH", req[:method]
    assert_equal "/runs/crons/c1", req[:path]
    assert_equal({ schedule: "0 10 * * *", enabled: false }, req[:json])

    client.crons.update("c1", end_time: nil)
    assert_equal({ end_time: nil }, last_request(transport)[:json])

    client.crons.update("c1", end_time: Time.utc(2031, 2, 3, 4, 5, 6))
    assert_equal({ end_time: "2031-02-03T04:05:06Z" }, last_request(transport)[:json])

    client.crons.search(
      assistant_id: "a1", thread_id: "t1", limit: 5, offset: 1,
      sort_by: "created_at", enabled: true, metadata: { a: 1 }
    )
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/runs/crons/search", req[:path]
    assert_equal(
      {
        assistant_id: "a1", thread_id: "t1", enabled: true, limit: 5, offset: 1,
        metadata: { a: 1 }, sort_by: "created_at"
      },
      req[:json]
    )

    assert_equal 4, client.crons.count(assistant_id: "a1", enabled: true)
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/runs/crons/count", req[:path]
    assert_equal({ assistant_id: "a1", enabled: true }, req[:json])
  end

  # --- Store ---

  def test_store_put_get_delete
    transport = SDKFakeTransport.new(responses: [nil, nil, { namespace: ["users", "u1"], key: "k1" }, nil])
    client = build_client(transport)

    client.store.put_item(["users", "u1"], "k1", { name: "Alice" }, index: ["name"], ttl: 60)
    req = last_request(transport)
    assert_equal "PUT", req[:method]
    assert_equal "/store/items", req[:path]
    assert_equal(
      {
        namespace: %w[users u1], key: "k1", value: { name: "Alice" },
        index: ["name"], ttl: 60
      },
      req[:json]
    )

    client.store.put_item(["users"], "k2", { a: 1 }, index: false)
    assert_equal false, last_request(transport)[:json][:index]

    assert_raises(ArgumentError) { client.store.put_item(["bad.label"], "k", {}) }
    assert_raises(ArgumentError) { client.store.put_item(["ok", "a.b"], "k", {}) }

    item = client.store.get_item(["users", "u1"], "k1", refresh_ttl: true)
    assert_equal "k1", item[:key]
    req = last_request(transport)
    assert_equal "GET", req[:method]
    assert_equal "/store/items", req[:path]
    assert_equal({ namespace: "users.u1", key: "k1", refresh_ttl: true }, req[:params])

    assert_raises(ArgumentError) { client.store.get_item(["a.b"], "k") }

    client.store.delete_item(["users", "u1"], "k1")
    req = last_request(transport)
    assert_equal "DELETE", req[:method]
    assert_equal "/store/items", req[:path]
    assert_equal({ namespace: %w[users u1], key: "k1" }, req[:json])
  end

  def test_store_search_items_and_list_namespaces
    transport = SDKFakeTransport.new(responses: [{ items: [] }, { items: [] }, [], []])
    client = build_client(transport)

    result = client.store.search_items(
      ["documents"], filter: { author: "A" }, limit: 5, offset: 0,
      query: "hello", refresh_ttl: false
    )
    assert_equal({ items: [] }, result)
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/store/items/search", req[:path]
    assert_equal(
      {
        namespace_prefix: ["documents"], filter: { author: "A" },
        limit: 5, offset: 0, query: "hello", refresh_ttl: false
      },
      req[:json]
    )

    client.store.search_items(["documents"])
    assert_equal(
      { namespace_prefix: ["documents"], limit: 10, offset: 0 },
      last_request(transport)[:json]
    )

    client.store.list_namespaces(prefix: ["docs"], max_depth: 2, limit: 50, offset: 5)
    req = last_request(transport)
    assert_equal "POST", req[:method]
    assert_equal "/store/namespaces", req[:path]
    assert_equal({ prefix: ["docs"], max_depth: 2, limit: 50, offset: 5 }, req[:json])

    client.store.list_namespaces
    assert_equal({ limit: 100, offset: 0 }, last_request(transport)[:json])
  end

  # --- SSE decoding, parsing helpers, conveniences ---

  def test_sse_decoder_full_event_semantics
    raw = +""
    raw << ": keep-alive comment\n"
    raw << "\n"
    raw << "data: {\"a\": 1}\n"
    raw << "\n"
    raw << "event: values\n"
    raw << "id: 1\n"
    raw << "data: {\"a\": 1,\n"
    raw << "data: \"b\": [1, 2]}\n"
    raw << "\n"
    raw << "event: custom\n"
    raw << "data: plain text\n"
    raw << "\n"
    raw << "id: 2\n"
    raw << "event:\n"
    raw << "data: {\"x\": true}\n"
    raw << "\n"

    events = LangGraph::SDK::SSEDecoder.parse(raw)
    assert_equal 4, events.size
    assert_equal({ event: "message", data: { a: 1 }, id: nil }, events[0])
    assert_equal({ event: "values", data: { a: 1, b: [1, 2] }, id: "1" }, events[1])
    assert_equal({ event: "custom", data: "plain text", id: "1" }, events[2])
    assert_equal({ event: "message", data: { x: true }, id: "2" }, events[3])
  end

  def test_sse_decoder_done_sentinel_chunk_boundaries_and_stringio
    stream = "event: values\nid: 7\ndata: {\"n\": 1}\n\n" \
             "event: values\ndata: [DONE]\n\n" \
             "event: values\ndata: {\"n\": 2}\n\n"
    events = LangGraph::SDK::SSEDecoder.parse(StringIO.new(stream))
    assert_equal [{ event: "values", data: { n: 1 }, id: "7" }], events

    decoder = LangGraph::SDK::SSEDecoder.new
    chunks = ["event: values\r", "\ndata: {\"text\":\"h", "éllo\"}\r\n\r", "\n"]
    collected = chunks.flat_map { |chunk| decoder.feed(chunk) }
    assert_equal [{ event: "values", data: { text: "héllo" }, id: nil }], collected
    assert_empty decoder.finish
    refute decoder.done?

    array_events = LangGraph::SDK::SSEDecoder.parse(["event: values", "data: {\"n\": 3}", ""])
    assert_equal [{ event: "values", data: { n: 3 }, id: nil }], array_events

    done_decoder = LangGraph::SDK::SSEDecoder.new
    assert_empty done_decoder.feed("data: [DONE]\n\n")
    assert done_decoder.done?
    assert_empty done_decoder.feed("data: {\"ignored\": true}\n\n")
  end

  def test_symbol_key_json_parsing_and_body_parsing
    parsed = LangGraph::SDK::Utils.parse_json('{"a":{"b":[{"c":1}]},"d":null}')
    assert_equal({ a: { b: [{ c: 1 }] }, d: nil }, parsed)
    assert_equal({ ok: true }, LangGraph::SDK::Utils.parse_body('{"ok":true}', "application/json"))
    assert_equal "plain", LangGraph::SDK::Utils.parse_body("plain", "text/plain")
    assert_equal "<html>", LangGraph::SDK::Utils.parse_body("<html>", "text/html")
    assert_nil LangGraph::SDK::Utils.parse_body("", "application/json")
    assert_equal([1, 2], LangGraph::SDK::Utils.parse_json("[1, 2]"))
  end

  def test_quote_path_encoding
    assert_equal "a%2Fb%20c", LangGraph::SDK::Utils.quote_path("a/b c")
    assert_equal "%2E%2E", LangGraph::SDK::Utils.quote_path("..")
    assert_equal "agent.v1", LangGraph::SDK::Utils.quote_path("agent.v1")
    assert_raises(ArgumentError) { LangGraph::SDK::Utils.quote_path(nil) }

    transport = SDKFakeTransport.new(responses: [{}])
    client = build_client(transport)
    client.assistants.get("a/b")
    assert_equal "/assistants/a%2Fb", last_request(transport)[:path]
  end

  def test_health_and_info_conveniences
    transport = SDKFakeTransport.new(responses: [{ ok: true }, { version: "1.2.3" }])
    client = build_client(transport)

    assert_equal({ ok: true }, client.health)
    assert_equal "GET", last_request(transport)[:method]
    assert_equal "/ok", last_request(transport)[:path]

    assert_equal({ version: "1.2.3" }, client.info)
    assert_equal "GET", last_request(transport)[:method]
    assert_equal "/info", last_request(transport)[:path]
  end
end
