# LangGraph Ruby SDK

`LangGraph::SDK` is a stdlib-only Ruby client for the LangGraph Server REST API. It mirrors the endpoints and payloads of the Python SDK (`libs/sdk-py/langgraph_sdk`) and uses Symbol keys for parsed JSON responses.

## Installation / loading

The SDK lives inside the `langgraph` gem. Require it explicitly:

```ruby
require "langgraph/sdk"
```

It only depends on Ruby standard libraries (`net/http`, `json`, `uri`, `openssl`, `time`, `securerandom`, `stringio`).

## Client

```ruby
client = LangGraph::SDK::Client.new(
  url: "http://localhost:8123",
  api_key: ENV["LANGSMITH_API_KEY"], # sent as x-api-key when present
  headers: { "X-Custom" => "value" },
  timeout: 30
)

client.assistants # => LangGraph::SDK::Assistants
client.threads    # => LangGraph::SDK::Threads
client.runs       # => LangGraph::SDK::Runs
client.crons      # => LangGraph::SDK::Crons
client.store      # => LangGraph::SDK::Store
client.transport  # => LangGraph::SDK::Transport::NetHttp (or injected transport)

client.health # GET /ok
client.info   # GET /info
```

Trailing slashes in `url` are stripped. JSON requests automatically send `Accept: application/json` and `Content-Type: application/json`; streams send `Accept: text/event-stream` and `Cache-Control: no-store`. Every resource method also accepts optional `headers:` and `params:` keyword arguments to override/extend request headers and query parameters.

## Assistants

```ruby
assistant = client.assistants.create(
  graph_id: "agent",
  config: { tags: ["ruby"] },
  metadata: { created_by: "example" },
  if_exists: "do_nothing",
  name: "My assistant"
)

client.assistants.get(assistant[:assistant_id])
client.assistants.get_graph(assistant[:assistant_id], xray: 1)
client.assistants.get_schemas(assistant[:assistant_id])
client.assistants.get_subgraphs(assistant[:assistant_id], recurse: true)
client.assistants.get_versions(assistant[:assistant_id], limit: 10, offset: 0)
client.assistants.set_latest(assistant[:assistant_id], 2)
client.assistants.update(assistant[:assistant_id], name: "Renamed", metadata: { v: 2 })
client.assistants.search(graph_id: "agent", limit: 5, offset: 0)
client.assistants.count(graph_id: "agent")
client.assistants.delete(assistant[:assistant_id])
```

`search` accepts `response_format: "object"` to return `{ assistants: [...], next: cursor }`, using the `X-Pagination-Next` response header.

## Threads

```ruby
thread = client.threads.create(metadata: { user: "alice" }, ttl: 60) # ttl in minutes
thread_id = thread[:thread_id]

client.threads.get(thread_id, include: ["ttl"])
client.threads.update(thread_id, metadata: { user: "alice", tier: "pro" })
client.threads.search(metadata: { user: "alice" }, status: "idle", limit: 10)
client.threads.count(status: "idle")
client.threads.copy(thread_id)

# State
state = client.threads.get_state(thread_id, subgraphs: false)
client.threads.get_state(thread_id, checkpoint_id: "checkpoint-id")
client.threads.get_state(thread_id, checkpoint: { thread_id: thread_id, checkpoint_ns: "", checkpoint_id: "..." })

client.threads.update_state(
  thread_id,
  values: { messages: [{ role: "user", content: "hello" }] },
  as_node: "agent"
)

history = client.threads.get_history(thread_id, limit: 5)
# get_state_history is an alias for get_history

client.threads.delete(thread_id)
```

Endpoint notes verified against the Python SDK:

- `create` merges `graph_id` into `metadata.graph_id` and converts a numeric `ttl` to `{ ttl: <minutes>, strategy: "delete" }`.
- `get_state` uses `POST /threads/{id}/state/checkpoint` for a checkpoint Hash, `GET /threads/{id}/state/{checkpoint_id}` for a checkpoint id, and `GET /threads/{id}/state?subgraphs=...` otherwise.
- `get_history` sends `POST /threads/{id}/history` with a JSON body.

## Runs

```ruby
# Background run on a thread (or thread_id: nil for a stateless run)
run = client.runs.create(
  thread_id,
  "agent",
  input: { messages: [{ role: "user", content: "hi" }] },
  stream_mode: "updates"
)

# Wait for completion and return the final output
output = client.runs.wait(thread_id, "agent", input: { messages: [...] })

run = client.runs.get(thread_id, run[:run_id])
runs = client.runs.list(thread_id, limit: 10, offset: 0)
client.runs.cancel(thread_id, run[:run_id], wait: false, action: "interrupt")
client.runs.join(thread_id, run[:run_id])
client.runs.delete(thread_id, run[:run_id])
```

### Streaming runs

`runs.stream` returns an `Enumerator` when called without a block and is lazy (the HTTP request starts when iteration begins). Pass a block to yield events and return `nil`:

```ruby
# Enumerator form
events = client.runs.stream(
  thread_id, # or nil for POST /runs/stream
  "agent",
  input: { messages: [{ role: "user", content: "Tell me a joke" }] },
  stream_mode: "updates"
)
events.each do |event|
  puts "#{event[:event]}: #{event[:data].inspect}"
end

# Block form
client.runs.stream(nil, "agent", input: { messages: [...] }, stream_mode: "values") do |event|
  case event[:event]
  when "metadata" then puts "run #{event[:data][:run_id]}"
  when "values"   then puts event[:data].inspect
  when "end"      then break
  end
end
```

Each decoded SSE event has the shape:

```ruby
{ event: "values", data: { messages: [{ type: "ai", content: "..." }] }, id: "1" }
```

- `event` defaults to `"message"` when the SSE block has no `event:` line.
- Multi-line `data:` fields are joined with newlines and parsed as JSON with Symbol keys (non-JSON data is returned as a String).
- Comments (`: ...`) are ignored and `data: [DONE]` terminates the stream.
- Event `id:` values persist across subsequent events, per the SSE spec.

You can also rejoin an existing run's stream:

```ruby
client.runs.join_stream(thread_id, run_id, stream_mode: "values", last_event_id: "42") do |event|
  puts event[:data].inspect
end
```

## Crons

```ruby
cron = client.crons.create(
  "agent",
  schedule: "0 9 * * *",
  input: { messages: [{ role: "user", content: "Daily report" }] },
  metadata: { name: "daily" },
  end_time: Time.utc(2030, 1, 1),
  enabled: true
)

# Cron attached to a specific thread
client.crons.create_for_thread(thread_id, "agent", schedule: "*/5 * * * *", input: { ping: true })

client.crons.get(cron[:cron_id])
client.crons.search(assistant_id: "agent", limit: 10, offset: 0)
client.crons.count(assistant_id: "agent")
client.crons.update(cron[:cron_id], schedule: "0 10 * * *", enabled: false)
client.crons.update(cron[:cron_id], end_time: nil) # explicit null clears end_time
client.crons.delete(cron[:cron_id])
```

## Store

```ruby
client.store.put_item(["users", "alice"], "profile", { name: "Alice" }, index: ["name"], ttl: 60)
item = client.store.get_item(["users", "alice"], "profile", refresh_ttl: true)
client.store.delete_item(["users", "alice"], "profile")

results = client.store.search_items(
  ["users"],
  filter: { role: "admin" },
  limit: 10,
  offset: 0,
  query: "alice"
)

namespaces = client.store.list_namespaces(prefix: ["users"], max_depth: 2, limit: 100, offset: 0)
```

- Namespace labels cannot contain `.`; an `ArgumentError` is raised by `put_item`/`get_item` if they do.
- `get_item` sends `namespace` as dot-joined labels (`users.alice`), matching the Python SDK.
- `delete_item` sends `DELETE /store/items` with a JSON body `{ namespace: [...], key: "..." }`, matching the Python SDK.

## Error handling

Non-2xx responses raise `LangGraph::SDK::APIError`, which exposes `status`, `body`, and `message`:

```ruby
begin
  client.assistants.get("does-not-exist")
rescue LangGraph::SDK::APIError => e
  warn "status=#{e.status} body=#{e.body.inspect} message=#{e.message}"
end
```

`LangGraph::SDK::TransportError` is raised for transport-level issues (for example, a streaming response that is not `text/event-stream`).

## Custom transport

Inject a transport by subclassing `LangGraph::SDK::Transport::Base`. This is useful for tests or in-process adapters:

```ruby
class RecordingTransport < LangGraph::SDK::Transport::Base
  attr_reader :requests

  def initialize
    super
    @requests = []
  end

  def request(method, path, params: nil, json: nil, data: nil, headers: nil)
    @requests << { method: method, path: path, params: params, json: json, headers: headers }
    LangGraph::SDK::Transport::Response.new(status: 200, headers: {}, body: { assistant_id: "a1" })
  end

  def stream(method, path, params: nil, json: nil, headers: nil, &block)
    return enum_for(:stream, method, path, params: params, json: json, headers: headers) unless block

    yield({ event: "end", data: { status: "success" }, id: nil })
    nil
  end
end

transport = RecordingTransport.new
client = LangGraph::SDK::Client.new(url: "http://localhost:8123", transport: transport)
client.assistants.get("a1")
transport.requests.last[:path] # => "/assistants/a1"
```

`#request` returns `LangGraph::SDK::Transport::Response.new(status:, headers:, body:)` with `body` as parsed JSON (Symbol keys) or a String. `#stream` yields decoded event Hashes or raw SSE String chunks (the client decodes raw chunks with `LangGraph::SDK::SSEDecoder`). The client merges default headers (`x-api-key`, custom headers, `Accept`, `Content-Type`) before delegating to the transport and raises `APIError` if a transport returns a status `>= 400`.

`LangGraph::SDK::SSEDecoder` can also be used standalone:

```ruby
events = LangGraph::SDK::SSEDecoder.parse("event: values\ndata: {\"n\": 1}\n\n")
# => [{ event: "values", data: { n: 1 }, id: nil }]
```
