<div align="center">
  <a href="https://www.langchain.com/langgraph">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset=".github/images/logo-dark.svg">
      <source media="(prefers-color-scheme: light)" srcset=".github/images/logo-light.svg">
      <img alt="LangGraph Logo" src=".github/images/logo-dark.svg" width="50%">
    </picture>
  </a>
</div>

<div align="center">
  <h3>Low-level orchestration framework for building stateful agents — now in Ruby.</h3>
</div>

<div align="center">
  <img src="https://img.shields.io/badge/ruby-%E2%89%A5%203.2-red" alt="Ruby >= 3.2">
  <img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="License MIT">
</div>

<br>

**langgraph-rb** is a Ruby port of [LangGraph](https://github.com/langchain-ai/langgraph):
a low-level orchestration framework for building, managing, and deploying
long-running, stateful agents and workflows.

It keeps the upstream runtime model — **Pregel supersteps**, **channels**,
**checkpointing**, **human-in-the-loop interrupts**, **streaming**, and the
**functional API** — while adapting the public surface to idiomatic Ruby
(Symbol keys, plain callables, no Pydantic/LangChain dependency, no runtime gem
dependencies).

## Installation

Add the gem to your `Gemfile` (not yet published on RubyGems; install from GitHub):

```ruby
gem "langgraph", git: "https://github.com/juuh42dias/langgraph-rb.git"
```

Or from a local clone:

```bash
bundle install
```

Optional: the SQLite checkpointer/store require the `sqlite3` gem, and the
Postgres checkpointer requires the `pg` gem:

```ruby
gem "sqlite3"
gem "pg"
```

## Quickstart

```ruby
require "langgraph"

class State < LangGraph::State
  field :messages, reducer: :+, default: -> { [] }
  field :count, default: 0
end

builder = LangGraph::StateGraph.new(State)

builder.add_node(:greet) do |state|
  { messages: ["Hello!"], count: state[:count] + 1 }
end

builder.add_node(:shout) do |state|
  raise "unused" if state.fetch(:excited, false)
  { messages: ["HELLO!"], count: state[:count] + 1 }
end

builder.add_edge(LangGraph::START, :greet)
builder.add_edge(:greet, :shout)
builder.add_edge(:shout, LangGraph::END)

graph = builder.compile
graph.invoke({})
# => { messages: ["Hello!", "HELLO!"], count: 2 }
```

## Feature status

| Area | Status | Notes |
| --- | --- | --- |
| `StateGraph`, channels, reducers, conditional edges, `Send`, `Command`, subgraphs | ✅ | `LastValue`, `AnyValue`, `EphemeralValue`, `UntrackedValue`, `Topic`, `BinaryOperatorAggregate`, `NamedBarrierValue`, `NamedBarrierValueAfterFinish`, `DeltaChannel` (snapshot-backed) |
| Durable execution & checkpointing | ✅ | `InMemorySaver`, `SqliteSaver`, `PostgresSaver`, `SqliteStore`, `get_state`, `get_state_history`, `update_state`, `bulk_update_state`, time-travel replay, `durability: "sync"/"async"/"exit"` |
| Human-in-the-loop | ✅ | `LangGraph.interrupt`, `Command(resume:)`, resume maps, multiple interrupts, `interrupt_before`/`interrupt_after` (`"*"` for all nodes), interrupts in subgraphs and parallel branches |
| Streaming | ✅ | `values`, `updates`, `custom`, `checkpoints`, `tasks`, `debug`; v1 tuples and v2 stream parts; `subgraphs: true`; `print_mode` |
| Functional API | ✅ | `LangGraph.entrypoint`, `LangGraph.task`, `previous`, `Functional.final`, task caching/retries, interrupts |
| Node policies | ✅ | `RetryPolicy`, `CachePolicy` + `InMemoryCache`, error handlers (`error_handler:` + `NodeError`), managed values (`is_last_step`, `remaining_steps`), `RunControl` draining |
| Prebuilt | ✅ | `create_react_agent`, `ToolNode`, `tools_condition`, `ValidationNode`, message helpers — Ruby-native duck-typed protocol (see `lib/langgraph/prebuilt`) |
| Ruby SDK for LangGraph Server | ✅ | REST client for assistants, threads, runs, crons, store + SSE streaming; custom transport injectable |
| Streaming `messages` / `tools` modes | ❌ | Depend on LangChain chat model callbacks, which have no Ruby counterpart here |
| `checkpoint-conformance`, `RemoteGraph`, transcript channels, sparse DeltaChannel storage | ❌ | Not ported (see `docs/architecture.md`) |
| `langgraph` CLI (Docker/uv orchestration) | ❌ | Not ported |
| Async APIs (`ainvoke`, `astream`, ...) | ❌ | The runtime is synchronous; async-only features are not mirrored |

See `docs/architecture.md` for the runtime design and porting notes.

## Usage

### State schemas

Subclass `LangGraph::State` (or use `LangGraph::State.build`):

```ruby
class ChatState < LangGraph::State
  field :messages, reducer: :+, default: -> { [] }   # BinaryOperatorAggregate
  field :count, default: 0                            # LastValue with default 0
  field :draft                                          # starts unset (MISSING)
  field :is_last_step, managed: :is_last_step          # computed by the runtime
  field :remaining_steps, managed: :remaining_steps
end
```

- `reducer:` may be a lambda `(current, new_value) -> merged`, or a Symbol naming a
  method called on the current value (`:+`, `:merge`, ...). A lambda default is called
  to create a fresh value.
- `field :x, ephemeral: true` / `untracked: true` select `EphemeralValue` /
  `UntrackedValue` channels; `channel:` accepts an explicit channel instance.
- State hashes use Symbol keys; string keys in inputs are normalized.
- Pass `Hash` (or nothing) as the schema for a root-channel graph where the state is a
  single arbitrary Ruby value (e.g. `StateGraph.new(Hash)` with nodes `->(x) { x + 1 }`).

### Nodes and dependency injection

Nodes are any callable (block, lambda, `Method`, object with `#call`, or a compiled
graph). Return a Hash of updates, a `LangGraph::Command`, or `LangGraph::Send`:

```ruby
builder.add_node(:agent) do |state, runtime:, config:, writer:, store:|
  writer.call({ progress: "thinking" })     # custom stream data
  runtime.context[:user_id]                 # run-scoped context
  config[:configurable][:thread_id]
  { count: state[:count] + 1 }
end
```

- 1st positional argument: node input (state).
- 2nd positional argument (optional): `LangGraph::Runtime` (`context`, `store`,
  `stream_writer`, `previous`, `execution_info`, `control`, `config`, `[]`).
- Injected keywords when declared: `config:`, `runtime:`, `writer:`/`stream_writer:`,
  `store:`, `heartbeat:`, `previous:`, `error:` (for error handlers). `**kwargs`
  receives all of them.
- Inside any node/task: `LangGraph.get_config`, `LangGraph.get_runtime`,
  `LangGraph.get_store`, `LangGraph.get_stream_writer`.

### Edges, branching, `Send` and `Command`

```ruby
builder.add_edge(LangGraph::START, :a)
builder.add_edge(:a, [:b, :c])                       # join: wait for b and c
builder.add_conditional_edges(:a, ->(state) { state[:ok] ? :b : LangGraph::END })

# Map-reduce with Send
builder.add_conditional_edges(LangGraph::START, ->(state) {
  state[:topics].map { |t| LangGraph::Send.new(:worker, { topic: t }) }
})

# Routing and updates from a node
builder.add_node(:router) do |state|
  LangGraph::Command.new(update: { count: state[:count] + 1 }, goto: :next_node)
end
```

`Command.new(goto: ...)` can target nodes, lists of nodes, `Send`, or
`graph: LangGraph::Command::PARENT` to bubble up from a subgraph.

### Checkpointing and threads

```ruby
saver = LangGraph::Checkpoint::InMemorySaver.new        # or SqliteSaver.new("db.sqlite") / PostgresSaver.new(db_url)
graph = builder.compile(checkpointer: saver)
config = { configurable: { thread_id: "user-1" } }

graph.invoke({ count: 0 }, config)
graph.get_state(config)                # => StateSnapshot(values:, next:, tasks:, interrupts:, ...)
graph.get_state_history(config)        # newest first
graph.update_state(config, { count: 10 }, as_node: :agent)
```

### Human-in-the-loop

```ruby
builder.add_node(:review) do |state|
  decision = LangGraph.interrupt({ question: "Approve?", item: state[:item] })
  { approved: decision[:approved] }
end

graph = builder.compile(checkpointer: LangGraph::Checkpoint::InMemorySaver.new)
config = { configurable: { thread_id: "1" } }

paused = graph.invoke({ item: "deploy" }, config)
paused[:__interrupt__] # => [Interrupt(value: { question: "Approve?", item: "deploy" }, id: "...")]

graph.invoke(LangGraph::Command.new(resume: { approved: true }), config)
```

Also supported: multiple interrupts in one node (resumed in order or by interrupt id
map), parallel interrupts, `interrupt_before:` / `interrupt_after:` (node list or
`"*"`) and interrupts raised inside subgraphs.

### Streaming

```ruby
graph.stream(input, config, stream_mode: "updates") { |chunk| p chunk }
graph.stream(input, config, stream_mode: ["updates", "values"]).to_a   # [[mode, payload], ...]
graph.stream(input, config, stream_mode: "updates", version: "v2").to_a
# => [{ type: "updates", ns: [], data: { ... } }, ...]
graph.stream(input, config, stream_mode: "values", subgraphs: true) { |ns, chunk| ... }
```

Modes: `values`, `updates`, `custom`, `checkpoints`, `tasks`, `debug`.
`invoke(..., stream_mode: "updates")` returns the list of chunks; `version: "v2"`
returns a `LangGraph::GraphOutput` (`value`, `interrupts`).

### Functional API

```ruby
double = LangGraph.task(:double) { |x| x * 2 }

workflow = LangGraph.entrypoint(checkpointer: LangGraph::Checkpoint::InMemorySaver.new) do |input, previous: nil|
  f = double.call(input)
  f.result + (previous || 0)
end

config = { configurable: { thread_id: "1" } }
workflow.invoke(3, config)  # => 6
workflow.invoke(1, config)  # => 2 + previous(6) = 8
```

`LangGraph.task(name, retry_policy:, cache_policy:, timeout:) { ... }` schedules tasks;
calling `.result` on the returned future runs it lazily (retries, caching, nested
tasks and interrupts are supported). Return `LangGraph::Functional.final(value:, save:)`
from an entrypoint to save a value distinct from the return value.

### Prebuilt agents

```ruby
require "langgraph/prebuilt"

Messages = LangGraph::Prebuilt::Messages

weather = {
  name: "weather",
  description: "Get the weather for a city",
  func: ->(city:) { "#{city}: sunny, 25C" }
}

# A model is any callable receiving the messages array (an object with #invoke works too).
model = lambda do |messages|
  if Messages.role(messages.last) == :tool
    Messages.ai("It is #{Messages.content(messages.last)}")
  else
    Messages.ai("", tool_calls: [{ id: "call_1", name: "weather", args: { city: "Curitiba" } }])
  end
end

agent = LangGraph::Prebuilt.create_react_agent(model, [weather], prompt: "Be concise.")
agent.invoke({ messages: [Messages.human("Weather in Curitiba?")] })
```

- Messages are plain Hashes with Symbol keys (`role:`, `content:`, `tool_calls:`,
  `tool_call_id:`, `name:`); `Messages` provides `human`, `ai`, `system`, `tool`,
  `role`, `content`, `tool_calls`, `last_message`.
- Tools can be `{ name:, description:, func: }` hashes, callables with a `#name`
  method, or objects responding to `name`/`call`. Tool arguments are passed as
  keyword arguments when the callable declares them, otherwise as a single Hash.
- `ToolNode.new(tools, handle_tool_errors: true)`, `LangGraph::Prebuilt.tools_condition`,
  `ValidationNode`, `MessagesState` and `add_messages` are available.
- `create_react_agent` supports static and dynamic models, `prompt:` (String, Hash or
  callable), `pre_model_hook:`/`post_model_hook:`, `response_format:`, `state_schema:`,
  `checkpointer:`, `store:`, `interrupt_before:`/`interrupt_after:`, `debug:` and `name:`.
  No LangChain dependency is required. See `examples/react_agent.rb`.

### Ruby SDK (LangGraph Server)

```ruby
require "langgraph/sdk"

client = LangGraph::SDK::Client.new(url: "http://localhost:8123", api_key: ENV["LANGSMITH_API_KEY"])

assistant = client.assistants.create(graph_id: "agent")
thread = client.threads.create
result = client.runs.wait(thread["thread_id"], assistant["assistant_id"],
                          input: { messages: [{ role: "user", content: "hi" }] })

client.runs.stream(thread["thread_id"], assistant["assistant_id"], input: { ... }) do |event|
  p [event[:event], event[:data]]
end
```

Resources: `client.assistants`, `client.threads`, `client.runs`, `client.crons`,
`client.store`. Streaming uses an SSE decoder and returns an `Enumerator` when no
block is given. A custom transport (`LangGraph::SDK::Transport::Base`) can be injected
for testing or proxies. See `docs/sdk.md`.

### Runtime context, store and cache

```ruby
store = LangGraph::Store::InMemoryStore.new      # or SqliteStore
store.put(["memories", "user-1"], "profile", { "name" => "Ada" })

graph = builder.compile(store: store, cache: LangGraph::Cache::InMemoryCache.new)
graph.invoke(input, config, context: { user_id: "user-1" })
```

Use `runtime.context`, `runtime.store` (or `get_store`) inside nodes;
`cache_policy: LangGraph::CachePolicy.new(ttl: 60)` on a node caches its output by
input. `graph.clear_cache` or `clear_cache([:node])` clears entries.

### Retries and error handlers

```ruby
builder.add_node(
  :fetch,
  retry_policy: LangGraph::RetryPolicy.new(max_attempts: 3, initial_interval: 0.5, jitter: true),
  error_handler: ->(state, error:) { LangGraph::Command.new(update: { status: error.message }, goto: :fallback) }
) { |state| call_flaky_api(state) }
```

By default, retries apply to network/unexpected errors, not common programming errors
(`ArgumentError`, `TypeError`, `RuntimeError`, ...), matching upstream `default_retry_on`.
Customize with `retry_on: ->(error) { ... }` or a class / array of classes.

### Subgraphs

Pass a compiled graph as a node, or call `subgraph.invoke(input)` inside a node — in
both cases the subgraph inherits the parent's checkpointer, namespace and streaming
sink, and interrupts bubble up to the root graph:

```ruby
child = child_builder.compile(checkpointer: true)  # or nil to inherit, false to disable
builder.add_node(:child, child)
```

`get_state(config, subgraphs: true)` returns subgraph snapshots on task states; state
can be read/updated for a subgraph via its `checkpoint_ns`.

## Differences from Python

- **Symbol keys and Symbols for names**: state, config, metadata and stream payloads
  use Symbols (`:configurable`, `:__interrupt__`, node names like `:agent`). Strings are
  accepted on input and normalized.
- **`END` constant**: Ruby's `END` keyword prevents a normal constant assignment, so
  `LangGraph::END` is defined with `const_set`. Always write `LangGraph::END`.
- **Callables instead of Runnables/Pydantic**: no LangChain core dependency. State
  schemas are `LangGraph::State` subclasses instead of `TypedDict`/Pydantic models.
- **Sync-first**: there are no `ainvoke`/`astream` variants; streaming uses Ruby
  `Enumerator`s/yield.
- **IDs**: task ids and interrupt ids use deterministic SHA-256 based 128-bit digests
  instead of xxh3. They are internal and stable within this implementation.
- **Simplifications**: `DeltaChannel` always snapshots its full value; the
  `messages`/`tools` stream modes, transcript channels, remote graphs, Postgres saver,
  CLI, and checkpoint-conformance suite are not ported.

## Development

```bash
make test                 # full Minitest suite
TEST=test/graph_test.rb make test
make lint                 # syntax check all Ruby files
```

Layout:

- `lib/langgraph/` — core runtime (channels, graphs, pregel, checkpoint, store, cache,
  functional, prebuilt, sdk)
- `test/` — Minitest suite
- `examples/` — runnable examples (`state_graph.rb`, `human_in_the_loop.rb`,
  `functional_api.rb`, `streaming.rb`, `react_agent.rb`, `sdk_client.rb`)
- `docs/` — architecture notes and SDK guide

## Acknowledgements

This is an independent Ruby port of [LangGraph](https://github.com/langchain-ai/langgraph)
(MIT), inspired by [Pregel](https://research.google/pubs/pub37252/) and
[Apache Beam](https://beam.apache.org/); its public interface draws inspiration from
[NetworkX](https://networkx.org/documentation/latest/).
