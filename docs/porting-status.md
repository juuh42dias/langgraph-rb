# Porting status

This repository was created from the upstream Python LangGraph monorepo and
rewritten as a Ruby gem. This page records what was ported, how it maps to the
upstream layout, and what is intentionally not included.

## Upstream layout → Ruby port

| Upstream package (`libs/...`) | Ruby port | Location |
| --- | --- | --- |
| `langgraph` (core runtime) | ✅ ported (sync runtime) | `lib/langgraph/` |
| `checkpoint` (base + `InMemorySaver`, `InMemoryStore`, `InMemoryCache`) | ✅ ported | `lib/langgraph/checkpoint/base.rb`, `memory.rb`, `lib/langgraph/store.rb`, `cache.rb` |
| `checkpoint-sqlite` (`SqliteSaver`, `SqliteStore`) | ✅ ported (sync) | `lib/langgraph/checkpoint/sqlite.rb`, `store/sqlite.rb` |
| `checkpoint-postgres` (`PostgresSaver`) | ✅ ported (sync, snapshot-style storage) | `lib/langgraph/checkpoint/postgres.rb` |
| `prebuilt` (`create_react_agent`, `ToolNode`, `tools_condition`, `ValidationNode`) | ✅ ported with a Ruby-native duck-typed model/tool protocol | `lib/langgraph/prebuilt/` |
| `sdk-py` (REST + SSE client) | ✅ ported (sync REST client, streaming SSE decoder) | `lib/langgraph/sdk/` |
| `cli` (`langgraph_cli`) | ❌ not ported | — |
| `checkpoint-conformance` | ❌ not ported as a separate package; equivalent shared Minitest contract lives in `test/checkpoint_test.rb` | `test/` |
| `sdk-js` | n/a (placeholder only upstream) | — |
| `examples/*.ipynb` (35 notebooks) | replaced with runnable Ruby scripts | `examples/` |
| `docs/` | replaced with Ruby docs | `docs/architecture.md`, `docs/sdk.md`, `docs/porting-status.md` |

## Core `langgraph` module mapping

Ported with equivalent semantics:

- `constants.py`, `errors.py`, `types.py`, `runtime.py`, `config.py`, `version.py`
- `channels/` — all channels: `LastValue`, `LastValueAfterFinish`, `AnyValue`,
  `EphemeralValue`, `UntrackedValue`, `Topic`, `BinaryOperatorAggregate` (with
  `Overwrite` support), `NamedBarrierValue`, `NamedBarrierValueAfterFinish`,
  `DeltaChannel` (snapshot-backed).
- `graph/state.py` — `StateGraph`, `CompiledStateGraph`, `add_node`, `add_edge`
  (single, fan-out, fan-in joins, deferred nodes), `add_conditional_edges`,
  `add_sequence`, entry/finish points, input/output/state schemas, error handlers,
  retries, timeouts (API parity), destinations.
- `pregel/` — task planning, `Send` push tasks, `Command` (update/goto/resume,
  `Command.PARENT`), `apply_writes`, task status reading, scratchpad/interrupt
  bookkeeping, checkpoints (`create_checkpoint`, `channels_from_checkpoint`),
  runner/commit, retries, cache matching, error handler routing, loop
  (tick/after_tick/exit, durability modes, drain via `RunControl`),
  `invoke`/`stream` (v1 + v2 parts), `get_state` (+ `subgraphs: true`),
  `get_state_history`, `update_state`/`bulk_update_state`, `get_graph`
  (`draw_mermaid`, `draw_ascii`, `to_json`).
- `func/` — functional API: `entrypoint`, `task`, futures, `previous`,
  `final`, task cache/retry, interrupts.
- `managed/` — `is_last_step`, `remaining_steps`.
- `_internal/` — config merge/patch helpers, scratchpad, retry default logic,
  field/schema helpers (replaced by Ruby `LangGraph::State` DSL).
- `channels/transcript.py`, `pregel/_messages.py`, `pregel/_remote_run_stream.py`,
  `pregel/remote.py`, `stream/` (v3 event streaming transformers) — **not ported**:
  they depend on LangChain message/callback infrastructure, server internals, or a
  deprecated event protocol. Consequently `stream_mode: "messages"` / `"tools"`,
  `stream_events`, and `RemoteGraph` are not available.
- Async APIs (`ainvoke`, `astream`, `aget_state`, ...) — **not ported**; the Ruby
  runtime is synchronous. `Async*` class names on checkpointers are aliases of the
  sync classes.
- `DeltaChannel` sparse delta storage / ancestor replay / transcript channel /
  snapshot-bump bookkeeping — simplified: the channel stores full snapshots with
  reducer semantics, and checkpoints store full channel values.
- Pydantic/dataclass schema coercion, JSON-schema generation (`get_*_jsonschema`),
  msgpack strict allowlists, encrypted serde — **not ported**; Ruby state schemas are
  `LangGraph::State` classes producing plain Symbol-keyed hashes.
- `step_timeout`/`NodeTimeoutError` runtime support for sync nodes — upstream itself
  does not support timeouts for sync nodes; Ruby runs sync-only, so timeout options
  are accepted for API parity but not enforced.
- Deterministic IDs (task IDs, interrupt IDs) use SHA-256 based 128-bit hex digests
  instead of xxh3; values differ from Python but are stable within this runtime.
- `get_state_history` / `update_state` / time-travel replay and forks are supported;
  the most obscure replay edge cases around `DeltaChannel` and transcript forks do
  not apply given the simplified channel storage.

## SDK port notes

- The Ruby SDK is a synchronous REST client (`net/http`) with an SSE streaming
  decoder; every resource method also accepts `headers:`/`params:` overrides.
- Endpoints and payload shapes were verified against `libs/sdk-py/langgraph_sdk/_async/`
  (e.g. `threads.get_state` checkpoint variants, `assistants.get_subgraphs` namespace
  path, `threads.copy`, `runs.join`, `crons.create` payload, store item endpoints).
- Not ported from the Python SDK: the async client, WebSocket / `threads.stream` (v3),
  in-process/ASGI transport, SSE reconnection via `Location`/`Last-Event-ID`,
  `runs.create_batch` / `runs.cancel_many`, typed error subclasses, and the
  `auth` / `encryption` helper packages.

## Prebuilt port notes

- Without LangChain, messages are Symbol-keyed Hashes and models/tools follow a
  duck-typed protocol (callables or objects with `#invoke`/`#call`).
- `ToolNode` executes tool calls sequentially (it does not use `Send` per tool call);
  `version:` is accepted for parity but uses the v1 behavior, and `wrap_tool_call` /
  multi-`ToolMessage` returns are not implemented. Tool dependency injection is based
  on declared keyword parameter names (`runtime:`, `config:`, `store:`, `state:`,
  `writer:`, `previous:`).
- `response_format:` accepts a callable parser/validator or a simple schema Hash; there
  is no provider-native structured output integration. Hooks run inline in the agent
  node. `state_schema:` must be a `LangGraph::State` subclass with a `messages` field
  (or the custom `messages_key`), which is wrapped with `add_messages` when needed.
- `langgraph/prebuilt/interrupt.py` contained only deprecated TypedDicts and was not
  ported.

## Tests

The Minitest suite (under `test/`) ports behaviours exercised by upstream tests:
channels, state schemas, graph construction/validation, routing, joins, Command,
Send, subgraphs (including manual invocation, `checkpointer: true`, `Command.PARENT`,
interrupts and streaming), interrupts (dynamic, multiple, resume maps, parallel,
static), checkpointers (shared contract run against `InMemorySaver`, `SqliteSaver`
and `PostgresSaver`), state history/update/fork, durability, streaming modes and v2
parts, functional API, store/cache, prebuilt agents and the SDK.
