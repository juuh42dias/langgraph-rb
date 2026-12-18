# Architecture

`langgraph-rb` is a Ruby port of [LangGraph](https://github.com/langchain-ai/langgraph).
It keeps the upstream runtime model while adapting the public surface to Ruby
(no Pydantic, no LangChain core, sync-first).

## Runtime model

Graphs execute in **supersteps** (Bulk Synchronous Parallel / Pregel style):

1. `StateGraph#compile` builds a `CompiledStateGraph < Pregel`.
   - Every state field becomes a **channel** (e.g. `LastValue`, `BinaryOperatorAggregate`
     for reducers, `EphemeralValue` for routing channels, `NamedBarrierValue` for joins).
   - Every node becomes a `PregelNode`: it reads a set of channels, is triggered by a
     set of channels, runs its bound callable, then runs its **writers**
     (`ChannelWrite` for state updates / `Command` / `Send`, `BranchRunner` for
     conditional edges, plus edge writers).
2. `Pregel#stream` creates a `PregelLoop` (in `lib/langgraph/pregel/loop.rb`), which:
   - loads the latest checkpoint for `(thread_id, checkpoint_ns)`, restores live channels
     and managed values, and applies input / `Command` / resume state;
   - on each `tick`, plans tasks with `Algo.prepare_next_tasks` (PULL tasks from
     triggers, PUSH tasks from `Send` packets in the `TASKS` channel, and the first
     run of the functional API's PULL/PUSH tasks);
   - executes runnable tasks through `PregelRunner` + `Retry.run_with_retry`, writing
     task outputs into the task's write buffer;
   - on `after_tick`, applies all writes with `Algo.apply_writes` (updating channel
     versions, consuming channels, bumping versions, calling `finish` on final steps),
     emits stream events and persists a new checkpoint.
3. Interrupts use a `GraphInterrupt` exception that bubbles up to the root loop.
   `LangGraph.interrupt(value)` is powered by a per-task scratchpad (`PregelScratchpad`)
   holding the resume list, null-resume lookup and counters. A resume is supplied with
   `LangGraph::Command.new(resume: ...)`.

## Files

| Area | Location |
| --- | --- |
| Channels | `lib/langgraph/channels/` |
| State schema DSL | `lib/langgraph/state.rb` |
| Graph builder + compiled graph | `lib/langgraph/graph/state_graph.rb` |
| Pregel runtime | `lib/langgraph/pregel/` (`algo.rb`, `loop.rb`, `runner.rb`, `retry.rb`, `main.rb`, `node.rb`, `write.rb`, `io.rb`, `checkpoint.rb`, `debug.rb`, `task_status.rb`) |
| Types (`Send`, `Command`, `Interrupt`, `StateSnapshot`, policies) | `lib/langgraph/types.rb` |
| Runtime / context injection | `lib/langgraph/runtime.rb`, `lib/langgraph/config.rb`, `lib/langgraph/pregel/context.rb` |
| Checkpointers | `lib/langgraph/checkpoint/` (`base.rb`, `memory.rb`, `sqlite.rb`, `postgres.rb`) |
| Stores / cache | `lib/langgraph/store.rb`, `lib/langgraph/store/sqlite.rb`, `lib/langgraph/cache.rb` |
| Functional API | `lib/langgraph/functional.rb` |
| Prebuilt agents | `lib/langgraph/prebuilt/` |
| Server SDK | `lib/langgraph/sdk/` |

## Conventions

- Internal hashes use **Symbol keys**: state values, channel names, node names, config
  (`{ configurable: { thread_id: "1" } }`), metadata, stream payloads.
- Node names are Symbols (`:agent`); input strings are accepted and normalized.
- `LangGraph::START` is `:__start__` and `LangGraph::END` is `:__end__` (the `END`
  keyword in Ruby prevents defining a constant named `END` normally, so it is set with
  `const_set(:END, ...)`; always reference it as `LangGraph::END`).
- Callables can be any object responding to `#call` (lambdas, procs, methods, callable
  objects). Dependency injection inspects `.parameters`:
  - first positional argument → node input (state),
  - second positional argument → `Runtime`,
  - keyword arguments are injected when declared: `config:`, `runtime:`, `writer:`
    (alias `stream_writer:`), `store:`, `heartbeat:`, `previous:`, and `error:`
    (`NodeError` for error handlers). A callable with `**kwargs` receives all of them.
- Task ids and interrupt ids are deterministic 128-bit hex digests derived with
  SHA-256 (upstream Python uses xxh3). The algorithm is internal; ids are stable within
  this implementation.
- `DeltaChannel` is provided for API parity but always stores its value as a full
  snapshot in checkpoints (no sparse delta storage / ancestor replay).
- The runtime is synchronous. `durability: "sync"` and `"async"` behave the same;
  `"exit"` persists only the final checkpoint and pending writes on loop exit.
- Checkpointers are duck-typed against `LangGraph::Checkpoint::BaseCheckpointSaver`
  (`get_tuple`, `list`, `put`, `put_writes`, `delete_thread`, `get_next_version`).

## Streaming pipeline

`Pregel#stream` wraps the loop's raw emit callback in an `OutputFormatter`:

- Loop events are `(namespace, mode, payload)` where mode is one of `values`,
  `updates`, `custom`, `checkpoints`, `tasks`, `debug`.
- Single mode in v1 yields payloads directly; multiple modes yield `[mode, payload]`;
  `subgraphs: true` yields `[namespace, payload]` or `[namespace, mode, payload]`.
- `version: "v2"` yields `{ type:, ns:, data:, interrupts: }` hashes.
- Custom data uses the stream writer injected in nodes (`writer:` keyword or
  `LangGraph.get_stream_writer`), stored in the run's `Runtime`.
- When `subgraphs: true`, nested compiled graphs inherit the parent's stream sink via
  `CONFIG_KEY_STREAM` so their events bubble to the root stream. Subgraphs invoked
  manually inside a node inherit the full parent task config through the fiber-local
  `LangGraph::Context` stack (equivalent to Python's config contextvar).
