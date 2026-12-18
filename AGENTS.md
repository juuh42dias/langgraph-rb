# AGENTS Instructions

This repository is the Ruby port of LangGraph: a single gem (`langgraph`) that
lives at the repository root.

Before creating a pull request, run from the repository root:

- `make format` – run code formatters (currently a no-op check)
- `make lint` – syntax-check every Ruby file
- `make test` – run the full Minitest suite

To run a single test file:

```txt
TEST=test/graph_test.rb make test
```

You can also run any test file directly with `ruby -Ilib:test test/<file>_test.rb`.

## Direction: LangGraph is a runtime

LangGraph is a low-level runtime for agents and workflows: graph execution,
checkpointing, streaming, and interrupt/resume. Correctness and stability come
first. When porting behavior from the upstream Python implementation, prefer
runtime correctness, reliability, simplicity and parity of semantics over
adding new convenience APIs.

- One way to do each thing. Avoid aliases, overloads, extra accepted types and
  implicit defaults unless they exist in the upstream public API.
- Behavior should stay faithful to the upstream Python semantics. If a feature
  cannot be ported faithfully (e.g. async-only behavior, LangChain message
  streaming), document the limitation in `README.md` instead of faking it.
- Tests belong under `test/` (Minitest, `*_test.rb`). Every behavior change
  needs a test.
- Use `# frozen_string_literal: true`, 2-space indentation, keyword arguments,
  and Symbol keys for internal hashes (state, config, channels, node names).

## Layout

- `lib/langgraph.rb` – main entry point (requires the whole runtime).
- `lib/langgraph/channels/` – channel implementations (LastValue, Topic,
  BinaryOperatorAggregate, EphemeralValue, ...).
- `lib/langgraph/graph/` – `StateGraph`, `CompiledStateGraph`, drawable `Graph`.
- `lib/langgraph/pregel/` – Pregel runtime: task planning (`algo.rb`),
  loop, runner, retries, streaming output, main `Pregel` class.
- `lib/langgraph/checkpoint/` – checkpointer base, `InMemorySaver`,
  `SqliteSaver`.
- `lib/langgraph/store*.rb`, `lib/langgraph/cache.rb` – long-term memory stores
  and node result cache.
- `lib/langgraph/functional.rb` – functional API (`LangGraph.entrypoint`,
  `LangGraph.task`).
- `lib/langgraph/prebuilt/` – `create_react_agent`, `ToolNode`,
  `tools_condition` (duck-typed models/messages, no LangChain dependency).
- `lib/langgraph/sdk/` – Ruby client for the LangGraph Server REST API.
- `test/` – Minitest suite. `examples/` – runnable Ruby examples.

## Libraries

All components ship inside the single `langgraph` gem:

- **langgraph** – core runtime (channels, graphs, Pregel, functional API).
- **checkpoint** – checkpointer interface + `InMemorySaver`.
- **checkpoint-sqlite** – `SqliteSaver` and `SqliteStore` (optional `sqlite3` gem).
- **prebuilt** – high-level ReAct agent helpers.
- **sdk** – REST/SSE client for LangGraph Server.

Changes to the core runtime may impact all of the above.

- Do NOT use Sphinx-style double backtick formatting in docstrings and comments.
  Use single backticks for inline code references.
