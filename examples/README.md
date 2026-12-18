# Examples

Runnable Ruby examples using the `langgraph` gem. Run any of them from the
repository root with `ruby -Ilib examples/<file>.rb` (no external services or
API keys required):

| File | What it shows |
| --- | --- |
| `state_graph.rb` | `StateGraph`, state schema with reducers, conditional edges, loops and streaming updates |
| `human_in_the_loop.rb` | `LangGraph.interrupt`, checkpointing with `InMemorySaver`, resuming with `Command(resume: ...)`, state history |
| `functional_api.rb` | `LangGraph.entrypoint`, `LangGraph.task`, `previous`, `Functional.final`, task caching/retries |
| `streaming.rb` | `values`, `updates`, `custom` writers, multiple stream modes and `version: "v2"` stream parts |
| `subgraph.rb` | Subgraph as a node, `checkpointer: true`, shared checkpoint namespaces |
| `react_agent.rb` | `LangGraph::Prebuilt.create_react_agent` with tools, a fake deterministic model and a tool-calling loop |
| `sdk_client.rb` | `LangGraph::SDK::Client` for the LangGraph Server REST API (assistants, threads, runs, streaming) |
