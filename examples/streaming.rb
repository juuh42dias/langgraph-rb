# frozen_string_literal: true

# Streaming example: custom writer, values/updates/checkpoints/tasks modes,
# multiple modes at once and v2 stream parts.
# Run with: ruby -Ilib examples/streaming.rb

require "langgraph"

class WorkState < LangGraph::State
  field :value, default: 0
  field :steps, reducer: :+, default: -> { [] }
end

builder = LangGraph::StateGraph.new(WorkState)
builder.add_node(:double) do |state, writer:|
  writer.call({ stage: "double", value: state[:value] })
  { value: state[:value] * 2, steps: ["double"] }
end
builder.add_node(:increment) do |state|
  { value: state[:value] + 1, steps: ["increment"] }
end
builder.add_edge(LangGraph::START, :double)
builder.add_edge(:double, :increment)
builder.add_edge(:increment, LangGraph::END)

saver = LangGraph::Checkpoint::InMemorySaver.new
graph = builder.compile(checkpointer: saver)
config = { configurable: { thread_id: "stream-demo" } }

puts "== values =="
graph.stream({ value: 5 }, config, stream_mode: "values") { |chunk| p chunk }

puts "== multiple modes =="
graph.stream({ value: 5 }, { configurable: { thread_id: "s2" } }, stream_mode: %i[custom updates]) do |mode, payload|
  puts "#{mode}: #{payload.inspect}"
end

puts "== v2 parts =="
graph.stream({ value: 1 }, { configurable: { thread_id: "s3" } }, stream_mode: "updates", version: "v2") do |part|
  p part
end
