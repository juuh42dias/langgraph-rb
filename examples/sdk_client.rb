#!/usr/bin/env ruby
# frozen_string_literal: true

# Minimal example of using the LangGraph Ruby SDK against a LangGraph Server.
#
#   LANGGRAPH_URL=http://localhost:8123 LANGSMITH_API_KEY=... ruby examples/sdk_client.rb

$LOAD_PATH.unshift File.expand_path("../lib", __dir__)
require "langgraph/sdk"

client = LangGraph::SDK::Client.new(
  url: ENV.fetch("LANGGRAPH_URL", "http://localhost:8123"),
  api_key: ENV["LANGSMITH_API_KEY"]
)

# List available assistants and pick the first one (or fall back to the graph id).
assistants = client.assistants.search(limit: 5)
if assistants.nil? || assistants.empty?
  puts "No assistants found; create one first or pass a graph id."
  exit 1
end

assistant = assistants.first
assistant_id = assistant[:assistant_id] || assistant[:graph_id]
puts "Using assistant #{assistant_id} (#{assistant[:name] || 'unnamed'})"

# Run the graph and stream events back. Passing thread_id: nil creates a
# stateless run; pass a thread id to persist state across runs.
stream = client.runs.stream(
  nil,
  assistant_id,
  input: { messages: [{ role: "user", content: "Hello from Ruby!" }] },
  stream_mode: "updates"
)

stream.each do |event|
  puts "[#{event[:event]}] #{event[:data].inspect}"
  break if event[:event] == "end" || event[:event] == "error"
end
