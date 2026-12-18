# frozen_string_literal: true

# Basic StateGraph example: a small workflow with reducers, conditional edges
# and a loop. Run with: ruby -Ilib examples/state_graph.rb

require "langgraph"

class ResearchState < LangGraph::State
  field :question, default: ""
  field :notes, reducer: :+, default: -> { [] }
  field :answer
  field :iterations, default: 0
end

builder = LangGraph::StateGraph.new(ResearchState)

builder.add_node(:plan) do |state|
  { notes: ["plan for: #{state[:question]}"] }
end

builder.add_node(:research) do |state|
  { notes: state[:question].split.map { |word| "fact:#{word}" }, iterations: state[:iterations] + 1 }
end

builder.add_node(:synthesize) do |state|
  { answer: "#{state[:question]} => #{state[:notes].size} notes collected" }
end

builder.add_edge(LangGraph::START, :plan)
builder.add_edge(:plan, :research)
builder.add_conditional_edges(
  :research,
  ->(state) { state[:iterations] < 2 ? :research : :synthesize },
  { research: :research, synthesize: :synthesize }
)
builder.add_edge(:synthesize, LangGraph::END)

graph = builder.compile
result = graph.invoke({ question: "why is the sky blue" })
pp result

puts "\nStreaming updates:"
graph.stream({ question: "why is the sky blue" }, stream_mode: "updates") do |chunk|
  puts "  #{chunk.inspect}"
end
