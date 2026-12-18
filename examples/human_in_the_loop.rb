# frozen_string_literal: true

# Human-in-the-loop example using interrupts, checkpointing and Command.
# Run with: ruby -Ilib examples/human_in_the_loop.rb

require "langgraph"

class ApprovalState < LangGraph::State
  field :request, default: ""
  field :approved, default: false
  field :reviewer_note
  field :audit, reducer: :+, default: -> { [] }
end

builder = LangGraph::StateGraph.new(ApprovalState)
builder.add_node(:submit) do |state|
  { audit: ["submitted: #{state[:request]}"] }
end
builder.add_node(:human_review) do |state|
  decision = LangGraph.interrupt({ question: "Approve #{state[:request]}?", type: :approval })
  { approved: decision[:approved], reviewer_note: decision[:note], audit: ["reviewed"] }
end
builder.add_node(:execute) do |state|
  { audit: [state[:approved] ? "executed" : "rejected"] }
end

builder.add_edge(LangGraph::START, :submit)
builder.add_edge(:submit, :human_review)
builder.add_edge(:human_review, :execute)
builder.add_edge(:execute, LangGraph::END)

saver = LangGraph::Checkpoint::InMemorySaver.new
graph = builder.compile(checkpointer: saver)
config = { configurable: { thread_id: "approval-1" } }

paused = graph.invoke({ request: "deploy v2" }, config)
puts "Paused with: #{paused[:__interrupt__].first.value.inspect}"
puts "Next nodes:  #{graph.get_state(config).next.inspect}"

resumed = graph.invoke(
  LangGraph::Command.new(resume: { approved: true, note: "looks good" }),
  config
)
puts "Final state: #{resumed.inspect}"
puts "History length: #{graph.get_state_history(config).size}"
