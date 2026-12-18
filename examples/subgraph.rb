# frozen_string_literal: true

# Subgraph example: a child graph used as a node, parent commands, shared
# checkpointing and subgraph state inspection.
# Run with: ruby -Ilib examples/subgraph.rb

require "langgraph"

class OrderState < LangGraph::State
  field :item, default: ""
  field :price, default: 0
  field :discount, default: 0
  field :total, default: 0
  field :log, reducer: :+, default: -> { [] }
end

# Child graph: computes the price of an item and applies a conditional discount.
pricing_builder = LangGraph::StateGraph.new(OrderState)
pricing_builder.add_node(:price_item) do |state|
  prices = { "book" => 20, "laptop" => 1000, "pen" => 2 }
  { price: prices.fetch(state[:item], 10), log: ["priced"] }
end
pricing_builder.add_node(:apply_discount) do |state|
  { discount: state[:price] > 100 ? 10 : 0, log: ["discounted"] }
end
pricing_builder.add_edge(LangGraph::START, :price_item)
pricing_builder.add_edge(:price_item, :apply_discount)
pricing_builder.add_edge(:apply_discount, LangGraph::END)
pricing = pricing_builder.compile(checkpointer: true)

# Parent graph: uses the pricing subgraph, then finalizes the total.
parent_builder = LangGraph::StateGraph.new(OrderState)
parent_builder.add_node(:pricing, pricing)
parent_builder.add_node(:finalize) do |state|
  percent = state[:discount] / 100.0
  { total: (state[:price] * (1 - percent)).round(2), log: ["finalized"] }
end
parent_builder.add_edge(LangGraph::START, :pricing)
parent_builder.add_edge(:pricing, :finalize)
parent_builder.add_edge(:finalize, LangGraph::END)

saver = LangGraph::Checkpoint::InMemorySaver.new
graph = parent_builder.compile(checkpointer: saver)
config = { configurable: { thread_id: "order-1" } }

pp graph.invoke({ item: "laptop" }, config)

# Subgraph checkpoints are stored under the "pricing" namespace in the shared saver.
puts "Checkpoints for thread: #{saver.list({ configurable: { thread_id: 'order-1' } }).size}"
puts "Namespaces: #{saver.list(nil).map { |t| t.config[:configurable][:checkpoint_ns] }.uniq.sort.inspect}"
