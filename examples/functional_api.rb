# frozen_string_literal: true

# Functional API example: entrypoint, tasks, previous value and interrupts.
# Run with: ruby -Ilib examples/functional_api.rb

require "langgraph"

fetch_price = LangGraph.task(:fetch_price) do |item|
  { "apple" => 3, "banana" => 1, "cherry" => 8 }.fetch(item)
end

format_total = LangGraph.task(:format_total) do |subtotal, tax|
  format("$%.2f", subtotal * (1 + tax))
end

checkout = LangGraph.entrypoint(checkpointer: LangGraph::Checkpoint::InMemorySaver.new) do |order, previous: nil|
  futures = order[:items].map { |item| fetch_price.call(item) }
  subtotal = futures.sum(&:result)
  total = subtotal + (previous || 0)
  formatted = format_total.call(total, order.fetch(:tax, 0.1)).result
  LangGraph::Functional.final(value: formatted, save: total)
end

config = { configurable: { thread_id: "cart-1" } }
puts checkout.invoke({ items: %w[apple banana], tax: 0.1 }, config)  # $4.40
puts checkout.invoke({ items: %w[cherry], tax: 0.1 }, config)        # $16.50 (uses previous saved total 4)
