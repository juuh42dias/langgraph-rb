# frozen_string_literal: true

$LOAD_PATH.unshift File.expand_path("../lib", __dir__)

require "minitest/autorun"
require "langgraph"

module TestHelpers
  # Build a state class with simple defaults for tests.
  def build_state(fields = {})
    LangGraph::State.build do
      fields.each do |name, opts|
        if opts.is_a?(Hash)
          field name, **opts
        else
          field name, default: opts
        end
      end
    end
  end

  # Build a single-node graph that returns the given state update.
  def simple_graph(state_class = LangGraph::State.build { field :x, default: 0 }, &block)
    builder = LangGraph::StateGraph.new(state_class)
    builder.add_node(:node, &block)
    builder.add_edge(LangGraph::START, :node)
    builder.add_edge(:node, LangGraph::END)
    builder.compile
  end

  def thread_config(thread_id = "thread-1")
    { configurable: { thread_id: thread_id } }
  end
end

class Minitest::Test
  include TestHelpers
end
