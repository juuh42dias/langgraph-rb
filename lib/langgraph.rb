# frozen_string_literal: true

require_relative "langgraph/version"
require_relative "langgraph/constants"
require_relative "langgraph/errors"
require_relative "langgraph/types"
require_relative "langgraph/runtime"
require_relative "langgraph/config"
require_relative "langgraph/managed"
require_relative "langgraph/channels"
require_relative "langgraph/state"
require_relative "langgraph/store"
require_relative "langgraph/store/sqlite"
require_relative "langgraph/cache"
require_relative "langgraph/checkpoint/base"
require_relative "langgraph/checkpoint/memory"
require_relative "langgraph/checkpoint/sqlite"
require_relative "langgraph/checkpoint/postgres"
require_relative "langgraph/pregel/context"
require_relative "langgraph/pregel/scratchpad"
require_relative "langgraph/pregel/write"
require_relative "langgraph/pregel/io"
require_relative "langgraph/pregel/task_status"
require_relative "langgraph/pregel/checkpoint"
require_relative "langgraph/pregel/debug"
require_relative "langgraph/pregel/retry"
require_relative "langgraph/pregel/node"
require_relative "langgraph/pregel/algo"
require_relative "langgraph/pregel/runner"
require_relative "langgraph/pregel/loop"
require_relative "langgraph/pregel/main"
require_relative "langgraph/graph/graph"
require_relative "langgraph/graph/state_graph"
require_relative "langgraph/functional"

module LangGraph
  # Interrupt the graph from inside a node and return the resume value once
  # the node is re-executed with a `Command(resume: ...)`.
  def self.interrupt(value, response_schema: nil)
    conf = get_config[Constants::CONF]
    scratchpad = conf[Constants::CONFIG_KEY_SCRATCHPAD]
    raise RuntimeError, "interrupt() can only be called from inside a task" if scratchpad.nil?

    idx = scratchpad.interrupt_counter.call
    if scratchpad.resume && !scratchpad.resume.empty? && idx < scratchpad.resume.size
      v = scratchpad.resume[idx]
      conf[Constants::CONFIG_KEY_SEND].call([[Constants::RESUME, scratchpad.resume[0..idx]]])
      return v
    end
    v = scratchpad.get_null_resume(true)
    unless v.nil?
      if scratchpad.resume.size != idx
        raise "Resume value mismatch: have #{scratchpad.resume.size}, expected #{idx}"
      end

      scratchpad.resume << v
      conf[Constants::CONFIG_KEY_SEND].call([[Constants::RESUME, scratchpad.resume.dup]])
      return v
    end
    ns = conf[Constants::CONFIG_KEY_CHECKPOINT_NS].to_s
    raise GraphInterrupt.new([
      Interrupt.new(
        value: value,
        id: LangGraph.interrupt_id(ns, scratchpad.resume.size),
        response_schema: response_schema
      )
    ])
  end
end
