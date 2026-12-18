# frozen_string_literal: true

# Minimal deterministic ReAct agent example (no network, no API keys).
#
# Run with:
#   ruby -Ilib examples/react_agent.rb
#
# A model is any callable taking the messages array and returning an assistant
# message Hash (see LangGraph::Prebuilt::Messages), a String, or a message-like
# object. Tools are Hashes `{ name:, description:, func: }` or callables with a
# `#name` method.

require "langgraph/prebuilt"

Messages = LangGraph::Prebuilt::Messages

tools = [
  {
    name: "add",
    description: "Add two integers",
    func: ->(a:, b:) { a + b }
  },
  {
    name: "weather",
    description: "Get the current weather for a city",
    func: ->(args) { args[:city] == "Paris" ? "Sunny, 22C" : "Cloudy, 15C" }
  }
]

# Deterministic fake model: first call requests tools, second call summarizes.
model = lambda do |messages|
  tool_results = messages.select { |m| Messages.role(m) == :tool }
  if tool_results.empty?
    Messages.ai("", tool_calls: [
                  { id: "call_1", name: "add", args: { a: 2, b: 3 } },
                  { id: "call_2", name: "weather", args: { city: "Paris" } }
                ])
  else
    summary = tool_results.map { |m| "#{m[:name]}=#{m[:content]}" }.join(", ")
    Messages.ai("Final answer: #{summary}.")
  end
end

agent = LangGraph::Prebuilt.create_react_agent(
  model,
  tools,
  prompt: "You are a concise assistant. Use tools when helpful."
)

result = agent.invoke({
  messages: [Messages.human("What is 2 + 3, and what is the weather in Paris?")]
})

puts "Conversation:"
result[:messages].each do |message|
  role = Messages.role(message)
  case role
  when :assistant
    calls = Messages.tool_calls(message)
    if calls.empty?
      puts "  assistant: #{Messages.content(message)}"
    else
      call_list = calls.map { |c| "#{c[:name]}(#{c[:args]})" }.join(", ")
      puts "  assistant -> tool calls: #{call_list}"
    end
  when :tool
    puts "  tool [#{message[:name]}]: #{Messages.content(message)}"
  else
    puts "  #{role}: #{Messages.content(message)}"
  end
end

final = result[:messages].reverse.find { |m| Messages.role(m) == :assistant && Messages.tool_calls(m).empty? }
puts "Output: #{Messages.content(final)}"
