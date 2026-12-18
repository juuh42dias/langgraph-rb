# frozen_string_literal: true

require_relative "messages"

module LangGraph
  module Prebuilt
    # Reducer compatible with `add_messages`; suitable for custom state schemas.
    MESSAGES_REDUCER = lambda do |left, right|
      LangGraph::Prebuilt.add_messages(left, right)
    end

    # Default agent state schema: a `messages` list reduced with `add_messages`.
    class MessagesState < LangGraph::State
      field :messages, reducer: MESSAGES_REDUCER, default: -> { [] }
    end

    # Merge new messages into an existing message list.
    #
    # - `new_messages` may be a single message or an Array of messages.
    # - A message with an `:id` matching an existing message replaces that
    #   message in place; otherwise the message is appended.
    # - Returns a new Array (the inputs are not mutated).
    def self.add_messages(existing, new_messages)
      merged = normalize_messages(existing)
      incoming = normalize_messages(new_messages)

      index_by_id = {}
      merged.each_with_index do |message, idx|
        message_id = Messages.id(message)
        index_by_id[message_id] = idx unless message_id.nil?
      end

      incoming.each do |message|
        message_id = Messages.id(message)
        if !message_id.nil? && index_by_id.key?(message_id)
          merged[index_by_id[message_id]] = message
        else
          merged << message
          index_by_id[message_id] = merged.length - 1 unless message_id.nil?
        end
      end
      merged
    end

    # @api private
    def self.normalize_messages(value)
      list =
        if value.nil?
          []
        elsif value.is_a?(Array)
          value
        else
          [value]
        end
      list.map { |message| normalize_message(message) }
    end

    # @api private
    def self.normalize_message(message)
      return Messages.human(message) if message.is_a?(String)

      normalized = Messages.normalize(message)
      if normalized.nil? || normalized.empty?
        raise ArgumentError, "Invalid message: #{message.inspect}"
      end

      normalized[:role] ||= :user
      normalized
    end
  end
end
