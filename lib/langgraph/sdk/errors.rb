# frozen_string_literal: true

require "json"

module LangGraph
  module SDK
    # Base class for all SDK errors.
    class Error < StandardError; end

    # Raised for transport-level failures, such as an unexpected content type
    # while opening an SSE stream.
    class TransportError < Error; end

    # Raised when the LangGraph Server responds with an HTTP error status.
    class APIError < Error
      attr_reader :status, :body

      def initialize(status: nil, body: nil, message: nil)
        @status = status
        @body = body
        super(message || self.class.build_message(status, body))
      end

      def self.build_message(status, body)
        detail = extract_detail(body)
        base = status ? "HTTP #{status}" : "API error"
        detail && !detail.empty? ? "#{base}: #{detail}" : base
      end

      def self.extract_detail(body)
        case body
        when Hash
          detail = body[:detail] || body["detail"] ||
                   body[:message] || body["message"] ||
                   body[:error] || body["error"]
          case detail
          when String then detail
          when Hash, Array then JSON.generate(detail)
          when nil then nil
          else detail.to_s
          end
        when String
          body.empty? ? nil : body
        end
      end
    end
  end
end
