# frozen_string_literal: true

module LangGraph
  module SDK
    module Transport
      # Value object returned by `Transport::Base#request`.
      Response = Struct.new(:status, :headers, :body, keyword_init: true)

      # Abstract transport interface. Custom transports (for tests, proxies or
      # in-process adapters) subclass this and implement `#request` and
      # `#stream`.
      class Base
        # Performs an HTTP request and returns a `Response`. The response body
        # is parsed JSON with Symbol keys (or a String for non-JSON bodies).
        def request(method, path, params: nil, json: nil, data: nil, headers: nil)
          raise NotImplementedError, "#{self.class}#request must be implemented"
        end

        # Opens an SSE stream, yielding decoded event Hashes
        # (`{ event:, data:, id: }`). Returns an Enumerator when no block is
        # given.
        def stream(method, path, params: nil, json: nil, headers: nil, &block)
          raise NotImplementedError, "#{self.class}#stream must be implemented"
        end
      end
    end
  end
end
