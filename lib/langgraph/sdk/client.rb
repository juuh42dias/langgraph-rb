# frozen_string_literal: true

module LangGraph
  module SDK
    # Top-level client for the LangGraph Server REST API.
    #
    #   client = LangGraph::SDK::Client.new(url: "http://localhost:8123", api_key: "...")
    #   assistants = client.assistants.search(limit: 5)
    #   client.runs.stream(nil, "agent", input: { messages: [...] }) { |event| ... }
    class Client
      DEFAULT_URL = "http://localhost:8123"

      attr_reader :url, :timeout, :headers, :transport, :assistants, :threads, :runs, :crons, :store

      def initialize(url: DEFAULT_URL, api_key: ENV["LANGSMITH_API_KEY"], headers: {}, timeout: 30, transport: nil)
        @url = normalize_url(url)
        @timeout = timeout
        @api_key = api_key
        @custom_headers = normalize_headers(headers)
        @headers = build_default_headers
        @transport = transport || Transport::NetHttp.new(base_url: @url, timeout: @timeout)
        @assistants = Assistants.new(self)
        @threads = Threads.new(self)
        @runs = Runs.new(self)
        @crons = Crons.new(self)
        @store = Store.new(self)
      end

      # Encodes query parameters as a URL query string (without a leading `?`).
      def build_query(params)
        Utils.build_query(params)
      end

      # GET /ok
      def health(headers: nil)
        request("GET", "/ok", headers: headers)
      end

      # GET /info
      def info(headers: nil)
        request("GET", "/info", headers: headers)
      end

      # Performs a request and returns the parsed response body.
      def request(method, path, params: nil, json: nil, data: nil, headers: nil)
        request_with_response(method, path, params: params, json: json, data: data, headers: headers).body
      end

      # Performs a request and returns the full Transport::Response.
      def request_with_response(method, path, params: nil, json: nil, data: nil, headers: nil)
        request_headers = build_request_headers(headers, accept: "application/json", json: !json.nil?)
        response = @transport.request(
          method, path, params: params, json: json, data: data, headers: request_headers
        )
        if response.status && response.status >= 400
          raise APIError.new(status: response.status, body: response.body)
        end
        response
      end

      # Opens an SSE stream and yields decoded events. Returns an Enumerator
      # when no block is given.
      def stream(method, path, params: nil, json: nil, headers: nil)
        unless block_given?
          return enum_for(:stream, method, path, params: params, json: json, headers: headers)
        end

        request_headers = build_request_headers(headers, accept: "text/event-stream", json: !json.nil?)
        request_headers["Cache-Control"] = "no-store" unless find_header_key(request_headers, "cache-control")

        decoder = SSEDecoder.new
        used_raw = false
        emitted = false

        handle = lambda do |item|
          if item.is_a?(String)
            used_raw = true
            decoder.feed(item).each do |event|
              emitted = true
              yield event
            end
          else
            emitted = true
            yield item
          end
        end

        result = @transport.stream(method, path, params: params, json: json, headers: request_headers) do |item|
          handle.call(item)
        end

        if !emitted && !result.nil? && !result.is_a?(String) && result.respond_to?(:each)
          result.each { |item| handle.call(item) }
        end

        decoder.finish.each { |event| yield event } if used_raw
        nil
      end

      private

      def normalize_url(url)
        str = url.nil? || url.to_s.empty? ? DEFAULT_URL : url.to_s
        str.sub(%r{/+\z}, "")
      end

      def normalize_headers(headers)
        (headers || {}).each_with_object({}) do |(key, value), out|
          next if value.nil?

          out[key.to_s] = value.to_s
        end
      end

      def base_headers
        result = { "User-Agent" => "langgraph-sdk-rb/#{VERSION}" }
        unless @api_key.nil? || @api_key.to_s.empty?
          result["x-api-key"] = @api_key.to_s
        end
        @custom_headers.each do |key, value|
          existing = find_header_key(result, key)
          result.delete(existing) if existing && existing != key
          result[key] = value
        end
        result
      end

      def build_default_headers
        result = base_headers
        set_header(result, "Accept", "application/json") unless find_header_key(result, "accept")
        result
      end

      def build_request_headers(custom, accept:, json:)
        result = base_headers
        custom_has_accept = @custom_headers.keys.any? { |key| key.casecmp("accept").zero? }
        set_header(result, "Accept", accept) unless custom_has_accept

        if json
          custom_has_content_type = @custom_headers.keys.any? { |key| key.casecmp("content-type").zero? }
          set_header(result, "Content-Type", "application/json") unless custom_has_content_type
        end

        normalize_headers(custom).each do |key, value|
          existing = find_header_key(result, key)
          result.delete(existing) if existing
          result[key] = value
        end
        result
      end

      def find_header_key(headers, name)
        target = name.to_s.downcase
        headers.keys.find { |key| key.to_s.downcase == target }
      end

      def set_header(headers, name, value)
        existing = find_header_key(headers, name)
        headers.delete(existing) if existing && existing != name
        headers[name] = value
      end
    end
  end
end
