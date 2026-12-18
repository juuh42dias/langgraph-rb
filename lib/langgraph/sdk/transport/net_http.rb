# frozen_string_literal: true

require "json"
require "net/http"
require "openssl"
require "securerandom"
require "uri"
require_relative "../errors"
require_relative "../utils"
require_relative "../sse_decoder"
require_relative "base"

module LangGraph
  module SDK
    module Transport
      # Default transport implemented with Ruby's stdlib `net/http`.
      class NetHttp < Base
        METHOD_CLASSES = {
          "GET" => Net::HTTP::Get,
          "POST" => Net::HTTP::Post,
          "PUT" => Net::HTTP::Put,
          "PATCH" => Net::HTTP::Patch,
          "DELETE" => Net::HTTP::Delete,
          "HEAD" => Net::HTTP::Head
        }.freeze

        attr_reader :base_url, :timeout

        def initialize(base_url:, timeout: 30, query_builder: nil)
          super()
          @base_url = base_url.to_s.sub(%r{/+\z}, "")
          @timeout = timeout || 30
          @query_builder = query_builder
        end

        def request(method, path, params: nil, json: nil, data: nil, headers: nil)
          uri = build_uri(path, params)
          http = build_http(uri)
          req = build_request(method, uri, json: json, data: data, headers: headers)
          res = http.request(req)
          status = res.code.to_i
          body = Utils.parse_body(res.body.to_s, res["content-type"])
          raise APIError.new(status: status, body: body) if status >= 400

          Response.new(status: status, headers: response_headers(res), body: body)
        end

        def stream(method, path, params: nil, json: nil, headers: nil, &block)
          unless block_given?
            return enum_for(:stream, method, path, params: params, json: json, headers: headers)
          end

          uri = build_uri(path, params)
          http = build_http(uri)
          req = build_request(method, uri, json: json, data: nil, headers: headers)
          decoder = SSEDecoder.new

          catch(:sse_done) do
            http.request(req) do |res|
              status = res.code.to_i
              if status >= 400
                body = Utils.parse_body(res.read_body.to_s, res["content-type"])
                raise APIError.new(status: status, body: body)
              end

              content_type = res["content-type"].to_s
              unless content_type.empty? || content_type.downcase.include?("text/event-stream")
                raise TransportError,
                      "Expected response header Content-Type to contain 'text/event-stream', " \
                      "got #{content_type.inspect}"
              end

              res.read_body do |chunk|
                next if decoder.done?

                decoder.feed(chunk).each do |event|
                  yield event
                  throw :sse_done if decoder.done?
                end
              end
            end
          end

          return nil if decoder.done?

          decoder.finish.each { |event| yield event }
          nil
        end

        private

        def build_uri(path, params)
          path_str = path.to_s
          path_str = "/#{path_str}" unless path_str.start_with?("/")
          uri = URI.parse("#{@base_url}#{path_str}")
          query = @query_builder ? @query_builder.call(params) : Utils.build_query(params)
          if query && !query.empty?
            uri.query = [uri.query, query].compact.reject(&:empty?).join("&")
          end
          uri
        end

        def build_http(uri)
          http = Net::HTTP.new(uri.host, uri.port)
          if uri.scheme == "https"
            http.use_ssl = true
            http.verify_mode = OpenSSL::SSL::VERIFY_PEER
          end
          apply_timeouts(http)
          http
        end

        def apply_timeouts(http)
          if @timeout.is_a?(Hash)
            open_timeout = @timeout[:open] || @timeout[:connect] || @timeout["open"] || @timeout["connect"]
            read_timeout = @timeout[:read] || @timeout["read"]
            write_timeout = @timeout[:write] || @timeout["write"]
            http.open_timeout = open_timeout if open_timeout
            http.read_timeout = read_timeout if read_timeout
            if write_timeout && http.respond_to?(:write_timeout=)
              http.write_timeout = write_timeout
            end
          else
            http.open_timeout = @timeout
            http.read_timeout = @timeout
            http.write_timeout = @timeout if http.respond_to?(:write_timeout=)
          end
        end

        def build_request(method, uri, json: nil, data: nil, headers: nil)
          klass = METHOD_CLASSES.fetch(method.to_s.upcase) do
            raise ArgumentError, "Unsupported HTTP method: #{method}"
          end
          req = klass.new(uri.request_uri)
          (headers || {}).each do |key, value|
            next if value.nil?

            req[key.to_s] = value.to_s
          end

          if !json.nil?
            req.body = JSON.generate(json)
            req["Content-Type"] = "application/json" if req["Content-Type"].nil?
          elsif !data.nil?
            if data.is_a?(Hash)
              boundary = "----LangGraphSDK#{SecureRandom.hex(12)}"
              parts = data.map do |key, value|
                "--#{boundary}\r\n" \
                  "Content-Disposition: form-data; name=\"#{key}\"\r\n\r\n" \
                  "#{value}\r\n"
              end.join
              req.body = "#{parts}--#{boundary}--\r\n"
              req["Content-Type"] = "multipart/form-data; boundary=#{boundary}"
            else
              req.body = data.to_s
            end
          end
          req
        end

        def response_headers(res)
          headers = {}
          res.each_header { |key, value| headers[key.downcase] = value }
          headers
        end
      end
    end
  end
end
