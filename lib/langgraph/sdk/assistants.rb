# frozen_string_literal: true

module LangGraph
  module SDK
    # Client for managing assistants (versioned graph configurations).
    class Assistants
      def initialize(client)
        @client = client
      end

      # POST /assistants
      def create(graph_id: nil, assistant_id: nil, config: nil, context: nil, metadata: nil,
                 if_exists: nil, name: nil, description: nil, headers: nil, params: nil, **opts)
        payload = {
          graph_id: graph_id,
          config: config,
          context: context,
          metadata: metadata,
          assistant_id: assistant_id,
          if_exists: if_exists,
          name: name,
          description: description
        }
        payload.merge!(Utils.normalize_opts(opts))
        @client.request("POST", "/assistants", params: params, json: Utils.compact(payload), headers: headers)
      end

      # GET /assistants/{assistant_id}
      def get(assistant_id, headers: nil, params: nil)
        @client.request(
          "GET",
          "/assistants/#{Utils.quote_path(assistant_id)}",
          params: params,
          headers: headers
        )
      end

      # GET /assistants/{assistant_id}/graph
      def get_graph(assistant_id, xray: nil, headers: nil, params: nil)
        query = {}
        query[:xray] = xray unless xray.nil?
        query.merge!(Utils.normalize_opts(params)) if params
        @client.request(
          "GET",
          "/assistants/#{Utils.quote_path(assistant_id)}/graph",
          params: query.empty? ? nil : query,
          headers: headers
        )
      end

      # GET /assistants/{assistant_id}/schemas
      def get_schemas(assistant_id, headers: nil, params: nil)
        @client.request(
          "GET",
          "/assistants/#{Utils.quote_path(assistant_id)}/schemas",
          params: params,
          headers: headers
        )
      end

      # GET /assistants/{assistant_id}/subgraphs[/{namespace}]
      def get_subgraphs(assistant_id, namespace: nil, recurse: nil, headers: nil, params: nil)
        query = {}
        query[:recurse] = recurse unless recurse.nil?
        query.merge!(Utils.normalize_opts(params)) if params
        path = if namespace.nil?
                 "/assistants/#{Utils.quote_path(assistant_id)}/subgraphs"
               else
                 "/assistants/#{Utils.quote_path(assistant_id)}/subgraphs/#{Utils.quote_path(namespace)}"
               end
        @client.request("GET", path, params: query.empty? ? nil : query, headers: headers)
      end

      # PATCH /assistants/{assistant_id}
      def update(assistant_id, graph_id: nil, config: nil, context: nil, metadata: nil,
                 name: nil, description: nil, headers: nil, params: nil, **opts)
        payload = {
          graph_id: graph_id,
          config: config,
          context: context,
          metadata: metadata,
          name: name,
          description: description
        }
        payload.merge!(Utils.normalize_opts(opts))
        @client.request(
          "PATCH",
          "/assistants/#{Utils.quote_path(assistant_id)}",
          params: params,
          json: Utils.compact(payload),
          headers: headers
        )
      end

      # DELETE /assistants/{assistant_id}
      def delete(assistant_id, delete_threads: false, headers: nil, params: nil)
        query = {}
        query[:delete_threads] = true if delete_threads
        query.merge!(Utils.normalize_opts(params)) if params
        @client.request(
          "DELETE",
          "/assistants/#{Utils.quote_path(assistant_id)}",
          params: query.empty? ? nil : query,
          headers: headers
        )
      end

      # POST /assistants/search
      def search(metadata: nil, graph_id: nil, name: nil, limit: 10, offset: 0,
                 sort_by: nil, sort_order: nil, select: nil, response_format: "array",
                 headers: nil, params: nil, **opts)
        unless %w[array object].include?(response_format.to_s)
          raise ArgumentError, "response_format must be 'array' or 'object', got #{response_format.inspect}"
        end

        payload = {
          limit: limit,
          offset: offset,
          metadata: metadata,
          graph_id: graph_id,
          name: name,
          sort_by: sort_by,
          sort_order: sort_order,
          select: select
        }
        payload.merge!(Utils.normalize_opts(opts))
        json = Utils.compact(payload)

        if response_format.to_s == "object"
          response = @client.request_with_response(
            "POST", "/assistants/search", params: params, json: json, headers: headers
          )
          { assistants: response.body, next: header_value(response.headers, "x-pagination-next") }
        else
          @client.request("POST", "/assistants/search", params: params, json: json, headers: headers)
        end
      end

      # POST /assistants/count
      def count(metadata: nil, graph_id: nil, name: nil, headers: nil, params: nil, **opts)
        payload = { metadata: metadata, graph_id: graph_id, name: name }
        payload.merge!(Utils.normalize_opts(opts))
        @client.request("POST", "/assistants/count", params: params, json: Utils.compact(payload), headers: headers)
      end

      # POST /assistants/{assistant_id}/versions
      def get_versions(assistant_id, metadata: nil, limit: 10, offset: 0, headers: nil, params: nil)
        payload = Utils.compact(limit: limit, offset: offset, metadata: metadata)
        @client.request(
          "POST",
          "/assistants/#{Utils.quote_path(assistant_id)}/versions",
          params: params,
          json: payload,
          headers: headers
        )
      end

      # POST /assistants/{assistant_id}/latest
      def set_latest(assistant_id, version, headers: nil, params: nil)
        @client.request(
          "POST",
          "/assistants/#{Utils.quote_path(assistant_id)}/latest",
          params: params,
          json: { version: version },
          headers: headers
        )
      end

      private

      def header_value(headers, name)
        return nil if headers.nil?

        key = headers.keys.find { |k| k.to_s.downcase == name }
        key ? headers[key] : nil
      end
    end
  end
end
