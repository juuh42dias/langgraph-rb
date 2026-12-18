# frozen_string_literal: true

module LangGraph
  module SDK
    # Client for the graph's shared key-value store.
    class Store
      def initialize(client)
        @client = client
      end

      # PUT /store/items
      def put_item(namespace, key, value, index: nil, ttl: nil, headers: nil, params: nil)
        labels = Array(namespace)
        validate_namespace!(labels)
        payload = Utils.compact(namespace: labels, key: key, value: value, index: index, ttl: ttl)
        @client.request("PUT", "/store/items", params: params, json: payload, headers: headers)
      end

      # GET /store/items?namespace=a.b&key=k
      def get_item(namespace, key, refresh_ttl: nil, headers: nil, params: nil)
        labels = Array(namespace)
        validate_namespace!(labels)
        query = { namespace: labels.join("."), key: key }
        query[:refresh_ttl] = refresh_ttl unless refresh_ttl.nil?
        query.merge!(Utils.normalize_opts(params)) if params
        @client.request("GET", "/store/items", params: query, headers: headers)
      end

      # DELETE /store/items with JSON body { namespace:, key: }
      def delete_item(namespace, key, headers: nil, params: nil)
        @client.request(
          "DELETE",
          "/store/items",
          params: params,
          json: { namespace: Array(namespace), key: key },
          headers: headers
        )
      end

      # POST /store/items/search
      def search_items(namespace_prefix, filter: nil, limit: 10, offset: 0, query: nil,
                       refresh_ttl: nil, headers: nil, params: nil)
        payload = Utils.compact(
          namespace_prefix: Array(namespace_prefix),
          filter: filter,
          limit: limit,
          offset: offset,
          query: query,
          refresh_ttl: refresh_ttl
        )
        @client.request("POST", "/store/items/search", params: params, json: payload, headers: headers)
      end

      # POST /store/namespaces
      def list_namespaces(prefix: nil, suffix: nil, max_depth: nil, limit: 100, offset: 0,
                          headers: nil, params: nil)
        payload = Utils.compact(
          prefix: prefix.nil? ? nil : Array(prefix),
          suffix: suffix.nil? ? nil : Array(suffix),
          max_depth: max_depth,
          limit: limit,
          offset: offset
        )
        @client.request("POST", "/store/namespaces", params: params, json: payload, headers: headers)
      end

      private

      def validate_namespace!(labels)
        labels.each do |label|
          if label.to_s.include?(".")
            raise ArgumentError,
                  "Invalid namespace label '#{label}'. Namespace labels cannot contain periods ('.')."
          end
        end
      end
    end
  end
end
