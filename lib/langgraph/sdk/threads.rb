# frozen_string_literal: true

module LangGraph
  module SDK
    # Client for managing threads (persisted graph state across runs).
    class Threads
      def initialize(client)
        @client = client
      end

      # POST /threads
      def create(thread_id: nil, metadata: nil, if_exists: nil, ttl: nil, graph_id: nil,
                 supersteps: nil, headers: nil, params: nil, **opts)
        payload = {}
        payload[:thread_id] = thread_id unless thread_id.nil?

        if metadata || graph_id
          merged = (metadata || {}).dup
          if graph_id
            merged.delete("graph_id")
            merged[:graph_id] = graph_id
          end
          payload[:metadata] = merged
        end

        payload[:if_exists] = if_exists unless if_exists.nil?
        payload[:supersteps] = format_supersteps(supersteps) if supersteps
        payload[:ttl] = normalize_ttl(ttl) unless ttl.nil?
        payload.merge!(Utils.normalize_opts(opts))
        @client.request("POST", "/threads", params: params, json: Utils.compact(payload), headers: headers)
      end

      # GET /threads/{thread_id}
      def get(thread_id, include: nil, headers: nil, params: nil)
        query = Utils.normalize_opts(params)
        if include
          query[:include] = include.is_a?(Array) ? include.join(",") : include.to_s
        end
        @client.request(
          "GET",
          "/threads/#{Utils.quote_path(thread_id)}",
          params: query.empty? ? nil : query,
          headers: headers
        )
      end

      # PATCH /threads/{thread_id}
      def update(thread_id, metadata: nil, ttl: nil, return_minimal: false, headers: nil,
                 params: nil, **opts)
        payload = { metadata: metadata }
        payload[:ttl] = normalize_ttl(ttl) unless ttl.nil?
        payload.merge!(Utils.normalize_opts(opts))
        request_headers = (headers || {}).dup
        request_headers["Prefer"] = "return=minimal" if return_minimal
        @client.request(
          "PATCH",
          "/threads/#{Utils.quote_path(thread_id)}",
          params: params,
          json: Utils.compact(payload),
          headers: request_headers.empty? ? nil : request_headers
        )
      end

      # DELETE /threads/{thread_id}
      def delete(thread_id, headers: nil, params: nil)
        @client.request(
          "DELETE",
          "/threads/#{Utils.quote_path(thread_id)}",
          params: params,
          headers: headers
        )
      end

      # POST /threads/search
      def search(metadata: nil, status: nil, limit: 10, offset: 0, sort_by: nil,
                 sort_order: nil, values: nil, ids: nil, select: nil, extract: nil,
                 headers: nil, params: nil, **opts)
        payload = {
          limit: limit,
          offset: offset,
          metadata: metadata,
          status: status,
          sort_by: sort_by,
          sort_order: sort_order,
          values: values,
          ids: ids,
          select: select,
          extract: extract
        }
        payload.merge!(Utils.normalize_opts(opts))
        @client.request("POST", "/threads/search", params: params, json: Utils.compact(payload), headers: headers)
      end

      # POST /threads/count
      def count(metadata: nil, status: nil, values: nil, headers: nil, params: nil, **opts)
        payload = { metadata: metadata, status: status, values: values }
        payload.merge!(Utils.normalize_opts(opts))
        @client.request("POST", "/threads/count", params: params, json: Utils.compact(payload), headers: headers)
      end

      # POST /threads/{thread_id}/copy
      def copy(thread_id, headers: nil, params: nil)
        @client.request(
          "POST",
          "/threads/#{Utils.quote_path(thread_id)}/copy",
          params: params,
          headers: headers
        )
      end

      # POST /threads/prune
      def prune(thread_ids, strategy: "delete", headers: nil, params: nil)
        payload = { thread_ids: Array(thread_ids) }
        payload[:strategy] = strategy unless strategy == "delete"
        @client.request("POST", "/threads/prune", params: params, json: payload, headers: headers)
      end

      # GET /threads/{thread_id}/state, GET /threads/{thread_id}/state/{checkpoint_id}
      # or POST /threads/{thread_id}/state/checkpoint when a checkpoint Hash is given.
      def get_state(thread_id, checkpoint: nil, checkpoint_id: nil, subgraphs: false,
                    select: nil, headers: nil, params: nil)
        id = Utils.quote_path(thread_id)
        if checkpoint
          payload = { checkpoint: checkpoint, subgraphs: subgraphs }
          payload[:select] = select if select
          @client.request(
            "POST",
            "/threads/#{id}/state/checkpoint",
            params: params,
            json: payload,
            headers: headers
          )
        elsif checkpoint_id
          query = build_state_query(subgraphs, select, params)
          @client.request(
            "GET",
            "/threads/#{id}/state/#{Utils.quote_path(checkpoint_id)}",
            params: query,
            headers: headers
          )
        else
          query = build_state_query(subgraphs, select, params)
          @client.request("GET", "/threads/#{id}/state", params: query, headers: headers)
        end
      end

      # POST /threads/{thread_id}/state
      def update_state(thread_id, values: nil, as_node: nil, checkpoint: nil, checkpoint_id: nil,
                       headers: nil, params: nil, **opts)
        payload = { values: values }
        payload[:checkpoint_id] = checkpoint_id if checkpoint_id
        payload[:checkpoint] = checkpoint if checkpoint
        payload[:as_node] = as_node if as_node
        payload.merge!(Utils.compact(Utils.normalize_opts(opts)))
        @client.request(
          "POST",
          "/threads/#{Utils.quote_path(thread_id)}/state",
          params: params,
          json: payload,
          headers: headers
        )
      end

      # POST /threads/{thread_id}/history
      def get_history(thread_id, limit: 10, before: nil, metadata: nil, checkpoint: nil,
                      select: nil, headers: nil, params: nil, **opts)
        payload = {
          limit: limit,
          before: before,
          metadata: metadata,
          checkpoint: checkpoint,
          select: select
        }
        payload.merge!(Utils.normalize_opts(opts))
        @client.request(
          "POST",
          "/threads/#{Utils.quote_path(thread_id)}/history",
          params: params,
          json: Utils.compact(payload),
          headers: headers
        )
      end

      alias get_state_history get_history

      private

      def normalize_ttl(ttl)
        if ttl.is_a?(Numeric)
          { ttl: ttl, strategy: "delete" }
        else
          ttl
        end
      end

      def format_supersteps(supersteps)
        supersteps.map do |step|
          step = Utils.normalize_opts(step)
          updates = step[:updates] || []
          formatted = updates.map do |update|
            update = Utils.normalize_opts(update)
            {
              values: update[:values],
              command: update[:command],
              as_node: update[:as_node]
            }
          end
          { updates: formatted }
        end
      end

      def build_state_query(subgraphs, select, params)
        query = { subgraphs: subgraphs }
        query[:select] = select if select
        query.merge!(Utils.normalize_opts(params)) if params
        query
      end
    end
  end
end
