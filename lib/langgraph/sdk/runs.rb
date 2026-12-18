# frozen_string_literal: true

module LangGraph
  module SDK
    # Client for creating, waiting on, streaming, cancelling and deleting runs.
    class Runs
      def initialize(client)
        @client = client
      end

      # POST /threads/{thread_id}/runs or POST /runs
      def create(thread_id, assistant_id, input: nil, command: nil, stream_mode: "updates",
                 stream_subgraphs: false, stream_eager: false, config: nil, context: nil,
                 metadata: nil, checkpoint: nil, checkpoint_id: nil, interrupt_before: nil,
                 interrupt_after: nil, feedback_keys: nil, on_disconnect: "continue",
                 multitask_strategy: "enqueue", if_not_exists: "reject", headers: nil,
                 params: nil, **opts)
        payload = build_create_payload(
          assistant_id: assistant_id, input: input, command: command, stream_mode: stream_mode,
          stream_subgraphs: stream_subgraphs, stream_eager: stream_eager, config: config,
          context: context, metadata: metadata, checkpoint: checkpoint, checkpoint_id: checkpoint_id,
          interrupt_before: interrupt_before, interrupt_after: interrupt_after,
          feedback_keys: feedback_keys, on_disconnect: on_disconnect,
          multitask_strategy: multitask_strategy, if_not_exists: if_not_exists, opts: opts
        )
        path = thread_id.nil? ? "/runs" : "/threads/#{Utils.quote_path(thread_id)}/runs"
        @client.request("POST", path, params: params, json: payload, headers: headers)
      end

      # POST /threads/{thread_id}/runs/wait or POST /runs/wait
      def wait(thread_id, assistant_id, input: nil, command: nil, config: nil, context: nil,
               metadata: nil, checkpoint: nil, checkpoint_id: nil, interrupt_before: nil,
               interrupt_after: nil, feedback_keys: nil, multitask_strategy: "enqueue",
               if_not_exists: "reject", headers: nil, params: nil, **opts)
        payload = {
          input: input,
          command: normalize_command(command),
          config: config,
          context: context,
          metadata: metadata,
          assistant_id: assistant_id,
          checkpoint: checkpoint,
          checkpoint_id: checkpoint_id,
          interrupt_before: interrupt_before,
          interrupt_after: interrupt_after,
          feedback_keys: feedback_keys,
          multitask_strategy: multitask_strategy,
          if_not_exists: if_not_exists
        }
        payload.merge!(Utils.normalize_opts(opts))
        payload = Utils.compact(payload)
        path = thread_id.nil? ? "/runs/wait" : "/threads/#{Utils.quote_path(thread_id)}/runs/wait"
        @client.request("POST", path, params: params, json: payload, headers: headers)
      end

      # POST /threads/{thread_id}/runs/stream or POST /runs/stream
      #
      # Yields decoded SSE events (`{ event:, data:, id: }`). Returns an
      # Enumerator when no block is given; with a block, yields each event and
      # returns nil.
      def stream(thread_id, assistant_id, input: nil, command: nil, stream_mode: "updates",
                 stream_subgraphs: false, stream_eager: false, config: nil, context: nil,
                 metadata: nil, checkpoint: nil, checkpoint_id: nil, interrupt_before: nil,
                 interrupt_after: nil, feedback_keys: nil, on_disconnect: "continue",
                 multitask_strategy: "enqueue", if_not_exists: "reject", headers: nil,
                 params: nil, **opts, &block)
        payload = build_create_payload(
          assistant_id: assistant_id, input: input, command: command, stream_mode: stream_mode,
          stream_subgraphs: stream_subgraphs, stream_eager: stream_eager, config: config,
          context: context, metadata: metadata, checkpoint: checkpoint, checkpoint_id: checkpoint_id,
          interrupt_before: interrupt_before, interrupt_after: interrupt_after,
          feedback_keys: feedback_keys, on_disconnect: on_disconnect,
          multitask_strategy: multitask_strategy, if_not_exists: if_not_exists, opts: opts
        )
        path = thread_id.nil? ? "/runs/stream" : "/threads/#{Utils.quote_path(thread_id)}/runs/stream"

        if block
          @client.stream("POST", path, params: params, json: payload, headers: headers, &block)
          nil
        else
          Enumerator.new do |yielder|
            stream(
              thread_id, assistant_id, input: input, command: command, stream_mode: stream_mode,
              stream_subgraphs: stream_subgraphs, stream_eager: stream_eager, config: config,
              context: context, metadata: metadata, checkpoint: checkpoint,
              checkpoint_id: checkpoint_id, interrupt_before: interrupt_before,
              interrupt_after: interrupt_after, feedback_keys: feedback_keys,
              on_disconnect: on_disconnect, multitask_strategy: multitask_strategy,
              if_not_exists: if_not_exists, headers: headers, params: params, **opts
            ) do |event|
              yielder << event
            end
          end
        end
      end

      # GET /threads/{thread_id}/runs
      def list(thread_id, limit: 10, offset: 0, status: nil, select: nil, headers: nil, params: nil)
        query = { limit: limit, offset: offset }
        query[:status] = status unless status.nil?
        query[:select] = select if select
        query.merge!(Utils.normalize_opts(params)) if params
        @client.request(
          "GET",
          "/threads/#{Utils.quote_path(thread_id)}/runs",
          params: query,
          headers: headers
        )
      end

      # GET /threads/{thread_id}/runs/{run_id}
      def get(thread_id, run_id, headers: nil, params: nil)
        @client.request(
          "GET",
          "/threads/#{Utils.quote_path(thread_id)}/runs/#{Utils.quote_path(run_id)}",
          params: params,
          headers: headers
        )
      end

      # POST /threads/{thread_id}/runs/{run_id}/cancel
      def cancel(thread_id, run_id, wait: false, action: "interrupt", headers: nil, params: nil)
        query = { wait: wait ? 1 : 0, action: action }
        query.merge!(Utils.normalize_opts(params)) if params
        @client.request(
          "POST",
          "/threads/#{Utils.quote_path(thread_id)}/runs/#{Utils.quote_path(run_id)}/cancel",
          params: query,
          headers: headers
        )
      end

      # GET /threads/{thread_id}/runs/{run_id}/join
      def join(thread_id, run_id, cancel_on_disconnect: nil, headers: nil, params: nil)
        query = Utils.normalize_opts(params)
        query[:cancel_on_disconnect] = cancel_on_disconnect unless cancel_on_disconnect.nil?
        @client.request(
          "GET",
          "/threads/#{Utils.quote_path(thread_id)}/runs/#{Utils.quote_path(run_id)}/join",
          params: query.empty? ? nil : query,
          headers: headers
        )
      end

      # GET /threads/{thread_id}/runs/{run_id}/stream
      def join_stream(thread_id, run_id, cancel_on_disconnect: false, stream_mode: nil,
                      last_event_id: nil, headers: nil, params: nil, &block)
        query = { cancel_on_disconnect: cancel_on_disconnect }
        query[:stream_mode] = stream_mode unless stream_mode.nil?
        query.merge!(Utils.normalize_opts(params)) if params
        request_headers = (headers || {}).dup
        request_headers["Last-Event-ID"] = last_event_id if last_event_id
        path = "/threads/#{Utils.quote_path(thread_id)}/runs/#{Utils.quote_path(run_id)}/stream"

        if block
          @client.stream("GET", path, params: query, headers: request_headers.empty? ? nil : request_headers, &block)
          nil
        else
          Enumerator.new do |yielder|
            join_stream(
              thread_id, run_id, cancel_on_disconnect: cancel_on_disconnect,
              stream_mode: stream_mode, last_event_id: last_event_id, headers: headers,
              params: params
            ) do |event|
              yielder << event
            end
          end
        end
      end

      # DELETE /threads/{thread_id}/runs/{run_id}
      def delete(thread_id, run_id, headers: nil, params: nil)
        @client.request(
          "DELETE",
          "/threads/#{Utils.quote_path(thread_id)}/runs/#{Utils.quote_path(run_id)}",
          params: params,
          headers: headers
        )
      end

      private

      def build_create_payload(assistant_id:, input:, command:, stream_mode:, stream_subgraphs:,
                               stream_eager:, config:, context:, metadata:, checkpoint:,
                               checkpoint_id:, interrupt_before:, interrupt_after:,
                               feedback_keys:, on_disconnect:, multitask_strategy:,
                               if_not_exists:, opts:)
        payload = {
          input: input,
          command: normalize_command(command),
          stream_mode: stream_mode,
          stream_subgraphs: stream_subgraphs,
          stream_eager: stream_eager,
          config: config,
          context: context,
          metadata: metadata,
          assistant_id: assistant_id,
          checkpoint: checkpoint,
          checkpoint_id: checkpoint_id,
          interrupt_before: interrupt_before,
          interrupt_after: interrupt_after,
          feedback_keys: feedback_keys,
          on_disconnect: on_disconnect,
          multitask_strategy: multitask_strategy,
          if_not_exists: if_not_exists
        }
        payload.merge!(Utils.normalize_opts(opts))
        Utils.compact(payload)
      end

      def normalize_command(command)
        return nil if command.nil?

        normalized = Utils.compact(Utils.normalize_opts(command))
        normalized.empty? ? nil : normalized
      end
    end
  end
end
