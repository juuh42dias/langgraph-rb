# frozen_string_literal: true

module LangGraph
  module SDK
    # Client for managing scheduled/cron runs.
    class Crons
      NOT_PROVIDED = Object.new.freeze

      def initialize(client)
        @client = client
      end

      # POST /threads/{thread_id}/runs/crons
      def create_for_thread(thread_id, assistant_id, schedule: nil, input: nil, config: nil,
                            context: nil, metadata: nil, end_time: nil, stream_mode: nil,
                            stream_subgraphs: nil, interrupt_before: nil, interrupt_after: nil,
                            headers: nil, params: nil, **opts)
        payload = build_create_payload(
          assistant_id: assistant_id, schedule: schedule, input: input, config: config,
          context: context, metadata: metadata, end_time: end_time, stream_mode: stream_mode,
          stream_subgraphs: stream_subgraphs, interrupt_before: interrupt_before,
          interrupt_after: interrupt_after, extra: {}, opts: opts
        )
        payload.delete(:thread_id)
        @client.request(
          "POST",
          "/threads/#{Utils.quote_path(thread_id)}/runs/crons",
          params: params,
          json: payload,
          headers: headers
        )
      end

      # POST /runs/crons
      def create(assistant_id = nil, schedule: nil, input: nil, config: nil, context: nil,
                 metadata: nil, cron_id: nil, thread_id: nil, user_id: nil, ttl: nil,
                 end_time: nil, stream_mode: nil, stream_subgraphs: nil,
                 interrupt_before: nil, interrupt_after: nil, headers: nil, params: nil, **opts)
        opts = Utils.normalize_opts(opts)
        assistant_id = opts.delete(:assistant_id) if assistant_id.nil? && opts.key?(:assistant_id)
        payload = build_create_payload(
          assistant_id: assistant_id, schedule: schedule, input: input, config: config,
          context: context, metadata: metadata, end_time: end_time, stream_mode: stream_mode,
          stream_subgraphs: stream_subgraphs, interrupt_before: interrupt_before,
          interrupt_after: interrupt_after, extra: { cron_id: cron_id, thread_id: thread_id, user_id: user_id, ttl: ttl },
          opts: opts
        )
        @client.request("POST", "/runs/crons", params: params, json: payload, headers: headers)
      end

      # GET /runs/crons/{cron_id}
      def get(cron_id, headers: nil, params: nil)
        @client.request(
          "GET",
          "/runs/crons/#{Utils.quote_path(cron_id)}",
          params: params,
          headers: headers
        )
      end

      # DELETE /runs/crons/{cron_id}
      def delete(cron_id, headers: nil, params: nil)
        @client.request(
          "DELETE",
          "/runs/crons/#{Utils.quote_path(cron_id)}",
          params: params,
          headers: headers
        )
      end

      # PATCH /runs/crons/{cron_id}
      def update(cron_id, schedule: nil, input: nil, config: nil, context: nil, metadata: nil,
                 ttl: nil, end_time: NOT_PROVIDED, stream_mode: nil, interrupt_before: nil,
                 interrupt_after: nil, headers: nil, params: nil, **opts)
        opts = Utils.normalize_opts(opts)
        payload = {
          schedule: schedule,
          input: input,
          config: config,
          context: context,
          metadata: metadata,
          ttl: ttl,
          interrupt_before: interrupt_before,
          interrupt_after: interrupt_after,
          webhook: opts.delete(:webhook),
          on_run_completed: opts.delete(:on_run_completed),
          enabled: opts.delete(:enabled),
          timezone: opts.delete(:timezone),
          stream_mode: stream_mode,
          stream_subgraphs: opts.delete(:stream_subgraphs),
          stream_resumable: opts.delete(:stream_resumable),
          durability: opts.delete(:durability),
          multitask_strategy: opts.delete(:multitask_strategy)
        }
        payload.merge!(opts)
        payload = Utils.compact(payload)
        unless end_time.equal?(NOT_PROVIDED)
          payload[:end_time] = end_time.nil? ? nil : Utils.iso8601(end_time)
        end
        @client.request(
          "PATCH",
          "/runs/crons/#{Utils.quote_path(cron_id)}",
          params: params,
          json: payload,
          headers: headers
        )
      end

      # POST /runs/crons/search
      def search(assistant_id: nil, thread_id: nil, limit: 10, offset: 0, sort_by: nil,
                 sort_order: nil, enabled: nil, metadata: nil, select: nil, headers: nil,
                 params: nil, **opts)
        payload = {
          assistant_id: assistant_id,
          thread_id: thread_id,
          enabled: enabled,
          limit: limit,
          offset: offset,
          metadata: metadata,
          sort_by: sort_by,
          sort_order: sort_order,
          select: select
        }
        payload.merge!(Utils.normalize_opts(opts))
        @client.request("POST", "/runs/crons/search", params: params, json: Utils.compact(payload), headers: headers)
      end

      # POST /runs/crons/count
      def count(assistant_id: nil, thread_id: nil, enabled: nil, metadata: nil, headers: nil,
                params: nil, **opts)
        payload = { assistant_id: assistant_id, thread_id: thread_id, enabled: enabled, metadata: metadata }
        payload.merge!(Utils.normalize_opts(opts))
        @client.request("POST", "/runs/crons/count", params: params, json: Utils.compact(payload), headers: headers)
      end

      private

      def build_create_payload(assistant_id:, schedule:, input:, config:, context:, metadata:,
                               end_time:, stream_mode:, stream_subgraphs:, interrupt_before:,
                               interrupt_after:, extra:, opts:)
        opts = Utils.normalize_opts(opts)
        payload = {
          schedule: schedule,
          input: input,
          config: config,
          metadata: metadata,
          context: context,
          assistant_id: assistant_id,
          checkpoint_during: opts.delete(:checkpoint_during),
          interrupt_before: interrupt_before,
          interrupt_after: interrupt_after,
          webhook: opts.delete(:webhook),
          on_run_completed: opts.delete(:on_run_completed),
          end_time: end_time.nil? ? nil : Utils.iso8601(end_time),
          enabled: opts.delete(:enabled),
          timezone: opts.delete(:timezone),
          stream_mode: stream_mode,
          stream_subgraphs: stream_subgraphs,
          stream_resumable: opts.delete(:stream_resumable),
          durability: opts.delete(:durability),
          multitask_strategy: opts.delete(:multitask_strategy)
        }
        payload.merge!(extra)
        payload.merge!(opts)
        Utils.compact(payload)
      end
    end
  end
end
