# frozen_string_literal: true

module LangGraph
  class Pregel
    module IO
      module_function

      def read_channel(channels, chan, catch_empty: true)
        channels.fetch(chan).get
      rescue EmptyChannelError
        raise unless catch_empty

        nil
      end

      def read_channels(channels, select, skip_empty: true)
        if select.is_a?(Symbol) || select.is_a?(String)
          read_channel(channels, select.to_sym)
        else
          values = {}
          Array(select).each do |k|
            k = k.to_sym
            begin
              values[k] = read_channel(channels, k, catch_empty: !skip_empty)
            rescue EmptyChannelError
              # skip
            end
          end
          values
        end
      end

      # Map a Command input to pending writes [task_id, channel, value].
      def map_command(cmd)
        writes = []
        if cmd.graph == Command::PARENT
          raise InvalidUpdateError, "There is no parent graph"
        end

        goto = cmd.goto
        goto_list = goto.nil? ? [] : (goto.is_a?(Array) ? goto : [goto])
        unless goto_list.empty? || (goto_list.size == 1 && goto_list[0].nil?)
          goto_list.compact.each do |send_target|
            case send_target
            when Send
              writes << [Constants::NULL_TASK_ID, Constants::TASKS, send_target]
            when Symbol, String
              writes << [Constants::NULL_TASK_ID, :"branch:to:#{send_target}", Constants::START]
            else
              raise TypeError, "In Command.goto, expected Send/String/Symbol, got #{send_target.class}"
            end
          end
        end
        unless cmd.resume.nil?
          writes << [Constants::NULL_TASK_ID, Constants::RESUME, cmd.resume]
        end
        update = cmd.update
        if update && !(update.respond_to?(:empty?) && update.empty?)
          cmd.update_as_tuples.each do |k, v|
            writes << [Constants::NULL_TASK_ID, k, v]
          end
        end
        writes.each
      end

      # Map input chunk to pending writes [channel, value].
      def map_input(input_channels, chunk)
        return [] if chunk.nil?

        if input_channels.is_a?(Symbol) || input_channels.is_a?(String)
          [[input_channels.to_sym, chunk]]
        else
          raise TypeError, "Expected chunk to be a Hash, got #{chunk.class}" unless chunk.is_a?(Hash)

          writes = []
          allowed = Array(input_channels).map(&:to_sym)
          chunk.each do |k, v|
            key = k.respond_to?(:to_sym) ? k.to_sym : k
            if allowed.include?(key)
              writes << [key, v]
            else
              LangGraph.logger.warn("Input channel #{k} not found in #{input_channels.inspect}")
            end
          end
          writes
        end
      end

      # Map pending writes to a values output chunk.
      def map_output_values(output_channels, pending_writes, channels)
        if output_channels.is_a?(Symbol) || output_channels.is_a?(String)
          chan = output_channels.to_sym
          if pending_writes == true || pending_writes.any? { |c, _| c == chan }
            [read_channel(channels, chan)]
          else
            []
          end
        else
          chans = Array(output_channels).map(&:to_sym)
          if pending_writes == true || pending_writes.any? { |c, _| chans.include?(c) }
            [read_channels(channels, chans)]
          else
            []
          end
        end
      end

      # Map per-task writes to an updates output chunk.
      # tasks: Array of [PregelExecutableTask, Array<[channel, value]>]
      def map_output_updates(output_channels, tasks, cached: false)
        output_tasks = tasks.select do |t, ww|
          tags = (t.config && t.config[:tags]) || []
          next false if tags.include?(Constants::TAG_HIDDEN)
          next false if ww.empty?

          ww[0][0] != Constants::ERROR && ww[0][0] != Constants::INTERRUPT
        end
        return [] if output_tasks.empty?

        single_channel = output_channels.is_a?(Symbol) || output_channels.is_a?(String)
        output_keys = single_channel ? nil : Array(output_channels).map(&:to_sym).to_set
        updated = []
        output_tasks.each do |task, writes|
          return_value = writes.find { |chan, _| chan == Constants::RETURN }
          if return_value
            updated << [task.name, return_value[1]]
          elsif single_channel
            chan = output_channels.to_sym
            writes.each do |c, v|
              updated << [task.name, v] if c == chan
            end
          elsif writes.any? { |c, _| output_keys.include?(c) }
            counts = Hash.new(0)
            writes.each { |c, _| counts[c] += 1 }
            if counts.any? { |c, n| n > 1 && output_keys.include?(c) }
              writes.each do |c, v|
                updated << [task.name, { c => v }] if output_keys.include?(c)
              end
            else
              h = {}
              writes.each { |c, v| h[c] = v if output_keys.include?(c) }
              updated << [task.name, h]
            end
          end
        end
        grouped = {}
        output_tasks.each { |t, _| grouped[t.name] = [] }
        updated.each { |node, value| grouped[node] << value }
        grouped.each do |node, values|
          grouped[node] = nil if values.empty?
          grouped[node] = values[0] if values.size == 1
        end
        grouped[:__metadata__] = { cached: cached } if cached
        [grouped]
      end
    end
  end
end
