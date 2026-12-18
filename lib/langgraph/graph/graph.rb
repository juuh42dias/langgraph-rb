# frozen_string_literal: true

require "json"

module LangGraph
  # Drawable representation of a compiled graph.
  # Supports `draw_mermaid`, `draw_ascii` and `to_json`.
  class Graph
    Node = Struct.new(:id, :name, :data, keyword_init: true)
    Edge = Struct.new(:source, :target, :conditional, :data, keyword_init: true)

    attr_reader :nodes, :edges

    def initialize(pregel)
      @pregel = pregel
      @nodes = []
      @edges = []
      build
    end

    def draw_mermaid
      lines = ["%%{init: {'flowchart': {'curve': 'linear'}}}%%", "graph TD;"]
      @nodes.each do |node|
        lines << "    #{mermaid_id(node.id)}[#{mermaid_label(node.name)}];"
      end
      @edges.each do |edge|
        src = mermaid_id(edge.source)
        dst = mermaid_id(edge.target)
        if edge.conditional
          lines << "    #{src} -. #{edge.data || 'route'} .-> #{dst};"
        elsif edge.data
          lines << "    #{src} -->|#{edge.data}| #{dst};"
        else
          lines << "    #{src} --> #{dst};"
        end
      end
      lines.join("\n")
    end

    def draw_ascii
      names = @nodes.map(&:name)
      out = +""
      @edges.each do |edge|
        out << "#{edge.source}#{edge.conditional ? ' -.' : ' -->'} #{edge.target}\n"
      end
      out << "(#{names.join(', ')})\n"
      out
    end

    def to_json(*_args)
      {
        nodes: @nodes.map { |n| { id: n.id, name: n.name, data: n.data } },
        edges: @edges.map { |e| { source: e.source, target: e.target, conditional: e.conditional, data: e.data } }
      }.to_json
    end

    private

    def mermaid_id(id)
      id.to_s.gsub(/[^a-zA-Z0-9_]/, "_")
    end

    def mermaid_label(name)
      name.to_s
    end

    def build
      node_names = @pregel.nodes.keys
      visible = node_names.dup
      visible.unshift(START) unless visible.include?(START)
      visible << LangGraph::END unless visible.include?(LangGraph::END)
      visible.each do |name|
        @nodes << Node.new(id: name.to_s, name: mermaid_label_for(name), data: nil)
      end

      seen = {}
      @pregel.nodes.each do |name, node|
        node.flat_writers.each do |writer|
          case writer
          when Pregel::ChannelWrite
            writer.writes.each do |entry|
              case entry
              when Pregel::ChannelWriteEntry
                if (target = branch_target(entry.channel))
                  add_edge(seen, name, target, false, nil)
                end
              end
            end
          else
            if writer.respond_to?(:ends) && writer.ends
              writer.ends.each_value do |target|
                add_edge(seen, name, LangGraph.name_to_sym(target), true, nil)
              end
            end
          end
        end
        node.triggers.each do |trigger|
          if (m = trigger.to_s.match(/\Ajoin:(.+):(.+)\z/))
            m[1].split("+").each do |src|
              add_edge(seen, LangGraph.name_to_sym(src), LangGraph.name_to_sym(m[2]), false, nil)
            end
          end
        end
      end
    end

    def mermaid_label_for(name)
      name == START ? "__start__" : (name == LangGraph::END ? "__end__" : name.to_s)
    end

    def branch_target(channel)
      s = channel.to_s
      return nil unless s.start_with?("branch:to:")

      LangGraph.name_to_sym(s.delete_prefix("branch:to:"))
    end

    def add_edge(seen, source, target, conditional, data)
      key = [source, target, conditional, data]
      return if seen[key]

      seen[key] = true
      @edges << Edge.new(source: source.to_s, target: target.to_s, conditional: conditional, data: data)
    end
  end
end
