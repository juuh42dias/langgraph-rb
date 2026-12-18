# frozen_string_literal: true

require_relative "test_helper"
require "open3"

class ExamplesTest < Minitest::Test
  ROOT = File.expand_path("..", __dir__)

  OFFLINE_EXAMPLES = %w[
    state_graph.rb
    human_in_the_loop.rb
    functional_api.rb
    streaming.rb
    subgraph.rb
    react_agent.rb
  ].freeze

  def test_examples_run_successfully
    OFFLINE_EXAMPLES.each do |example|
      path = File.join(ROOT, "examples", example)
      next unless File.exist?(path)

      stdout, stderr, status = Open3.capture3("ruby", "-Ilib", path, chdir: ROOT)
      assert status.success?, "#{example} failed:\n#{stderr}\n#{stdout}"
    end
  end
end
