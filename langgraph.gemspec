# frozen_string_literal: true

require_relative "lib/langgraph/version"

Gem::Specification.new do |spec|
  spec.name = "langgraph"
  spec.version = LangGraph::VERSION
  spec.authors = ["Juuh42dias"]
  spec.email = ["juuh42dias@users.noreply.github.com"]

  spec.summary = "Build resilient stateful agents in Ruby."
  spec.description = "A Ruby port of LangGraph: a low-level orchestration framework " \
                     "for building stateful, multi-actor agents and long-running workflows " \
                     "with durable execution, human-in-the-loop interrupts, checkpointing and streaming."
  spec.homepage = "https://github.com/juuh42dias/langgraph-rb"
  spec.license = "MIT"
  spec.required_ruby_version = ">= 3.2"

  spec.metadata["homepage_uri"] = spec.homepage
  spec.metadata["source_code_uri"] = "#{spec.homepage}.git"
  spec.metadata["changelog_uri"] = "#{spec.homepage}/releases"

  spec.files = Dir["lib/**/*.rb", "README.md", "LICENSE"]
  spec.require_paths = ["lib"]

  spec.add_development_dependency "minitest", ">= 5.0"
  spec.add_development_dependency "rake", ">= 13.0"
  spec.add_development_dependency "sqlite3", ">= 1.7"
  spec.add_development_dependency "pg", ">= 1.5"
end
