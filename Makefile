.PHONY: all test lint format

all: lint test

# Run the full test suite (TEST=path/to/file_test.rb to run a single file).
test:
	@if [ -n "$(TEST)" ]; then \
		ruby -Ilib:test $(TEST); \
	else \
		ruby -Ilib:test -e 'Dir.glob("test/**/*_test.rb").sort.each { |f| require File.expand_path(f) }'; \
	fi

# Syntax-check every Ruby file.
lint:
	@find lib test examples -name '*.rb' -print0 2>/dev/null | xargs -0 -n1 ruby -c > /dev/null && echo "syntax OK"

format:
	@echo "No auto-formatter configured; following existing style."
