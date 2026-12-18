# frozen_string_literal: true

require_relative "test_helper"

class ChannelsTest < Minitest::Test
  C = LangGraph::Channels

  def test_last_value_channel
    ch = C::LastValue.new(key: :x)
    refute ch.is_available?
    assert_raises(LangGraph::EmptyChannelError) { ch.get }
    assert ch.update([1])
    assert_equal 1, ch.get
    assert_equal 1, ch.checkpoint
    assert_raises(LangGraph::InvalidUpdateError) { ch.update([2, 3]) }
    assert_equal 2, ch.update([2]) && ch.get
    copy = ch.copy
    copy.update([9])
    assert_equal 2, ch.get
    assert_equal 9, copy.get
  end

  def test_last_value_accepts_empty_update_as_noop
    ch = C::LastValue.new(key: :x)
    refute ch.update([])
    refute ch.update([nil]) == false # nil is a valid value
    assert_nil ch.get
    assert ch.is_available?
  end

  def test_ephemeral_value_clears_on_empty_update
    ch = C::EphemeralValue.new(key: :e)
    assert ch.update(["a"])
    assert_equal "a", ch.get
    assert ch.update([])
    refute ch.is_available?
    assert ch.update(["a"])
    assert_raises(LangGraph::InvalidUpdateError) { ch.update(["a", "b"]) }
    ch2 = C::EphemeralValue.new(key: :e, guard: false)
    assert ch2.update(["a", "b"])
    assert_equal "b", ch2.get
  end

  def test_any_value_channel
    ch = C::AnyValue.new(key: :a)
    refute ch.update([])
    assert ch.update([1, 2])
    assert_equal 2, ch.get
    assert ch.update([])
    refute ch.is_available?
  end

  def test_untracked_value_never_checkpoints
    ch = C::UntrackedValue.new(key: :u)
    ch.update([42])
    assert_equal 42, ch.get
    assert_equal LangGraph::MISSING, ch.checkpoint
    restored = ch.from_checkpoint(ch.checkpoint)
    refute restored.is_available?
  end

  def test_topic_accumulate_and_pubsub
    ch = C::Topic.new(key: :t)
    assert ch.update(["a", ["b", "c"]])
    assert_equal %w[a b c], ch.get
    # non accumulating: cleared at next step, then receives new values
    assert ch.update(["d"])
    assert_equal ["d"], ch.get
    assert_equal [], ch.update([]) ? [] : []
    refute ch.update([])
  end

  def test_topic_accumulates_when_configured
    ch = C::Topic.new(key: :t, accumulate: true)
    ch.update(["a"])
    ch.update([["b", "c"]])
    assert_equal %w[a b c], ch.get
  end

  def test_binary_operator_aggregate_reducer
    ch = C::BinaryOperatorAggregate.new(key: :total, reducer: :+, default: 0)
    assert_equal 0, ch.get
    assert ch.update([1, 2, 3])
    assert_equal 6, ch.get
    restored = ch.from_checkpoint(ch.checkpoint)
    assert_equal 6, restored.get
  end

  def test_binary_operator_aggregate_starts_missing_without_default
    ch = C::BinaryOperatorAggregate.new(key: :xs, reducer: ->(a, b) { a + b })
    refute ch.is_available?
    ch.update([[1, 2]])
    assert_equal [1, 2], ch.get
    ch.update([[3]])
    assert_equal [1, 2, 3], ch.get
  end

  def test_binary_operator_aggregate_overwrite
    ch = C::BinaryOperatorAggregate.new(key: :xs, reducer: :+, default: -> { [] })
    ch.update([["a"]])
    ch.update([LangGraph::Overwrite.new(["b"])])
    assert_equal ["b"], ch.get
    ch.update([{ "__overwrite__": ["c"] }])
    assert_equal ["c"], ch.get
    ch.update([{ "type" => "__overwrite__", "value" => ["d"] }])
    assert_equal ["d"], ch.get
  end

  def test_binary_operator_aggregate_rejects_multiple_overwrites
    ch = C::BinaryOperatorAggregate.new(key: :xs, reducer: :+, default: -> { [] })
    assert_raises(LangGraph::InvalidUpdateError) do
      ch.update([LangGraph::Overwrite.new([1]), LangGraph::Overwrite.new([2])])
    end
  end

  def test_named_barrier_value
    ch = C::NamedBarrierValue.new(key: :join, names: %i[a b])
    refute ch.is_available?
    assert ch.update([:a])
    refute ch.is_available?
    assert ch.update([:b])
    assert ch.is_available?
    assert_nil ch.get
    assert ch.consume
    refute ch.is_available?
    assert_raises(LangGraph::InvalidUpdateError) { ch.update([:c]) }
  end

  def test_named_barrier_after_finish
    ch = C::NamedBarrierValueAfterFinish.new(key: :join, names: %i[a b])
    ch.update([:a])
    ch.update([:b])
    refute ch.is_available?
    assert ch.finish
    assert ch.is_available?
    assert ch.consume
    refute ch.is_available?
  end

  def test_last_value_after_finish
    ch = C::LastValueAfterFinish.new(key: :lv)
    ch.update([1])
    refute ch.is_available?
    assert ch.finish
    assert_equal 1, ch.get
    assert ch.consume
    refute ch.is_available?
  end

  def test_channel_from_checkpoint_and_missing_handling
    ch = C::LastValue.new(key: :x)
    assert_equal LangGraph::MISSING, ch.checkpoint
    restored = ch.from_checkpoint(LangGraph::MISSING)
    refute restored.is_available?
    restored = ch.from_checkpoint(5)
    assert_equal 5, restored.get
  end
end
