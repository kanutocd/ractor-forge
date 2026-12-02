# frozen_string_literal: true

require "test_helper"

# Ractor is a class in Ruby, so this namespace must use compact syntax.
# rubocop:disable Style/ClassAndModuleChildren
class Ractor::TestForge < Minitest::Test
  def test_that_it_has_a_version_number
    refute_nil ::Ractor::Forge::VERSION
  end

  def test_pool_requires_explicit_start_and_drains_on_shutdown
    pool = Ractor::Forge::Pool.new(size: 2, capacity: 4) { |n| n * n }
    assert_equal :initialized, pool.state
    assert_raises(Ractor::Forge::StateError) { pool.submit(1) }

    pool.start
    assert_pool_state(pool, :running)
    futures = [2, 3, 4].map { |n| pool.submit(n) }

    pool.shutdown
    assert_equal [4, 9, 16], futures.map(&:value).sort
    assert_equal :stopped, pool.state
    assert_raises(Ractor::Forge::StateError) { pool.start }
  ensure
    pool&.shutdown
  end

  def test_fail_fast_is_the_default_and_cancels_other_futures
    pool = Ractor::Forge::Pool.new(size: 1, capacity: 2) do |n|
      raise ArgumentError, "bad input" if n == 2

      n * 2
    end
    pool.start
    bad = pool.submit(2)
    pending = pool.submit(3)

    assert_task_error(bad)
    assert_raises(Ractor::Forge::CancelledError) { pending.value }
    assert_equal :failed, pool.state
    assert_metric_counts(pool, submitted: 2, completed: 0, failed: 1, cancelled: 1)
  ensure
    pool&.shutdown
  end

  def test_continue_policy_is_opt_in_and_counts_terminal_outcomes
    pool = Ractor::Forge::Pool.new(size: 1, capacity: 4, on_error: :continue) do |n|
      raise ArgumentError, "bad input" if n == 2

      n * 2
    end
    pool.start
    good = pool.submit(3)
    bad = pool.submit(2)
    after_error = pool.submit(4)

    assert_equal 6, good.value
    assert_task_error(bad)
    assert_equal 8, after_error.value
    pool.shutdown

    assert_metric_counts(pool, submitted: 3, completed: 2, failed: 1, cancelled: 0)
  ensure
    pool&.shutdown
  end

  def test_shutdown_before_start_is_idempotent
    pool = Ractor::Forge::Pool.new(size: 1) { |n| n }
    pool.shutdown
    pool.shutdown

    assert_equal :stopped, pool.state
    assert_raises(Ractor::Forge::ClosedError) { pool.submit(1) }
    assert_equal 0, pool.metrics[:submitted]
  ensure
    pool&.shutdown
  end

  def test_size_reader_and_close_alias
    pool = Ractor::Forge::Pool.new(size: 2) { |n| n }
    assert_equal 2, pool.size
    pool.start
    future = pool.submit(7)

    assert_same pool, pool.close
    assert_equal 7, future.value
    assert_equal :stopped, pool.state
    assert_same pool, pool.close
  ensure
    pool&.close
  end

  def test_capacity_applies_backpressure_until_a_future_completes
    pool = Ractor::Forge::Pool.new(size: 1, capacity: 1, on_error: :continue) { |n| n }
    pool.start
    first = pool.submit(1)

    assert_nil pool.submit(2, timeout: 0)
    assert_equal 1, first.value
    refute_nil pool.submit(2, timeout: 1)
    pool.shutdown
    assert_metric_counts(pool, submitted: 2, completed: 2, failed: 0, cancelled: 0)
  ensure
    pool&.shutdown
  end

  def test_shutdown_rejects_new_work_and_is_idempotent
    pool = Ractor::Forge::Pool.new(size: 1, capacity: 1) { |n| n }
    pool.shutdown
    pool.shutdown

    assert_raises(Ractor::Forge::ClosedError) { pool.submit(1) }
    assert_equal :stopped, pool.state
  ensure
    pool&.shutdown
  end

  def test_non_shareable_work_block_is_rejected_at_construction
    mutable = String.new("mutable")

    assert_raises(Ractor::IsolationError) do
      Ractor::Forge::Pool.new(size: 1) { |value| mutable + value.to_s }
    end
  end

  def test_invalid_error_policy_is_rejected
    assert_raises(ArgumentError) do
      Ractor::Forge::Pool.new(size: 1, on_error: :retry) { |value| value }
    end
  end

  private

  def assert_metric_counts(pool, submitted:, completed:, failed:, cancelled:)
    metrics = pool.metrics
    assert_equal({ submitted:, completed:, failed:, cancelled:, in_flight: 0 },
                 metrics.slice(:submitted, :completed, :failed, :cancelled, :in_flight))
    assert_equal submitted, metrics.values_at(:completed, :failed, :cancelled, :in_flight).sum
  end

  def assert_task_error(future)
    error = assert_raises(Ractor::Forge::TaskError) { future.value }
    assert_equal ArgumentError.name, error.original_class
    assert_match "bad input", error.message
    assert_kind_of Integer, error.task_id
  end

  def assert_pool_state(pool, state)
    assert_equal state, pool.state
  end
end
# rubocop:enable Style/ClassAndModuleChildren
