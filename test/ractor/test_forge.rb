# frozen_string_literal: true

require "test_helper"

# Ractor is a class in Ruby, so this namespace must use compact syntax.
# rubocop:disable Style/ClassAndModuleChildren
class Ractor::TestForge < Minitest::Test
  def test_that_it_has_a_version_number
    refute_nil ::Ractor::Forge::VERSION
  end

  def test_pool_runs_jobs_and_returns_futures
    pool = Ractor::Forge::Pool.new(size: 2, capacity: 4) { |n| n * n }
    futures = [2, 3, 4].map { |n| pool.submit(n) }

    pool.shutdown
    assert_equal [4, 9, 16], futures.map(&:value).sort
    assert_equal :stopped, pool.state
  ensure
    pool&.shutdown
  end

  def test_task_errors_are_isolated_to_their_future
    pool = Ractor::Forge::Pool.new(size: 2, capacity: 4) do |n|
      raise ArgumentError, "bad input" if n == 2

      n * 2
    end
    good = pool.submit(3)
    bad = pool.submit(2)

    assert_equal 6, good.value
    error = assert_raises(Ractor::Forge::TaskError) { bad.value }
    assert_equal ArgumentError.name, error.original_class
    assert_match "bad input", error.message
    assert_kind_of Integer, error.task_id
    pool.shutdown
  ensure
    pool&.shutdown
  end

  def test_capacity_applies_backpressure_until_a_future_completes
    pool = Ractor::Forge::Pool.new(size: 1, capacity: 1) { |n| n }
    first = pool.submit(1)

    assert_nil pool.submit(2, timeout: 0)
    assert_equal 1, first.value
    refute_nil pool.submit(2, timeout: 1)
    pool.shutdown
    assert_equal 2, pool.metrics[:accepted]
    assert_equal 2, pool.metrics[:completed]
    assert_equal 0, pool.metrics[:in_flight]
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
end
# rubocop:enable Style/ClassAndModuleChildren
