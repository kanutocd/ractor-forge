# frozen_string_literal: true

require "test_helper"
require "timeout"

# rubocop:disable Style/ClassAndModuleChildren
class Ractor::TestForgeFailure < Minitest::Test
  def test_fail_fast_is_default_and_cancels_queued_futures
    started = ::Ractor::Port.new
    started_port = started
    pool = Ractor::Forge::Pool.new(size: 1, capacity: 2) do |input|
      started_port << input
      raise ArgumentError, "bad input" if input == 2

      input * 2
    end
    pool.start
    failed = pool.submit(2)
    pending = pool.submit(3)

    assert_task_error(failed)
    assert_raises(Ractor::Forge::CancelledError) { pending.value }
    assert_only_started_task(started, 2)
    assert_failed_metrics(pool, submitted: 2, failed: 1, cancelled: 1)
  ensure
    pool&.shutdown
  end

  def test_multiple_concurrent_failures_settle_each_future_once
    worker_baseline = Ractor.count
    started = ::Ractor::Port.new
    started_port = started
    pool = Ractor::Forge::Pool.new(size: 2, capacity: 2) do |input|
      started_port << input
      sleep 0.05
      raise ArgumentError, "failure #{input}"
    end
    pool.start
    futures = [pool.submit(1), pool.submit(2)]

    assert_concurrent_failures_settle_once(started, futures)
    assert_failed_metrics(pool, submitted: 2, failed: 1, cancelled: 1)
    pool.shutdown
    assert_ractors_return_to(worker_baseline)
  ensure
    pool&.shutdown
  end

  def test_uncopyable_result_is_reported_with_its_task_id
    pool = Ractor::Forge::Pool.new(size: 1) { |_input| proc {} }
    pool.start
    future = pool.submit(1)

    error = assert_raises(Ractor::Forge::TaskError) { future.value }
    assert_equal 1, error.task_id
    assert_equal TypeError.name, error.original_class
    assert_match "allocator undefined for Proc", error.message
    refute_empty error.original_backtrace
    assert_failed_metrics(pool, submitted: 1, failed: 1, cancelled: 0)
  ensure
    pool&.shutdown
  end

  def test_failure_wakes_submitter_waiting_for_capacity
    pool = Ractor::Forge::Pool.new(size: 1, capacity: 1) do |input|
      sleep 0.1
      raise ArgumentError, "bad input" if input == 1

      input
    end
    pool.start
    failed = pool.submit(1)
    submitter = blocked_submitter(pool)

    assert_task_error(failed)
    assert_instance_of Ractor::Forge::ClosedError, submitter.value
    assert_failed_metrics(pool, submitted: 1, failed: 1, cancelled: 0)
  ensure
    pool&.shutdown
    submitter&.join
  end

  private

  def blocked_submitter(pool)
    submitter = Thread.new do
      pool.submit(2)
    rescue Ractor::Forge::ClosedError => e
      e
    end
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2
    Thread.pass until submitter.status == "sleep" || Process.clock_gettime(Process::CLOCK_MONOTONIC) >= deadline
    assert_equal "sleep", submitter.status, "submitter should wait while capacity is occupied"
    submitter
  end

  def assert_task_error(future)
    error = assert_raises(Ractor::Forge::TaskError) { future.value }
    assert_equal ArgumentError.name, error.original_class
    assert_match "bad input", error.message
    assert_kind_of Integer, error.task_id
    refute_empty error.original_backtrace
  end

  def assert_failed_metrics(pool, submitted:, failed:, cancelled:)
    assert_equal :failed, pool.state
    metrics = pool.metrics
    assert_equal({ submitted:, completed: 0, failed:, cancelled:, in_flight: 0 },
                 metrics.slice(:submitted, :completed, :failed, :cancelled, :in_flight))
  end

  def capture_error
    yield
  rescue StandardError => e
    e
  end

  def assert_concurrent_failures_settle_once(started, futures)
    assert_equal [1, 2], 2.times.map { receive_port(started) }.sort
    errors = futures.map { |future| capture_error { future.value(timeout: 2) } }
    task_errors, cancellations = errors.partition do |error|
      error.is_a?(Ractor::Forge::TaskError)
    end
    assert_equal [1, 1], [task_errors.size, cancellations.size]
  end

  def receive_port(port)
    Timeout.timeout(2) { port.receive }
  end

  def refute_port_message(port)
    assert_raises(Timeout::Error) { Timeout.timeout(0.05) { port.receive } }
  end

  def assert_only_started_task(port, task_id)
    assert_equal task_id, receive_port(port)
    refute_port_message(port)
  end

  def assert_ractors_return_to(count)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 5
    loop do
      GC.start
      break if Ractor.count <= count || Process.clock_gettime(Process::CLOCK_MONOTONIC) >= deadline

      sleep 0.01
    end
    assert_operator Ractor.count, :<=, count, "failed pool should release its worker Ractors"
  end
end
# rubocop:enable Style/ClassAndModuleChildren
