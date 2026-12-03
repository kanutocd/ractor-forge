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

  def test_multiple_submissions_settle_each_future_once_after_fail_fast
    worker_baseline = Ractor.count
    pool = Ractor::Forge::Pool.new(size: 2, capacity: 2) do |input|
      sleep 0.05
      raise ArgumentError, "failure #{input}"
    end
    pool.start
    futures = [pool.submit(1), pool.submit(2)]

    assert_multiple_submissions_settle_once(futures)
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
    assert_equal 0, error.worker_index
    assert_includes [TypeError.name, Ractor::Error.name], error.original_class
    assert_match "Proc", error.message
    refute_empty error.original_backtrace
    assert_failed_metrics(pool, submitted: 1, failed: 1, cancelled: 0)
  ensure
    pool&.shutdown
  end

  # rubocop:disable Metrics/AbcSize, Metrics/MethodLength
  def test_failed_worker_fails_its_keyed_queue_without_retrying_or_remapping
    factory = Ractor.shareable_proc { |_worker_index| Object.new }
    closer = Ractor.shareable_proc { |_resource| raise "cleanup after worker crash failed" }
    work = Ractor.shareable_proc do |input, _context|
      sleep 0.05 if input == :crash
      raise SystemExit, "worker exited" if input == :crash

      input
    end
    pool = Ractor::Forge::Pool.new(
      size: 2, capacity: 2, worker_resource: { factory:, close: closer }, &work
    )
    key = :partition
    failed = nil
    queued = nil
    pool.start
    failed = pool.submit(:crash, key:)
    queued = pool.submit(:queued, key:)

    error = assert_raises(Ractor::Forge::TaskError) { failed.value }
    assert_equal 1, error.task_id
    assert_equal key.hash % 2, error.worker_index
    assert_equal SystemExit.name, error.original_class
    assert_match "worker exited", error.message
    assert_equal 2, error.secondary_errors.size
    cleanup_errors = error.secondary_errors
    all_cleanup_errors = cleanup_errors.all? { |secondary| secondary.is_a?(Ractor::Forge::CleanupError) }
    assert all_cleanup_errors
    assert_equal [0, 1], cleanup_errors.map(&:worker_index).sort

    queued_error = assert_raises(Ractor::Forge::TaskError) { queued.value }
    assert_equal 2, queued_error.task_id
    assert_equal error.worker_index, queued_error.worker_index
    assert_equal SystemExit.name, queued_error.original_class
    assert_equal :failed, pool.state
    assert_equal({ failed: 2, cancelled: 0, in_flight: 0 }, pool.metrics.slice(:failed, :cancelled, :in_flight))
  ensure
    pool&.shutdown
  end
  # rubocop:enable Metrics/AbcSize, Metrics/MethodLength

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
    assert_kind_of Integer, error.worker_index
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

  def assert_multiple_submissions_settle_once(futures)
    errors = futures.map { |future| capture_error { future.value(timeout: 2) } }
    task_errors, cancellations = errors.partition do |error|
      error.is_a?(Ractor::Forge::TaskError)
    end
    assert_equal [1, futures.size - 1], [task_errors.size, cancellations.size]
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
