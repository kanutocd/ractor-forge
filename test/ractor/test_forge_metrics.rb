# frozen_string_literal: true

require "test_helper"
require "timeout"

module ForgeMetricsTestSupport
  def self.wait_for_cancellation(context, observed_port, task_id)
    loop do
      context.checkpoint!
      sleep 0.001
    end
  rescue Ractor::Forge::CancellationError => e
    observed_port << [task_id, e.reason]
    raise
  end
end

# rubocop:disable Style/ClassAndModuleChildren
class Ractor::TestForgeMetrics < Minitest::Test
  def test_running_snapshot_reports_queued_and_active_work_during_concurrent_reads
    pool, started, observed = cooperative_pool
    assert_metric_snapshot(pool.metrics, state: :initialized, active_workers: 0)
    futures = assert_queued_running_snapshot(pool, started)
    assert_cancelled_snapshot(pool, observed, futures)
  ensure
    pool&.shutdown
  end

  def test_completed_failed_and_stopped_snapshots_define_service_metrics
    pool = Ractor::Forge::Pool.new(size: 1, capacity: 2, on_error: :continue) do |input|
      sleep 0.01
      raise ArgumentError, "bad input" if input == 2

      input * 2
    end
    assert_completion_and_failure_snapshots(pool)
    assert_stopped_snapshot(pool)
  ensure
    pool&.shutdown
  end

  def test_failed_snapshot_reports_no_active_workers_after_cleanup
    pool = Ractor::Forge::Pool.new(size: 1) { raise ArgumentError, "bad input" }
    pool.start
    assert_raises(Ractor::Forge::TaskError) { pool.submit(1).value }
    pool.shutdown

    snapshot = pool.metrics
    assert_metric_snapshot(snapshot, state: :failed, active_workers: 0)
    assert_equal 1, snapshot[:failed]
    assert_equal 0, snapshot[:in_flight]
  ensure
    pool&.shutdown
  end

  def test_average_service_time_excludes_cancelled_jobs
    metrics = Ractor::Forge::Metrics.new(1)
    metrics.start
    3.times { metrics.submitted }
    metrics.finish(:completed, 0.2)
    metrics.finish(:failed, 0.4)
    metrics.finish(:cancelled, 10.0)

    snapshot = metrics.snapshot(state: :running, queue_depth: 0, in_flight: 0, active_workers: 0)
    assert_in_delta 0.3, snapshot[:average_service_time]
  end

  private

  def assert_queued_running_snapshot(pool, started)
    pool.start
    futures = [pool.submit(1), pool.submit(2), pool.submit(3)]
    assert_equal 1, receive_port(started)

    snapshot = wait_for_active_worker(pool)
    assert_equal 2, snapshot[:queue_depth]
    assert_equal 3, snapshot[:in_flight]
    concurrent_snapshots(pool).each { |sample| assert_metric_invariants(sample) }
    futures
  end

  def assert_cancelled_snapshot(pool, observed, futures)
    pool.cancel(reason: "metrics test")
    futures.each { |future| assert_raises(Ractor::Forge::CancelledError) { future.value } }
    assert_equal [1, "metrics test"], receive_port(observed)
    assert_metric_snapshot(wait_for_active_count(pool, 0), state: :cancelled, active_workers: 0)
    pool.shutdown
    assert_metric_snapshot(pool.metrics, state: :cancelled, active_workers: 0)
  end

  def assert_completion_and_failure_snapshots(pool)
    pool.start
    assert_equal 2, pool.submit(1).value
    completed = wait_for_active_count(pool, 0)
    assert_metric_snapshot(completed, state: :running, active_workers: 0)
    assert_equal 1, completed[:completed]
    assert_operator completed[:average_service_time], :>, 0
    assert_operator completed[:throughput_per_second], :>, 0

    assert_raises(Ractor::Forge::TaskError) { pool.submit(2).value }
    failed = wait_for_active_count(pool, 0)
    assert_metric_snapshot(failed, state: :running, active_workers: 0)
    assert_equal 1, failed[:failed]
  end

  def assert_stopped_snapshot(pool)
    pool.shutdown
    stopped = pool.metrics
    assert_metric_snapshot(stopped, state: :stopped, active_workers: 0)
    assert_equal [1, 1, 0, 0], stopped.values_at(:completed, :failed, :cancelled, :in_flight)
  end

  def cooperative_pool
    started = ::Ractor::Port.new
    observed = ::Ractor::Port.new
    started_port = started
    observed_port = observed
    work = proc do |input, context|
      started_port << input
      ForgeMetricsTestSupport.wait_for_cancellation(context, observed_port, input)
    end
    [Ractor::Forge::Pool.new(size: 1, capacity: 3, &work), started, observed]
  end

  def wait_for_active_worker(pool)
    wait_for_active_count(pool, 1)
  end

  def wait_for_active_count(pool, count)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2
    loop do
      snapshot = pool.metrics
      return snapshot if snapshot[:active_workers] == count
      raise "active worker count did not reach #{count}" if Process.clock_gettime(Process::CLOCK_MONOTONIC) >= deadline

      Thread.pass
    end
  end

  def concurrent_snapshots(pool)
    readers = 4.times.map { Thread.new { 20.times.map { pool.metrics } } }
    readers.flat_map(&:value)
  end

  def assert_metric_snapshot(snapshot, state:, active_workers:)
    assert_predicate snapshot, :frozen?
    assert_equal state, snapshot[:state]
    assert_equal active_workers, snapshot[:active_workers]
    assert_metric_invariants(snapshot)
  end

  def assert_metric_invariants(snapshot)
    assert_operator snapshot[:active_workers], :>=, 0
    assert_operator snapshot[:active_workers], :<=, snapshot[:workers]
    assert_operator snapshot[:queue_depth], :<=, snapshot[:in_flight]
    assert_equal snapshot[:submitted],
                 snapshot.values_at(:completed, :failed, :cancelled, :in_flight).sum
  end

  def receive_port(port)
    Timeout.timeout(2) { port.receive }
  end
end
# rubocop:enable Style/ClassAndModuleChildren
