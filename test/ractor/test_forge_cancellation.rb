# frozen_string_literal: true

require "test_helper"
require "timeout"

# Shareable work helper for exercising a context at a cancellation checkpoint.
module ForgeCancellationTestSupport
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
class Ractor::TestForgeCancellation < Minitest::Test
  def test_cancel_before_start_is_terminal_and_idempotent
    pool = Ractor::Forge::Pool.new(size: 1) { |input| input }

    assert_same pool, pool.cancel(reason: "not needed")
    assert_same pool, pool.cancel(reason: "ignored")
    assert_equal :cancelled, pool.state
    assert_raises(Ractor::Forge::StateError) { pool.start }
    assert_raises(Ractor::Forge::ClosedError) { pool.submit(1) }
    assert_equal 0, pool.metrics[:submitted]
  ensure
    pool&.shutdown
  end

  def test_cancel_stops_queued_work_and_cooperatively_signals_running_work
    pool, started, observed_reason = cooperative_pool(size: 1, capacity: 3, on_error: :continue)
    pool.start
    futures = [pool.submit(1), pool.submit(2), pool.submit(3)]
    assert_equal 1, receive_port(started).first

    assert_same pool, pool.cancel(reason: "maintenance")
    assert_equal [1, "maintenance"], receive_port(observed_reason)
    assert_queued_tasks_never_started(started)
    assert_cancelled_futures(futures, "maintenance")
    assert_equal :cancelled, pool.state
    assert_same pool, pool.cancel(reason: "ignored")
  ensure
    pool&.shutdown
  end

  def test_fail_fast_outcome_cancels_an_active_task_context
    pool, started, observed_reason = cooperative_pool(size: 1, capacity: 2)
    pool.start
    failed = start_cooperative_task(pool, started)
    queued = pool.submit(2)
    pool.__send__(:receive_outcome, [:error, 1, ArgumentError.name, "primary failure", [], 0.0])

    assert_primary_failure(failed)
    assert_cancelled(queued)
    assert_failed_context_cancelled(pool, observed_reason, task_id: 1)
  ensure
    pool&.shutdown
  end

  def test_cancel_signals_every_active_task_context
    pool, started, observed_reason = all_contexts_cooperative_pool
    pool.start
    futures = 5.times.map { |index| pool.submit(index + 1) }
    started_tasks = 2.times.map { receive_port(started) }
    assert_equal 2, started_tasks.uniq.size

    pool.cancel(reason: "maintenance")
    assert_all_active_tasks_observed_cancellation(started, observed_reason, started_tasks)
    assert_cancelled_futures(futures, "maintenance")
  ensure
    pool&.shutdown
  end

  private

  def start_cooperative_task(pool, started)
    future = pool.submit(1)
    assert_equal 1, receive_port(started).first
    future
  end

  def assert_primary_failure(future)
    error = assert_raises(Ractor::Forge::TaskError) { future.value(timeout: 2) }
    assert_equal "primary failure", error.message[/primary failure/]
  end

  def assert_cancelled(future)
    assert_raises(Ractor::Forge::CancelledError) { future.value(timeout: 2) }
  end

  def cooperative_pool(size:, capacity:, on_error: :fail_fast)
    started = ::Ractor::Port.new
    observed_reason = ::Ractor::Port.new
    work = cooperative_work(started, observed_reason)
    pool = Ractor::Forge::Pool.new(size:, capacity:, on_error:, &work)
    [pool, started, observed_reason]
  end

  def all_contexts_cooperative_pool
    started = ::Ractor::Port.new
    observed_reason = ::Ractor::Port.new
    started_port = started
    observed_port = observed_reason
    work = proc do |input, context|
      started_port << input
      ForgeCancellationTestSupport.wait_for_cancellation(context, observed_port, input)
    end
    pool = Ractor::Forge::Pool.new(size: 3, capacity: 5, on_error: :continue, &work)
    [pool, started, observed_reason]
  end

  def cooperative_work(started, observed_reason)
    started_port = started
    observed_port = observed_reason
    proc do |input, context|
      started_port << [input, nil]

      if input == 1
        ForgeCancellationTestSupport.wait_for_cancellation(context, observed_port, input)
      else
        input
      end
    end
  end

  def assert_failed_context_cancelled(pool, observed_reason, task_id:)
    observed_task_id, reason = receive_port(observed_reason)
    assert_equal task_id, observed_task_id
    assert_equal "task #{task_id} failed", reason
    assert_equal :failed, pool.state
  end

  def receive_port(port)
    Timeout.timeout(2) { port.receive }
  end

  def collect_port_messages(port)
    messages = []
    loop { messages << Timeout.timeout(0.05) { port.receive } }
  rescue Timeout::Error
    messages
  end

  def assert_all_active_tasks_observed_cancellation(started, observed_reason, started_tasks)
    started_tasks.concat(collect_port_messages(started))
    observations = collect_port_messages(observed_reason)
    assert_equal started_tasks.sort, observations.map(&:first).sort
    assert_equal ["maintenance"], observations.map(&:last).uniq
  end

  def assert_queued_tasks_never_started(port)
    assert_raises(Timeout::Error) { Timeout.timeout(0.05) { port.receive } }
  end

  def assert_cancelled_futures(futures, reason)
    futures.each do |future|
      error = assert_raises(Ractor::Forge::CancelledError) { future.value(timeout: 2) }
      assert_equal reason, error.reason
    end
  end
end
# rubocop:enable Style/ClassAndModuleChildren
