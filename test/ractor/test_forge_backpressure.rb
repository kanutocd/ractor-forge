# frozen_string_literal: true

require "test_helper"
require "timeout"

# rubocop:disable Style/ClassAndModuleChildren
class Ractor::TestForgeBackpressure < Minitest::Test
  CAPACITY = 4
  TASK_COUNT = 32
  WORK_DURATION = 0.15

  def test_global_capacity_bounds_single_lane_pipeline_buffering
    start_slow_pool
    start_producer
    await_initial_capacity
    assert_submission_is_blocked
    process_all_tasks
    assert_all_tasks_completed
  ensure
    @pool&.shutdown
    @producer&.join
  end

  private

  def start_slow_pool
    @started = ::Ractor::Port.new
    started = @started
    @pool = Ractor::Forge::Pool.new(size: 1, capacity: CAPACITY, on_error: :continue) do |input|
      started << input
      sleep WORK_DURATION
      input
    end
    @pool.start
  end

  def start_producer
    @accepted = Queue.new
    @fifth_submit_attempted = Queue.new
    @producer = Thread.new do
      1.upto(TASK_COUNT) do |input|
        @fifth_submit_attempted << true if input == CAPACITY + 1
        @accepted << [input, @pool.submit(input)]
      end
    rescue Ractor::Forge::ClosedError
      # Pool teardown releases the producer if an assertion fails.
    end
  end

  def await_initial_capacity
    @initial_futures = CAPACITY.times.map { @accepted.pop }.to_h
    @fifth_submit_attempted.pop
    wait_until_sleeping(@producer)
    assert_equal 1, receive_started(@started)
    wait_until_input_queue_drained(@pool)
  end

  def assert_submission_is_blocked
    assert_bounded_snapshot(@pool)
    assert_equal CAPACITY, @pool.metrics[:in_flight]
    assert_nil @pool.submit(-1, timeout: 0)
    assert_equal CAPACITY, @pool.metrics[:submitted]
  end

  def process_all_tasks
    1.upto(TASK_COUNT) do |input|
      assert_equal input, receive_started(@started) unless input == 1
      assert_bounded_snapshot(@pool)
      assert_equal input, future_for(input).value(timeout: 2)
    end
  end

  def future_for(input)
    return @initial_futures.fetch(input) if input <= CAPACITY

    accepted_input, future = @accepted.pop
    assert_equal input, accepted_input
    future
  end

  def assert_all_tasks_completed
    @producer.join
    @pool.shutdown
    assert_equal TASK_COUNT, @pool.metrics[:submitted]
    assert_equal TASK_COUNT, @pool.metrics[:completed]
    assert_equal 0, @pool.metrics[:in_flight]
  end

  def receive_started(port)
    Timeout.timeout(2) { port.receive }
  end

  def wait_until_sleeping(thread)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2
    Thread.pass until thread.status == "sleep" || Process.clock_gettime(Process::CLOCK_MONOTONIC) >= deadline
    assert_equal "sleep", thread.status, "producer should block when all capacity slots are occupied"
  end

  def wait_until_input_queue_drained(pool)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2
    Thread.pass while pool.metrics[:queue_depth].positive? && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
    assert_equal 0, pool.metrics[:queue_depth], "the feeder should move queued tasks into the single-lane pipeline link"
  end

  def assert_bounded_snapshot(pool)
    snapshot = pool.metrics
    assert_operator snapshot[:in_flight], :<=, CAPACITY
    assert_operator snapshot[:queue_depth], :<=, snapshot[:in_flight]
    assert_equal snapshot[:submitted],
                 snapshot.values_at(:completed, :failed, :cancelled, :in_flight).sum
  end
end
# rubocop:enable Style/ClassAndModuleChildren
