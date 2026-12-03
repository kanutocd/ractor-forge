# frozen_string_literal: true

require "test_helper"

def forge_busy_wait(iterations)
  i = 0
  i += 1 while i < iterations
end

class StartupFailingPipeline
  def initialize(entered, continue)
    @entered = entered
    @continue = continue
  end

  def pipe(**)
    self
  end

  def each
    @entered << true
    @continue.pop
    raise "injected pipeline startup failure"
  end
end

# rubocop:disable Style/ClassAndModuleChildren
# rubocop:disable Metrics/ClassLength
class Ractor::TestForgeLifecycle < Minitest::Test
  def test_start_after_running_shutdown_rejects_submissions
    pool = Ractor::Forge::Pool.new(size: 1) { |n| n }
    pool.start
    pool.shutdown

    assert_raises(Ractor::Forge::ClosedError) { pool.submit(5) }
  ensure
    pool&.shutdown
  end

  def test_concurrent_start_allows_only_one_transition
    pool = Ractor::Forge::Pool.new(size: 1) { |n| n }
    starts = 2.times.map { Thread.new { capture_start(pool) } }
    results = starts.map(&:value)

    successful_starts = results.select { |result| result.equal?(pool) }
    rejected_starts = results.select { |result| result.is_a?(Ractor::Forge::StateError) }
    assert_equal 1, successful_starts.size
    assert_equal 1, rejected_starts.size
  ensure
    pool&.shutdown
  end

  def test_pipeline_startup_failure_resolves_accepted_futures_and_joins_dispatcher
    install_failing_pipeline
    pool = Ractor::Forge::Pool.new(size: 2) { |n| n }
    startup_error, future = fail_pool_startup(pool)
    assert_instance_of Ractor::Forge::StartupError, startup_error
    assert_match "injected pipeline startup failure", startup_error.cause.message
    assert_raises(Ractor::Forge::Error) { future.value }
    assert_equal :failed, pool.state
    assert_equal false, pool.instance_variable_get(:@dispatcher).status
  ensure
    @continue_startup << true if @continue_startup
    restore_pipeline
    pool&.shutdown
  end

  # rubocop:disable Metrics/AbcSize, Metrics/CyclomaticComplexity, Metrics/MethodLength, Metrics/PerceivedComplexity
  def test_worker_resource_is_reused_and_closed_inside_each_owner
    events = Ractor::Port.new
    factory = Ractor.shareable_proc do |worker_index|
      events << [:created, worker_index, Ractor.current.object_id]
      [worker_index, Ractor.current.object_id, 0, events]
    end
    closer = Ractor.shareable_proc do |resource|
      resource[3] << [:closed, resource[0], resource[1], Ractor.current.object_id]
    end
    work = Ractor.shareable_proc do |input, context|
      resource = context.resource
      resource[2] += 1
      resource[3] << [:used, input, resource[0], resource[1], Ractor.current.object_id, resource[2]]
      [resource[0], resource[1], resource[2], Ractor.current.object_id]
    end
    pool = Ractor::Forge::Pool.new(
      size: 3, capacity: 24, worker_resource: { factory:, close: closer }, &work
    )

    pool.start
    startup_events = 3.times.map { events.receive }
    assert startup_events.all? { |event| event[0] == :created }, "start must wait for every worker resource"
    results = 24.times.map { |input| pool.submit(input).value }
    pool.shutdown

    observed = startup_events
    observed << events.receive until observed.count { |event| event[0] == :closed } == 3
    created = observed.select { |event| event[0] == :created }
    used = observed.select { |event| event[0] == :used }
    closed = observed.select { |event| event[0] == :closed }

    assert_equal 3, created.size
    assert_equal 24, used.size
    assert_equal 3, closed.size
    assert used.all? { |event| event[3] == event[4] }, "resource use must stay in its owner Ractor"
    assert closed.all? { |event| event[2] == event[3] }, "resource cleanup must stay in its owner Ractor"
    assert_equal 3, results.map(&:first).uniq.size
    assert_equal 3, results.group_by(&:first).values.map { |rows| rows.map { |row| row[2] }.max }.size
  ensure
    pool&.shutdown
  end
  # rubocop:enable Metrics/AbcSize, Metrics/CyclomaticComplexity, Metrics/MethodLength, Metrics/PerceivedComplexity

  # rubocop:disable Metrics/AbcSize, Metrics/MethodLength
  def test_worker_resource_setup_failure_closes_resources_from_ready_workers
    events = Ractor::Port.new
    factory = Ractor.shareable_proc do |worker_index|
      raise "resource setup failed" if worker_index == 1

      events << [:created, worker_index, Ractor.current.object_id]
      [worker_index, Ractor.current.object_id, events]
    end
    closer = Ractor.shareable_proc do |resource|
      resource[2] << [:closed, resource[0], resource[1], Ractor.current.object_id]
    end
    work = Ractor.shareable_proc { |_input, context| context.resource }
    pool = Ractor::Forge::Pool.new(size: 3, worker_resource: { factory:, close: closer }, &work)

    error = assert_raises(Ractor::Forge::StartupError) { pool.start }
    assert_match "resource setup failed", error.cause.message
    assert_equal :failed, pool.state
    observed_statuses = 2.times.map { events.receive.first }
    assert_equal %i[created closed], observed_statuses
  ensure
    shutdown_quietly(pool)
  end
  # rubocop:enable Metrics/AbcSize, Metrics/MethodLength

  # rubocop:disable Metrics/AbcSize
  def test_worker_resource_cleanup_failure_fails_shutdown
    factory = Ractor.shareable_proc { |_worker_index| Object.new }
    closer = Ractor.shareable_proc { |_resource| raise "resource close failed" }
    work = Ractor.shareable_proc { |input, context| [input, context.resource.class.name] }
    pool = Ractor::Forge::Pool.new(size: 1, worker_resource: { factory:, close: closer }, &work)
    pool.start
    assert_equal [1, "Object"], pool.submit(1).value

    error = assert_raises(Ractor::Forge::CleanupError) { pool.shutdown }
    assert_equal 0, error.worker_index
    assert_equal :failed, pool.state
    assert_match "resource close failed", error.message
  ensure
    shutdown_quietly(pool)
  end
  # rubocop:enable Metrics/AbcSize

  # rubocop:disable Metrics/AbcSize, Metrics/MethodLength
  def test_worker_resource_is_closed_when_pool_is_cancelled
    events = Ractor::Port.new
    factory = Ractor.shareable_proc do |worker_index|
      events << [:created, worker_index, Ractor.current.object_id]
      [worker_index, Ractor.current.object_id, events]
    end
    closer = Ractor.shareable_proc do |resource|
      resource[2] << [:closed, resource[0], resource[1], Ractor.current.object_id]
    end
    work = Ractor.shareable_proc { |_input, context| context.resource }
    pool = Ractor::Forge::Pool.new(size: 2, worker_resource: { factory:, close: closer }, &work)

    pool.start
    observed_statuses = 2.times.map { events.receive.first }
    assert_equal %i[created created], observed_statuses
    assert_same pool, pool.cancel(reason: "test cancellation")
    closed = 2.times.map { events.receive }

    assert(closed.all? { |event| event[0] == :closed })
    assert(closed.all? { |event| event[2] == event[3] })
    assert_equal :cancelled, pool.state
  ensure
    shutdown_quietly(pool)
  end
  # rubocop:enable Metrics/AbcSize, Metrics/MethodLength

  def test_resource_cleanup_failure_during_cancellation_is_reported
    factory = Ractor.shareable_proc { |_worker_index| Object.new }
    closer = Ractor.shareable_proc { |_resource| raise "cancel cleanup failed" }
    work = Ractor.shareable_proc { |_input, context| context.resource }
    pool = Ractor::Forge::Pool.new(size: 1, worker_resource: { factory:, close: closer }, &work)
    pool.start

    error = assert_raises(Ractor::Forge::CleanupError) { pool.cancel }
    assert_match "cancel cleanup failed", error.message
    assert_equal :cancelled, pool.state
  ensure
    shutdown_quietly(pool)
  end

  def test_resource_configuration_must_be_shareable_and_context_aware
    unshareable_factory = proc { |_worker_index| Object.new }
    assert_raises(ArgumentError) do
      Ractor::Forge::Pool.new(size: 1, worker_resource: { factory: unshareable_factory }) do |input, _context|
        input
      end
    end
    factory = Ractor.shareable_proc { |_worker_index| Object.new }
    assert_raises(ArgumentError) do
      Ractor::Forge::Pool.new(size: 1, worker_resource: { factory: }) { |input| input }
    end
  end

  # rubocop:disable Metrics/AbcSize, Metrics/MethodLength
  def test_job_failure_remains_primary_when_resource_cleanup_also_fails
    factory = Ractor.shareable_proc { |_worker_index| Object.new }
    closer = Ractor.shareable_proc { |_resource| raise "secondary cleanup failure" }
    work = Ractor.shareable_proc do |_input, _context|
      raise "primary job failure"
    end
    pool = Ractor::Forge::Pool.new(
      size: 1, on_error: :continue, worker_resource: { factory:, close: closer }, &work
    )
    pool.start
    future = pool.submit(:work)

    task_error = assert_raises(Ractor::Forge::TaskError) { future.value }
    assert_match "primary job failure", task_error.message
    assert_same pool, pool.shutdown
    assert_equal :failed, pool.state
    assert_equal 1, task_error.secondary_errors.size
    assert_instance_of Ractor::Forge::CleanupError, task_error.secondary_errors.first
  ensure
    shutdown_quietly(pool)
  end
  # rubocop:enable Metrics/AbcSize, Metrics/MethodLength

  def test_concurrent_shutdown_wakes_a_submitter_waiting_for_capacity
    pool = Ractor::Forge::Pool.new(size: 1, capacity: 1) do |n|
      forge_busy_wait(20_000_000)
      n
    end
    pool.start
    pool.submit(1)
    submitter = waiting_submitter(pool)
    assert_equal "sleep", submitter.status, "submitter should wait for capacity"

    shutdowns = 2.times.map { Thread.new { pool.shutdown } }
    shutdowns.each(&:value)
    assert_instance_of Ractor::Forge::ClosedError, submitter.value
    assert_equal :stopped, pool.state
  ensure
    pool&.shutdown
  end

  private

  def shutdown_quietly(pool)
    pool&.shutdown
  rescue Ractor::Forge::Error
    nil
  end

  def install_failing_pipeline
    @original_stream = Ractor::Pipeline.method(:stream)
    @pipeline_entered = Queue.new
    @continue_startup = Queue.new
    entered = @pipeline_entered
    continue = @continue_startup
    Ractor::Pipeline.define_singleton_method(:stream) do |_source|
      StartupFailingPipeline.new(entered, continue)
    end
  end

  def capture_start(pool)
    pool.start
  rescue Ractor::Forge::StartupError, Ractor::Forge::StateError => e
    e
  end

  def fail_pool_startup(pool)
    starter = Thread.new { capture_start(pool) }
    @pipeline_entered.pop
    future = pool.submit(11)
    @continue_startup << true
    [starter.value, future]
  end

  def waiting_submitter(pool)
    ready = Queue.new
    submitter = Thread.new do
      ready << true
      pool.submit(2)
    rescue Ractor::Forge::ClosedError => e
      e
    end
    ready.pop
    wait_until_sleep(submitter)
    submitter
  end

  def wait_until_sleep(thread)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 2
    Thread.pass until thread.status == "sleep" || Process.clock_gettime(Process::CLOCK_MONOTONIC) >= deadline
  end

  def restore_pipeline
    return unless @original_stream

    Ractor::Pipeline.define_singleton_method(:stream, @original_stream)
  end
end
# rubocop:enable Metrics/ClassLength
# rubocop:enable Style/ClassAndModuleChildren
