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

  # rubocop:disable Metrics/AbcSize, Metrics/MethodLength
  def test_worker_setup_failure_settles_keyed_future_with_task_and_worker_identity
    setup_events = Ractor::Port.new
    factory = Ractor.shareable_proc do |worker_index|
      if worker_index == 1
        setup_events << worker_index
        sleep 0.05
        raise "setup failed"
      end

      Object.new
    end
    work = Ractor.shareable_proc { |input, _context| input }
    pool = Ractor::Forge::Pool.new(size: 2, worker_resource: { factory: }, &work)
    starter = Thread.new { capture_start(pool) }
    assert_equal 1, setup_events.receive
    key = (0..100).find { |candidate| candidate.hash.odd? }
    future = pool.submit(:work, key:)

    startup_error = starter.value
    assert_instance_of Ractor::Forge::StartupError, startup_error
    assert_equal 1, startup_error.cause.worker_index
    task_error = assert_raises(Ractor::Forge::TaskError) { future.value }
    assert_equal 1, task_error.task_id
    assert_equal 1, task_error.worker_index
    assert_equal RuntimeError.name, task_error.original_class
    assert_match "setup failed", task_error.message
    assert_equal :failed, pool.state
    assert_equal 1, pool.metrics[:failed]
  ensure
    pool&.shutdown
  end
  # rubocop:enable Metrics/AbcSize, Metrics/MethodLength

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
    assert_same error, assert_raises(Ractor::Forge::CleanupError) { pool.shutdown }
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
    assert_same pool, pool.shutdown
    assert_same pool, pool.shutdown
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

  # rubocop:disable Metrics/AbcSize, Metrics/CyclomaticComplexity, Metrics/MethodLength, Metrics/PerceivedComplexity
  def test_keyed_submissions_keep_affinity_and_per_key_order
    factory = Ractor.shareable_proc { |worker_index| [worker_index, 0] }
    work = Ractor.shareable_proc do |input, context|
      context.resource[1] += 1
      [input, context.resource[0], context.resource[1]]
    end
    pool = Ractor::Forge::Pool.new(
      size: 4, capacity: 32, worker_resource: { factory: }, &work
    )
    pool.start

    submissions = 24.times.map do |sequence|
      key = sequence.even? ? :even : :odd
      [key, sequence, pool.submit(sequence, key:)]
    end
    results = submissions.map { |key, sequence, future| [key, sequence, future.value] }

    %i[even odd].each do |key|
      rows = results.select { |row| row[0] == key }
      submitted_sequences = rows.map { |row| row[1] }
      completed_sequences = rows.map { |row| row[2][0] }
      assert_equal submitted_sequences, completed_sequences
      assert_equal 1, rows.map { |row| row[2][1] }.uniq.size
      executions = rows.map { |row| row[2][2] }
      assert_equal executions.sort, executions
      assert_equal key == :even, rows.first[2][1] == :even.hash % 4
    end
  ensure
    pool&.shutdown
  end
  # rubocop:enable Metrics/AbcSize, Metrics/CyclomaticComplexity, Metrics/MethodLength, Metrics/PerceivedComplexity

  # rubocop:disable Metrics/AbcSize, Metrics/CyclomaticComplexity, Metrics/MethodLength, Metrics/PerceivedComplexity
  def test_different_keys_can_execute_concurrently
    events = Ractor::Port.new
    work = Ractor.shareable_proc do |input, context|
      events << [:started, input, context.resource]
      forge_busy_wait(10_000_000)
      events << [:finished, input]
      input
    end
    factory = Ractor.shareable_proc { |worker_index| worker_index }
    pool = Ractor::Forge::Pool.new(size: 2, worker_resource: { factory: }, &work)
    left_key = (0..100).find do |left|
      (left.hash % 2) != ((left + 1).hash % 2)
    end
    keys = [left_key, left_key + 1]
    pool.start
    futures = keys.each_with_index.map { |key, index| pool.submit(index, key:) }

    observed = 4.times.map { events.receive }
    started = observed.select { |event| event.first == :started }
    assert_equal [0, 1], started.map { |event| event[1] }.sort
    assert_equal keys.map { |key| key.hash % 2 }.sort, started.map { |event| event[2] }.sort
    assert_equal %i[started started], observed.first(2).map(&:first)
    assert_equal [0, 1], futures.map(&:value).sort
  ensure
    pool&.shutdown
  end
  # rubocop:enable Metrics/AbcSize, Metrics/CyclomaticComplexity, Metrics/MethodLength, Metrics/PerceivedComplexity

  def test_keyed_job_failure_is_attributed_and_following_same_key_job_runs
    factory = Ractor.shareable_proc { |worker_index| worker_index }
    work = Ractor.shareable_proc do |input, context|
      raise "selected worker failed this job" if input == :fail

      [input, context.resource]
    end
    pool = Ractor::Forge::Pool.new(
      size: 3, on_error: :continue, worker_resource: { factory: }, &work
    )
    pool.start
    failed = pool.submit(:fail, key: :partition)
    following = pool.submit(:ok, key: :partition)

    error = assert_raises(Ractor::Forge::TaskError) { failed.value }
    assert_match "selected worker failed this job", error.message
    assert_equal [:ok, :partition.hash % 3], following.value
  ensure
    pool&.shutdown
  end

  def test_keyed_and_keyless_work_can_share_a_pool
    factory = Ractor.shareable_proc { |worker_index| worker_index }
    work = Ractor.shareable_proc { |input, context| [input, context.resource] }
    pool = Ractor::Forge::Pool.new(size: 3, worker_resource: { factory: }, &work)
    pool.start

    keyed = pool.submit(:keyed, key: "fixed")
    keyless = pool.submit(:keyless)

    assert_equal :keyed, keyed.value.first
    assert_equal :keyless, keyless.value.first
  ensure
    pool&.shutdown
  end

  def test_submit_rejects_non_shareable_keys
    pool = Ractor::Forge::Pool.new(size: 1) { |input| input }
    pool.start

    assert_raises(ArgumentError) { pool.submit(:work, key: Object.new) }
  ensure
    pool&.shutdown
  end

  # rubocop:disable Metrics/AbcSize, Metrics/MethodLength
  def test_hot_key_uses_global_capacity_and_submit_timeout
    factory = Ractor.shareable_proc { |worker_index| worker_index }
    work = Ractor.shareable_proc do |input, context|
      forge_busy_wait(10_000_000) if input == :hold
      [input, context.resource]
    end
    pool = Ractor::Forge::Pool.new(
      size: 3, capacity: 2, worker_resource: { factory: }, &work
    )
    pool.start
    first = pool.submit(:hold, key: :hot)
    second = pool.submit(:queued, key: :hot)

    assert_nil pool.submit(:timed_out, key: :hot, timeout: 0)
    assert_equal :hold, first.value.first
    assert_equal :queued, second.value.first
    assert_operator first.value.last, :<, 3
    assert_equal first.value.last, second.value.last
  ensure
    pool&.shutdown
  end
  # rubocop:enable Metrics/AbcSize, Metrics/MethodLength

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
