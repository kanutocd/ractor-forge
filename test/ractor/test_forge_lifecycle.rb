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
# rubocop:enable Style/ClassAndModuleChildren
