# frozen_string_literal: true

require "ractor/pipeline"
require_relative "forge/version"

class Ractor
  module Forge
    class Error < StandardError; end

    class ClosedError < Error; end

    class StateError < Error; end

    class StartupError < Error; end

    class CancelledError < Error; end

    # Reports a task failure while preserving its class and original backtrace.
    class TaskError < Error
      attr_reader :task_id, :original_class, :original_backtrace

      def initialize(task_id, original_class, message, backtrace)
        @task_id = task_id
        @original_class = original_class
        @original_backtrace = backtrace
        super("task #{task_id} failed with #{original_class}: #{message}")
      end
    end

    # Internal exception used to make the pipeline cancel on the first task error.
    class TaskFailure < StandardError
      attr_reader :task_id, :original_class, :original_message, :original_backtrace, :service_time

      def initialize(task_id, original_class, original_message, original_backtrace, service_time)
        @task_id = task_id
        @original_class = original_class
        @original_message = original_message
        @original_backtrace = original_backtrace
        @service_time = service_time
        super("task #{task_id} failed with #{original_class}: #{original_message}")
      end
    end
    private_constant :TaskFailure

    # Counter definitions and snapshots are mutated under the Pool mutex.
    class Metrics
      def initialize(workers)
        @workers = workers
        @submitted = @completed = @failed = @cancelled = 0
        @service_time = 0.0
        @started_at = nil
      end

      def start
        @started_at = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      end

      def submitted
        @submitted += 1
      end

      def finish(status, service_time)
        case status
        when :completed then @completed += 1
        when :failed then @failed += 1
        when :cancelled then @cancelled += 1
        end
        @service_time += service_time
      end

      def snapshot(state:, queue_depth:, in_flight:)
        elapsed = @started_at ? Process.clock_gettime(Process::CLOCK_MONOTONIC) - @started_at : 0.0
        {
          state:,
          workers: @workers,
          queue_depth:,
          submitted: @submitted,
          completed: @completed,
          failed: @failed,
          cancelled: @cancelled,
          in_flight:,
          throughput_per_second: elapsed.positive? ? @completed / elapsed : 0.0,
          average_service_time: (@completed + @failed).positive? ? @service_time / (@completed + @failed) : 0.0
        }.freeze
      end
    end

    # Converts one worker invocation into a result or a pipeline failure.
    class Worker
      def self.build_proc(work, on_error)
        Ractor.shareable_proc do |(task_id, input, result_port)|
          Ractor::Forge::Worker.call(work, on_error, task_id, input, result_port)
        end
      end

      def self.call(work, on_error, task_id, input, result_port)
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        # Deliver each value on its task-owned port so transfer errors retain
        # the task ID instead of surfacing later as an unattributed pipeline error.
        result_port << work.call(input)
        [:ok, task_id, nil, nil, nil, elapsed(started)]
      rescue StandardError => e
        failure(on_error, task_id, e, elapsed(started))
      end

      def self.elapsed(started)
        Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
      end

      def self.failure(on_error, task_id, error, duration)
        original_class = error.class.name || error.class.to_s
        if on_error == :fail_fast
          raise TaskFailure.new(task_id, original_class, error.message, error.backtrace, duration)
        end

        [:error, task_id, original_class, error.message, error.backtrace, duration]
      end
    end

    # A single task's eventual value or failure.
    class Future
      def initialize(pool, task_id, result_port)
        @pool = pool
        @task_id = task_id
        @result_port = result_port
        @mutex = Mutex.new
        @condition = ConditionVariable.new
        @complete = false
      end

      def value(timeout: nil)
        validate_timeout!(timeout)
        deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout if timeout

        @mutex.synchronize do
          until @complete
            remaining = deadline && deadline - Process.clock_gettime(Process::CLOCK_MONOTONIC)
            return nil if remaining && remaining <= 0

            @condition.wait(@mutex, remaining)
          end

          raise @error if @error

          @result
        end
      end

      def complete?
        @mutex.synchronize { @complete }
      end

      private

      def validate_timeout!(timeout)
        return unless timeout

        raise ArgumentError, "timeout must be a non-negative number" unless timeout.is_a?(Numeric) && timeout >= 0
      end

      def resolve(result, service_time:)
        finish(:completed, service_time) { @result = result }
      end

      def reject(error, status: :failed, service_time: 0.0)
        finish(status, service_time) do
          @error = error
          @result_port = nil
        end
      end

      def receive_result
        port = @result_port
        @result_port = nil
        port.receive
      end

      def finish(status, service_time)
        @mutex.synchronize do
          return if @complete

          yield
          @complete = true
          @pool.__send__(:release, @task_id, status, service_time)
          @condition.broadcast
        end
      end

      class << self
        private :new
      end

      private_class_method :new
    end

    # A bounded pool of persistent Ractor workers. The work block must be
    # shareable; inputs and results cross Ractor boundaries using Ruby's
    # normal Ractor message-copying rules.
    class Pool
      attr_reader :size

      def initialize(size:, capacity: size * 2, on_error: :fail_fast, &work)
        validate_options!(size, capacity, on_error, work)
        @size = size
        @capacity = capacity
        @on_error = on_error
        @worker = Worker.build_proc(Ractor.shareable_proc(&work), on_error)
        @queue = SizedQueue.new(capacity)
        @mutex = Mutex.new
        @capacity_condition = ConditionVariable.new
        @startup_condition = ConditionVariable.new
        @state = :initialized
        @startup_result = :pending
        @next_id = 0
        @futures = {}
        @metrics = Metrics.new(size)
        @outcome_acks = Queue.new
        @dispatcher = nil
      end

      # Starts the worker pipeline. Calling twice, or starting after stop,
      # raises StateError.
      def start
        @mutex.synchronize { start_dispatcher }

        startup_error = wait_for_startup
        if startup_error
          @dispatcher&.join
          raise StartupError, "pool startup failed: #{startup_error.message}", cause: startup_error
        end

        self
      end

      # Blocks when capacity accepted tasks are outstanding. A timeout
      # returns nil without accepting the task.
      def submit(input, timeout: nil)
        validate_timeout!(timeout)
        deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout if timeout
        _, future = register_future(deadline, input)
        return nil unless future

        future
      end

      # Stops accepting tasks, processes all accepted tasks, and waits for
      # the worker pipeline to finish. Safe to call more than once.
      def shutdown
        @mutex.synchronize do
          if @state == :initialized
            @state = :stopped
            @queue.close
            @capacity_condition.broadcast
            return self
          end

          unless %i[stopped failed].include?(@state)
            @state = :stopping
            @queue.close
            @capacity_condition.broadcast
          end
        end
        @dispatcher&.join
        self
      end
      alias close shutdown

      def state
        @mutex.synchronize { @state }
      end

      def metrics
        @mutex.synchronize do
          @metrics.snapshot(state: @state, queue_depth: @queue.size, in_flight: @futures.size)
        end
      end

      private

      def start_dispatcher
        raise StateError, "cannot start pool in #{@state} state" unless @state == :initialized

        @state = :running
        begin
          @metrics.start
          @dispatcher = Thread.new { dispatch }
        rescue Exception => e # rubocop:disable Lint/RescueException
          @state = :failed
          @startup_result = :failed
          @startup_error = e
          @capacity_condition.broadcast
          @startup_condition.broadcast
          raise StartupError, "pool startup failed: #{e.message}", cause: e
        end
      end

      def wait_for_startup
        @mutex.synchronize do
          @startup_condition.wait(@mutex) while @startup_result == :pending
          @startup_error if @startup_result == :failed
        end
      end

      def validate_options!(size, capacity, on_error, work)
        raise ArgumentError, "size must be a positive Integer" unless size.is_a?(Integer) && size.positive?
        raise ArgumentError, "capacity must be a positive Integer" unless capacity.is_a?(Integer) && capacity.positive?
        raise ArgumentError, "on_error must be :fail_fast or :continue" unless %i[fail_fast continue].include?(on_error)
        raise ArgumentError, "no work block given" unless work
      end

      def validate_timeout!(timeout)
        return unless timeout

        raise ArgumentError, "timeout must be a non-negative number" unless timeout.is_a?(Numeric) && timeout >= 0
      end

      def register_future(deadline, input)
        @mutex.synchronize do
          wait_for_capacity(deadline)
          expired = deadline && deadline <= Process.clock_gettime(Process::CLOCK_MONOTONIC)
          return [nil, nil] if @futures.size >= @capacity && @state == :running && expired

          ensure_running!

          task_id = (@next_id += 1)
          result_port = Ractor::Port.new
          future = Future.__send__(:new, self, task_id, result_port)
          @futures[task_id] = future
          @metrics.submitted
          @queue.push([task_id, input, result_port])
          [task_id, future]
        end
      end

      def wait_for_capacity(deadline)
        while @futures.size >= @capacity && @state == :running
          remaining = deadline && deadline - Process.clock_gettime(Process::CLOCK_MONOTONIC)
          return if remaining && remaining <= 0

          @capacity_condition.wait(@mutex, remaining)
        end
      end

      def ensure_running!
        raise StateError, "pool must be started before submit" if @state == :initialized
        raise ClosedError, "pool is not accepting tasks (#{@state})" unless @state == :running
      end

      def release(task_id, status, service_time)
        @mutex.synchronize do
          @metrics.finish(status, service_time) if @futures.delete(task_id)
          @capacity_condition.broadcast
        end
      end

      def dispatch
        source = QueueSource.for_pool(@queue, @size, @on_error, @outcome_acks) { mark_started }
        Ractor::Pipeline.stream(source)
                        .pipe(lanes: @size, &@worker)
                        .each { |outcome| receive_outcome(outcome) }
        @mutex.synchronize { @state = :stopped unless @state == :failed }
      rescue Exception => e # rubocop:disable Lint/RescueException
        mark_startup_failed(e)
        fail_pool(e)
      end

      def mark_started
        @mutex.synchronize do
          return unless @startup_result == :pending

          @startup_result = :started
          @startup_condition.broadcast
        end
      end

      def mark_startup_failed(error)
        @mutex.synchronize do
          return unless @startup_result == :pending

          @startup_result = :failed
          @startup_error = error
          @startup_condition.broadcast
        end
      end

      def receive_outcome(outcome)
        status, task_id, value, detail, trace, duration = outcome
        future = @mutex.synchronize { @futures[task_id] }
        unless future
          @outcome_acks << true if @on_error == :fail_fast
          return
        end

        if status == :ok
          future.__send__(:resolve, future.__send__(:receive_result), service_time: duration)
        else
          error = TaskError.new(task_id, value, detail, trace)
          future.__send__(:reject, error, status: :failed, service_time: duration)
        end
        @outcome_acks << true if @on_error == :fail_fast
      end

      def fail_pool(error)
        pending = @mutex.synchronize do
          @state = :failed
          @queue.close
          @capacity_condition.broadcast
          @futures.to_a
        end
        pending.each { |task_id, future| reject_after_failure(task_id, future, error) }
      end

      def reject_after_failure(task_id, future, error)
        if error.is_a?(TaskFailure) && error.task_id == task_id
          task_error = TaskError.new(task_id, error.original_class, error.original_message, error.original_backtrace)
          future.__send__(:reject, task_error, status: :failed, service_time: error.service_time)
        elsif error.is_a?(TaskFailure)
          reason = "task #{error.task_id} failed; pool stopped before this task completed"
          future.__send__(:reject, CancelledError.new(reason), status: :cancelled)
        else
          failure = Error.new("pool failed: #{error.class}: #{error.message}")
          failure.set_backtrace(error.backtrace)
          future.__send__(:reject, failure, status: :failed)
        end
      end
    end

    # Adapts the bounded submission queue to the pipeline's Enumerable source.
    class QueueSource
      def self.for_pool(queue, workers, on_error, acknowledgements, &on_start)
        fail_fast = on_error == :fail_fast
        window = workers if fail_fast
        acknowledgements = nil unless fail_fast
        new(queue, on_start:, window:, acknowledgements:)
      end

      def initialize(queue, on_start: nil, window: nil, acknowledgements: nil)
        @queue = queue
        @on_start = on_start
        @window = window
        @acknowledgements = acknowledgements
      end

      def each
        # The pipeline starts its feeder only after every worker Ractor has
        # been created and wired. This is the Pool's startup-ready boundary.
        @on_start&.call
        outstanding = 0
        loop do
          item = @queue.pop
          break if item.nil?

          yield item
          next unless @window

          outstanding += 1
          next unless outstanding >= @window

          # In fail-fast mode, don't let accepted-but-unstarted work accumulate
          # in the pipeline's push links ahead of a possible task failure.
          @acknowledgements.pop
          outstanding -= 1
        end
      end
    end
  end
end
