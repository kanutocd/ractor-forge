# frozen_string_literal: true

require "ractor/pipeline"
require_relative "forge/version"

class Ractor
  module Forge
    class Error < StandardError; end

    class ClosedError < Error; end

    class StateError < Error; end

    class StartupError < Error; end

    # Raised by a future whose task was cancelled.
    class CancelledError < Error
      attr_reader :reason

      def initialize(reason)
        @reason = reason
        super("pool cancelled: #{reason}")
      end
    end

    # Raised by TaskContext#checkpoint! when cooperative cancellation is requested.
    class CancellationError < Error
      attr_reader :reason

      def initialize(reason)
        @reason = reason
        super("task cancelled: #{reason}")
      end
    end

    # Cooperative cancellation information passed to context-aware work blocks.
    class TaskContext
      def initialize(signal_port, reason_port)
        @signal_port = signal_port
        @reason_port = reason_port
      end

      def cancelled? = @signal_port.closed?

      def reason
        return unless cancelled?
        return @reason if defined?(@reason)

        @reason = @reason_port.receive
      rescue Ractor::ClosedError
        @reason = "pool cancelled"
      end

      def checkpoint!
        raise CancellationError, reason if cancelled?
      end
    end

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

    # Carries task failure details into fail-fast settlement on the dispatcher.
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
        when :completed
          @completed += 1
          @service_time += service_time
        when :failed
          @failed += 1
          @service_time += service_time
        when :cancelled then @cancelled += 1
        end
      end

      def snapshot(state:, queue_depth:, in_flight:, active_workers:)
        elapsed = @started_at ? Process.clock_gettime(Process::CLOCK_MONOTONIC) - @started_at : 0.0
        {
          state:,
          workers: @workers,
          active_workers:,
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

    # Converts one worker invocation into a compact pipeline outcome.
    class Worker
      Config = Data.define(:work, :context_port, :accepts_context)

      def self.build_proc(work, context_monitor, accepts_context)
        config = Config.new(work:, context_port: context_monitor.port, accepts_context:)
        Ractor.shareable_proc do |job|
          Ractor::Forge::Worker.call(config, job)
        end
      end

      def self.call(config, job)
        task_id = job.first
        cancellation_port = job.last
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        return cancelled(task_id, started) if cancellation_port.closed?

        worker_control = request_start(config.context_port, task_id, cancellation_port)
        directive = worker_control.receive
        return cancelled(task_id, started, directive) unless directive == :run

        execute(config, job, worker_control, started)
      ensure
        notify_finished(config.context_port, task_id) if worker_control
      end

      def self.request_start(context_port, task_id, cancellation_port)
        worker_control = Ractor::Port.new
        context_port << [:starting, task_id, worker_control, cancellation_port]
        worker_control
      end

      def self.execute(config, job, worker_control, started)
        task_id, input, result_port, cancellation_port = job
        context = TaskContext.new(cancellation_port, worker_control) if config.accepts_context
        return cancelled(task_id, started) if cancellation_port.closed?

        report_running(config.context_port, task_id)
        result = run_work(config, input, context)
        return cancelled(task_id, started) if cancellation_port.closed?

        result_port << result
        [:ok, task_id, nil, nil, nil, elapsed(started)]
      rescue CancellationError => e
        [:cancelled, task_id, e.reason, nil, nil, elapsed(started)]
      rescue StandardError => e
        return cancelled(task_id, started) if cancellation_port.closed?

        failure(task_id, e, elapsed(started))
      end

      def self.report_running(context_port, task_id)
        context_port << [:running, task_id]
      end

      def self.run_work(config, input, context)
        # Deliver each value on its task-owned port so transfer errors retain
        # the task ID instead of surfacing later as an unattributed pipeline error.
        config.accepts_context ? config.work.call(input, context) : config.work.call(input)
      end

      def self.notify_finished(context_port, task_id)
        context_port << [:finished, task_id]
      rescue Ractor::ClosedError
        nil
      end

      def self.cancelled(task_id, started, reason = nil)
        [:cancelled, task_id, reason, nil, nil, elapsed(started)]
      end

      def self.elapsed(started)
        Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
      end

      def self.failure(task_id, error, duration)
        original_class = error.class.name || error.class.to_s
        [:error, task_id, original_class, error.message, error.backtrace, duration]
      end
    end

    # Coordinates a worker start permit and the reason sent to active contexts.
    class ContextMonitor
      attr_reader :port

      def initialize
        @port = Ractor::Port.new
        @mutex = Mutex.new
        @contexts = {}
        @running = {}
        @reason = nil
        @thread = nil
      end

      def active_workers
        @mutex.synchronize { @running.size }
      end

      def start
        @thread = Thread.new { receive_messages }
      end

      def cancel(reason)
        active, cancellation_reason = @mutex.synchronize do
          @reason ||= reason
          [@contexts.values.dup, @reason]
        end
        signal(active, cancellation_reason)
      end

      def stop
        unless @thread
          @port.close unless @port.closed?
          return
        end

        @port << :shutdown unless @port.closed?
        @thread.join
        @port.close unless @port.closed?
        @thread = nil
      end

      private

      def receive_messages
        loop do
          message = @port.receive
          break if message == :shutdown

          handle(message)
        end
      rescue Ractor::ClosedError
        nil
      end

      def handle(message)
        type, task_id, worker_port, cancellation_port = message
        case type
        when :finished then handle_finished(task_id)
        when :running then handle_running(task_id)
        else handle_start(task_id, worker_port, cancellation_port)
        end
      rescue Ractor::ClosedError
        nil
      end

      def handle_finished(task_id)
        @mutex.synchronize do
          @contexts.delete(task_id)
          @running.delete(task_id)
        end
      end

      def handle_running(task_id)
        @mutex.synchronize { @running[task_id] = true if @contexts.key?(task_id) }
      end

      def handle_start(task_id, worker_port, cancellation_port)
        directive = @mutex.synchronize do
          if @reason
            @reason
          else
            @contexts[task_id] = [worker_port, cancellation_port]
            :run
          end
        end
        worker_port << directive
      end

      def signal(active, reason)
        active.each do |worker_port, cancellation_port|
          cancellation_port.close unless cancellation_port.closed?
          worker_port << reason
        rescue Ractor::ClosedError
          nil
        end
      end
    end

    # A single task's eventual value or failure.
    class Future
      def initialize(pool, task_id, result_port, cancellation_port)
        @pool = pool
        @task_id = task_id
        @result_port = result_port
        @cancellation_port = cancellation_port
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

      def signal_cancellation
        @cancellation_port.close unless @cancellation_port.closed?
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

    # Admission and settlement methods shared by Pool's public API and Future.
    module PoolAdmission
      private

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
          cancellation_port = Ractor::Port.new
          future = Future.__send__(:new, self, task_id, result_port, cancellation_port)
          @futures[task_id] = future
          @metrics.submitted
          @queue.push([task_id, input, result_port, cancellation_port])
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
    end

    # Cancellation API and future signaling shared by Pool.
    module PoolCancellation
      def cancel(reason: "pool cancelled")
        cancellation_reason = normalize_cancellation_reason(reason)
        futures = prepare_cancellation(cancellation_reason)
        if futures == :initialized
          @context_monitor.stop
          return self
        end
        return self unless futures

        cancel_futures(futures, cancellation_reason)
        @context_monitor.cancel(cancellation_reason)
        @dispatcher&.join
        self
      end

      private

      def normalize_cancellation_reason(reason)
        reason.to_s.dup.freeze
      end

      def cancel_futures(futures, reason)
        futures.each do |future|
          future.__send__(:signal_cancellation)
          future.__send__(:reject, CancelledError.new(reason), status: :cancelled)
        end
      end

      def signal_futures(futures)
        futures.each { |future| future.__send__(:signal_cancellation) }
      end

      def prepare_cancellation(reason)
        @mutex.synchronize do
          return if %i[cancelling cancelled stopped failed].include?(@state)

          @cancel_reason = reason
          if @state == :initialized
            @state = :cancelled
            close_admission
            return :initialized
          end

          @state = :cancelling
          close_admission
          @futures.values
        end
      end

      def close_admission
        @queue.clear
        @queue.close
        @capacity_condition.broadcast
      end
    end

    # Resolves pipeline outcomes and applies the selected failure policy.
    module PoolOutcome
      private

      def receive_outcome(outcome)
        _, task_id = outcome
        future = @mutex.synchronize { @futures[task_id] }
        unless future
          acknowledge_outcome
          return
        end

        settle_outcome(future, outcome)
        acknowledge_outcome
      end

      def settle_outcome(future, outcome)
        status, task_id, value, detail, trace, duration = outcome
        if status == :ok
          future.__send__(:resolve, future.__send__(:receive_result), service_time: duration)
        elsif status == :cancelled
          future.__send__(:reject, CancelledError.new(value || "task cancelled"), status: :cancelled)
        elsif @on_error == :fail_fast
          fail_pool(TaskFailure.new(task_id, value, detail, trace, duration))
        else
          error = TaskError.new(task_id, value, detail, trace)
          future.__send__(:reject, error, status: :failed, service_time: duration)
        end
      end

      def acknowledge_outcome
        @outcome_acks << true if @on_error == :fail_fast
      end
    end

    # A bounded pool of persistent Ractor workers. The work block must be
    # shareable; inputs and results cross Ractor boundaries using Ruby's
    # normal Ractor message-copying rules.
    class Pool
      include PoolAdmission
      include PoolCancellation
      include PoolOutcome

      attr_reader :size

      def initialize(size:, capacity: size * 2, on_error: :fail_fast, &work)
        configure(size, capacity, on_error, work)
        initialize_runtime(work)
      end

      def initialize_runtime(work)
        @context_monitor = ContextMonitor.new
        @worker = Worker.build_proc(
          Ractor.shareable_proc(&work), @context_monitor, accepts_context?(work)
        )
        @queue = SizedQueue.new(@capacity)
        initialize_lifecycle
        @metrics = Metrics.new(@size)
        @outcome_acks = Queue.new
        @dispatcher = nil
      end

      def initialize_lifecycle
        @mutex = Mutex.new
        @capacity_condition = ConditionVariable.new
        @startup_condition = ConditionVariable.new
        @state = :initialized
        @startup_result = :pending
        @next_id = 0
        @futures = {}
      end
      private :initialize_runtime
      private :initialize_lifecycle

      def configure(size, capacity, on_error, work)
        validate_options!(size, capacity, on_error, work)
        @size = size
        @capacity = capacity
        @on_error = on_error
      end
      private :configure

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
            @context_monitor.stop
            @capacity_condition.broadcast
            return self
          end

          unless %i[stopped failed cancelled cancelling].include?(@state)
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
          @metrics.snapshot(
            state: @state, queue_depth: @queue.size, in_flight: @futures.size,
            active_workers: @context_monitor.active_workers
          )
        end
      end

      private

      def start_dispatcher
        raise StateError, "cannot start pool in #{@state} state" unless @state == :initialized

        @state = :running
        begin
          @metrics.start
          @context_monitor.start
          @dispatcher = Thread.new { dispatch }
        rescue Exception => e # rubocop:disable Lint/RescueException
          @context_monitor.stop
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

      def accepts_context?(work)
        positional = work.parameters.select { |kind, _| %i[req opt].include?(kind) }
        positional.size > 1 || work.parameters.any? { |kind, _| kind == :rest }
      end

      def dispatch
        source = QueueSource.for_pool(@queue, @size, @on_error, @outcome_acks) { mark_started }
        Ractor::Pipeline.stream(source)
                        .pipe(lanes: @size, &@worker)
                        .each { |outcome| receive_outcome(outcome) }
        @mutex.synchronize do
          @state = :cancelled if @state == :cancelling
          @state = :stopped unless %i[failed cancelled].include?(@state)
        end
      rescue Exception => e # rubocop:disable Lint/RescueException
        mark_startup_failed(e)
        fail_pool(e)
      ensure
        @context_monitor.stop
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

      def fail_pool(error)
        pending = @mutex.synchronize do
          if @state == :cancelling
            @state = :cancelled
          else
            @state = :failed
            @cancel_reason = error.is_a?(TaskFailure) ? "task #{error.task_id} failed" : "pool failed"
          end
          @queue.clear
          @queue.close
          @capacity_condition.broadcast
          @futures.to_a
        end
        futures = pending
        signal_futures(futures.map(&:last))
        @context_monitor.cancel(@cancel_reason)
        futures.each { |task_id, future| reject_after_failure(task_id, future, error) }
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
