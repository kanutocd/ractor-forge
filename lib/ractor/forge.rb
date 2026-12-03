# frozen_string_literal: true

require "ractor/pipeline"
require_relative "forge/version"

class Ractor
  # A bounded, experimental CPU job pool built on persistent Ractor workers.
  #
  # Jobs execute in isolated Ractors. The work block must be shareable, and
  # inputs and results cross Ractor boundaries using Ruby's message-copying
  # rules. A pool applies backpressure with a global limit on accepted jobs
  # whose futures have not reached a terminal outcome.
  #
  # The supported entry point is {Ractor::Forge::Pool}. Pools are configured
  # at construction and started explicitly:
  #
  #     pool = Ractor::Forge::Pool.new(size: 4, capacity: 16) do |input|
  #       expensive_cpu_work(input)
  #     end
  #     pool.start
  #     results = inputs.map { |input| pool.submit(input).value }
  #     pool.shutdown
  #
  # Cancellation is cooperative for work that has started. See
  # {Ractor::Forge::TaskContext}. Ruby's Ractor API and this library are
  # experimental.
  module Forge
    # Base class for errors exposed by Ractor Forge.
    class Error < StandardError
      # Secondary failures observed while preserving the primary error.
      # @return [Array<Exception>]
      def secondary_errors
        return @secondary_errors.dup.freeze unless @secondary_errors.nil? || @secondary_errors.empty?
        return cause.secondary_errors if cause.respond_to?(:secondary_errors)

        [].freeze
      end

      # @private
      def add_secondary_error(error)
        (@secondary_errors ||= []) << error
      end
    end

    # Raised when work is submitted after the pool has stopped accepting jobs.
    class ClosedError < Error; end

    # Raised when a pool operation is invalid for its current lifecycle state.
    class StateError < Error; end

    # Raised when worker-pipeline startup fails. The original startup exception
    # is available through Ruby's standard `cause` method.
    class StartupError < Error; end

    # Raised when one or more worker resources fail to close.
    class CleanupError < Error
      attr_reader :worker_index, :original_class

      def initialize(worker_index, original_class, message)
        @worker_index = worker_index
        @original_class = original_class
        super("worker #{worker_index} resource cleanup failed with #{original_class}: #{message}")
      end
    end

    # Raised by {Future#value} when that future is cancelled.
    #
    # @attr_reader [String] reason cancellation reason associated with the pool
    #   or task
    class CancelledError < Error
      attr_reader :reason

      # @param reason [String] human-readable cancellation reason
      def initialize(reason)
        @reason = reason
        super("pool cancelled: #{reason}")
      end
    end

    # Raised by {TaskContext#checkpoint!} when cooperative cancellation is
    # requested.
    #
    # @attr_reader [String] reason reason supplied to {Pool#cancel}
    class CancellationError < Error
      attr_reader :reason

      # @param reason [String] cancellation reason
      def initialize(reason)
        @reason = reason
        super("task cancelled: #{reason}")
      end
    end

    # Cooperative cancellation interface passed to context-aware work blocks.
    #
    # A work block receives a context when it declares a second positional
    # parameter or a rest parameter. Check it at safe points; Ractor Forge does
    # not forcibly interrupt arbitrary Ruby code. Resource-enabled pools also
    # expose the owning worker's resource through {#resource}.
    #
    #     pool = Ractor::Forge::Pool.new(size: 2) do |input, context|
    #       input.each_slice(1_000) do |batch|
    #         context.checkpoint!
    #         process_batch(batch)
    #       end
    #     end
    #
    # Instances are created by the worker runtime and supplied to the block;
    # applications should not construct them directly.
    class TaskContext
      # The resource owned by this task's worker, or `nil` for a stateless pool.
      # It never crosses its owner's Ractor boundary.
      # @return [Object, nil] worker-local resource
      attr_reader :resource

      # @private
      def initialize(signal_port, reason_port, resource: nil)
        @signal_port = signal_port
        @reason_port = reason_port
        @resource = resource
      end

      # Whether cancellation has been requested for this job.
      #
      # This is a non-blocking poll. Use {#checkpoint!} when work should stop
      # by raising immediately at a safe point.
      #
      # @return [Boolean] `true` after cancellation is signalled
      def cancelled? = @signal_port.closed?

      # The reason for cancellation, or `nil` while the job is not cancelled.
      #
      # @return [String, nil] cancellation reason, if present
      def reason
        return unless cancelled?
        return @reason if defined?(@reason)

        @reason = @reason_port.receive
      rescue Ractor::ClosedError
        @reason = "pool cancelled"
      end

      # Raises {CancellationError} if cancellation has been requested.
      #
      # Place checkpoints between units of work where the application can
      # safely stop and release its own resources.
      #
      # @return [nil] when cancellation has not been requested
      # @raise [CancellationError] when the pool has requested cancellation
      def checkpoint!
        raise CancellationError, reason if cancelled?
      end
    end

    # Error raised by a future when its job fails.
    #
    # The worker's exception is represented by its class name, message, and
    # backtrace. The original exception object itself does not cross the Ractor
    # boundary.
    #
    # @attr_reader [Integer] task_id identifier assigned to the submitted job
    # @attr_reader [Integer, nil] worker_index index of the worker that ran or
    #   failed to initialize for this task
    # @attr_reader [String] original_class original exception class name
    # @attr_reader [Array<String>, nil] original_backtrace worker backtrace
    class TaskError < Error
      attr_reader :task_id, :worker_index, :original_class, :original_backtrace

      # Constructed by the pool when a job fails.
      # @private
      def initialize(task_id, original_class, message, backtrace, worker_index: nil)
        @task_id = task_id
        @worker_index = worker_index
        @original_class = original_class
        @original_backtrace = backtrace
        worker = " on worker #{worker_index}" if worker_index
        super("task #{task_id} failed#{worker} with #{original_class}: #{message}")
      end

      private :add_secondary_error
    end

    # Carries task failure details into fail-fast settlement on the dispatcher.
    # @private
    class TaskFailure < StandardError
      attr_reader :task_id, :worker_index, :original_class, :original_message, :original_backtrace, :service_time

      # rubocop:disable Metrics/ParameterLists
      def initialize(task_id, worker_index, original_class, original_message, original_backtrace, service_time)
        @task_id = task_id
        @worker_index = worker_index
        @original_class = original_class
        @original_message = original_message
        @original_backtrace = original_backtrace
        @service_time = service_time
        super("task #{task_id} failed with #{original_class}: #{original_message}")
      end
      # rubocop:enable Metrics/ParameterLists
    end
    private_constant :TaskFailure

    # Worker resource option validation shared by Pool construction.
    # @private
    module PoolResources
      ResourceConfig = Data.define(:factory, :closer)
      private_constant :ResourceConfig

      private

      def validate_worker_resource!(worker_resource, work)
        return unless worker_resource
        unless worker_resource.is_a?(Hash) && worker_resource.key?(:factory)
          raise ArgumentError, "worker_resource must be a Hash with a :factory callable"
        end
        unless accepts_context?(work)
          raise ArgumentError, "worker_resource requires a work block that accepts TaskContext"
        end

        factory = worker_resource.fetch(:factory)
        closer = worker_resource[:close]
        validate_resource_callable!(factory, :factory)
        validate_resource_callable!(closer, :close) if closer
        ResourceConfig.new(factory:, closer:)
      end

      def validate_resource_callable!(callable, name)
        return if callable.respond_to?(:call) && Ractor.shareable?(callable)

        raise ArgumentError, "worker_resource :#{name} must be callable and Ractor-shareable"
      end

      def accepts_context?(work)
        positional = work.parameters.select { |kind, _| %i[req opt].include?(kind) }
        positional.size > 1 || work.parameters.any? { |kind, _| kind == :rest }
      end

      def build_worker_resource_callbacks(resource_config)
        [Worker.build_state_proc(resource_config), Worker.build_closer_proc(resource_config)]
      end
    end

    # Worker pipeline dispatch and terminal cleanup handling.
    # @private
    module PoolDispatch
      private

      def dispatch
        run_pipeline
        mark_dispatch_complete
      rescue Exception => e # rubocop:disable Lint/RescueException
        mark_startup_failed(e)
        handle_dispatch_failure(e)
      ensure
        @context_monitor.stop
      end

      def run_pipeline
        source = QueueSource.for_pool(@queue, @size, @on_error, @outcome_acks) { mark_started }
        Ractor::Pipeline.stream(source)
                        .pipe(lanes: @size, worker_setup: @worker_setup,
                              worker_teardown: @worker_teardown, route: @route, &@worker)
                        .each { |outcome| receive_outcome(outcome) }
      end

      def mark_dispatch_complete
        @mutex.synchronize do
          @state = :cancelled if @state == :cancelling
          @state = :stopped unless %i[failed cancelled].include?(@state)
        end
      end

      def handle_dispatch_failure(error)
        unless error.is_a?(Ractor::Pipeline::WorkerCleanupError)
          fail_pool(error)
          return
        end

        cleanup_error = CleanupError.new(error.worker_index, error.original_class, error.original_message)
        primary_task_error = @mutex.synchronize { @primary_task_error }
        if primary_task_error
          primary_task_error.__send__(:add_secondary_error, cleanup_error)
        else
          @mutex.synchronize { @shutdown_error ||= cleanup_error }
        end
        fail_pool(cleanup_error)
      end
    end

    # Internal counter definitions and immutable snapshot builder.
    # @private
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
    # @private
    class Worker
      Config = Data.define(:work, :context_port, :accepts_context, :resource_enabled)
      State = Data.define(:worker_index, :resource)

      # Preserves the active task and worker identity when a worker-level
      # exception escapes ordinary per-job error handling.
      class Failure < StandardError
        attr_reader :task_id, :worker_index, :original_class, :original_message, :original_backtrace

        def initialize(task_id, worker_index, error)
          @task_id = task_id
          @worker_index = worker_index
          @original_class = error.class.name || error.class.to_s
          @original_message = error.message
          @original_backtrace = error.backtrace
          super("worker #{worker_index} failed while running task #{task_id}: #{@original_class}: #{@original_message}")
          set_backtrace(@original_backtrace)
        end
      end
      private_constant :Failure

      def self.build_proc(work, context_monitor, accepts_context, resource_enabled)
        config = Config.new(work:, context_port: context_monitor.port, accepts_context:, resource_enabled:)
        Ractor.shareable_proc do |*arguments|
          Ractor::Forge::Worker.call(config, arguments[0], arguments[1])
        end
      end

      def self.build_state_proc(config)
        Ractor.shareable_proc do |worker_index|
          resource = config&.factory&.call(worker_index)
          State.new(worker_index:, resource:)
        end
      end

      def self.build_closer_proc(config)
        return unless config&.closer

        Ractor.shareable_proc do |state|
          config.closer.call(state.resource)
        end
      end

      # rubocop:disable Metrics/CyclomaticComplexity
      def self.call(config, job, state = nil)
        task_id = job.first
        cancellation_port = job[3]
        worker_index = state&.worker_index || job[4]
        started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        return cancelled(task_id, started, nil, worker_index) if cancellation_port.closed?

        worker_control = request_start(config.context_port, task_id, cancellation_port)
        directive = worker_control.receive
        return cancelled(task_id, started, directive, worker_index) unless directive == :run

        execute(config, job, worker_control, started, state, worker_index)
      rescue Exception => e # rubocop:disable Lint/RescueException
        raise if e.is_a?(Failure)

        raise Failure.new(task_id, worker_index, e)
      ensure
        notify_finished(config.context_port, task_id) if worker_control
      end
      # rubocop:enable Metrics/CyclomaticComplexity

      def self.request_start(context_port, task_id, cancellation_port)
        worker_control = Ractor::Port.new
        context_port << [:starting, task_id, worker_control, cancellation_port]
        worker_control
      end

      # rubocop:disable Metrics/ParameterLists
      def self.execute(config, job, worker_control, started, state, worker_index)
        task_id, input, result_port, cancellation_port, = job
        resource = state&.resource
        context = TaskContext.new(cancellation_port, worker_control, resource:) if config.accepts_context
        return cancelled(task_id, started, nil, worker_index) if cancellation_port.closed?

        report_running(config.context_port, task_id)
        result = run_work(config, input, context, resource)
        return cancelled(task_id, started, nil, worker_index) if cancellation_port.closed?

        result_port << result
        [:ok, task_id, nil, nil, nil, elapsed(started), worker_index]
      rescue CancellationError => e
        [:cancelled, task_id, e.reason, nil, nil, elapsed(started), worker_index]
      rescue StandardError => e
        return cancelled(task_id, started, nil, worker_index) if cancellation_port.closed?

        failure(task_id, e, elapsed(started), worker_index)
      end
      # rubocop:enable Metrics/ParameterLists

      def self.report_running(context_port, task_id)
        context_port << [:running, task_id]
      end

      def self.run_work(config, input, context, _resource)
        # Deliver each value on its task-owned port so transfer errors retain
        # the task ID instead of surfacing later as an unattributed pipeline error.
        if config.resource_enabled
          config.work.call(input, context)
        elsif config.accepts_context
          config.work.call(input, context)
        else
          config.work.call(input)
        end
      end

      def self.notify_finished(context_port, task_id)
        context_port << [:finished, task_id]
      rescue Ractor::ClosedError
        nil
      end

      def self.cancelled(task_id, started, reason = nil, worker_index = nil)
        [:cancelled, task_id, reason, nil, nil, elapsed(started), worker_index]
      end

      def self.elapsed(started)
        Process.clock_gettime(Process::CLOCK_MONOTONIC) - started
      end

      def self.failure(task_id, error, duration, worker_index)
        original_class = error.class.name || error.class.to_s
        [:error, task_id, original_class, error.message, error.backtrace, duration, worker_index]
      end
    end

    # Coordinates worker start permits, active contexts, and cancellation.
    # @private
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

    # A handle for the eventual result of one submitted job.
    #
    # A future is returned by {Pool#submit}. Calling {#value} waits for its job
    # to settle, while {#complete?} checks its state without blocking.
    class Future
      # @private
      def initialize(pool, task_id, result_port, cancellation_port)
        @pool = pool
        @task_id = task_id
        @result_port = result_port
        @cancellation_port = cancellation_port
        @mutex = Mutex.new
        @condition = ConditionVariable.new
        @complete = false
      end

      # Waits for this job to finish and returns its result.
      #
      # If the job raises, this method raises the corresponding
      # {TaskError}. A cancelled job raises {CancelledError}. A timeout returns
      # `nil` without cancelling or otherwise changing the job; when a job's
      # actual result is `nil`, use {#complete?} to distinguish it from a
      # timeout.
      #
      # @param timeout [Numeric, nil] maximum wait in seconds; `nil` waits
      #   without a deadline
      # @return [Object, nil] job result, or `nil` when the timeout expires
      # @raise [ArgumentError] if timeout is negative or not numeric
      # @raise [TaskError] if the job raises a `StandardError` or its result
      #   cannot cross a Ractor boundary
      # @raise [CancelledError] if the job is cancelled
      # @raise [Error] if the pipeline fails before the job settles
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

      # Whether this future has reached a terminal outcome.
      #
      # Completed, failed, and cancelled futures are all complete. This method
      # does not wait for an unfinished job.
      #
      # @return [Boolean] `true` after the result or error has been recorded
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
    # @private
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

      def register_future(deadline, input, lane)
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
          @task_lanes[task_id] = lane
          @metrics.submitted
          @queue.push([task_id, input, result_port, cancellation_port, lane])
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
          @task_lanes.delete(task_id)
          @capacity_condition.broadcast
        end
      end
    end

    # Cancellation API and future signaling shared by Pool.
    # @private
    module PoolCancellation
      # Stops admission and requests cooperative cancellation of accepted work.
      #
      # All outstanding futures are settled as cancelled. Running jobs receive
      # the reason through their {TaskContext}; they must call
      # {TaskContext#checkpoint!} or otherwise observe cancellation to stop.
      # This method waits for the worker pipeline to exit, so it can wait
      # indefinitely if running work never cooperates or returns. Repeated
      # calls are safe and preserve the first cancellation reason.
      #
      # Cancelling before {Pool#start} moves the pool directly to `:cancelled`.
      #
      # @param reason [Object] reason converted to a string and exposed by
      #   {CancelledError#reason} and {TaskContext#reason}
      # @return [Pool] this pool
      # @see TaskContext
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
        raise @shutdown_error if @shutdown_error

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
    # @private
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
        status, task_id, value, detail, trace, duration, worker_index = outcome
        if status == :ok
          future.__send__(:resolve, future.__send__(:receive_result), service_time: duration)
        elsif status == :cancelled
          future.__send__(:reject, CancelledError.new(value || "task cancelled"), status: :cancelled)
        elsif @on_error == :fail_fast
          fail_pool(TaskFailure.new(task_id, worker_index, value, detail, trace, duration))
        else
          error = TaskError.new(task_id, value, detail, trace, worker_index:)
          @mutex.synchronize { @primary_task_error ||= error }
          future.__send__(:reject, error, status: :failed, service_time: duration)
        end
      end

      def acknowledge_outcome
        @outcome_acks << true if @on_error == :fail_fast
      end
    end

    # A bounded pool of persistent Ractor workers for independent CPU jobs.
    #
    # Constructing a pool configures it but does not start workers. Call
    # {#start}, submit work, then call {#shutdown} to drain accepted jobs. Set
    # `capacity` to control the maximum number of accepted jobs without a
    # terminal outcome; submissions block at capacity unless given a timeout.
    #
    # Work executes in isolated Ractors. The block must be Ractor-shareable.
    # Inputs and results cross Ractor boundaries using Ruby's normal copying
    # rules, so all submitted inputs and returned results must be sendable.
    # An optional second block parameter (or a rest parameter) receives a
    # {TaskContext} for cooperative cancellation.
    #
    # By default, the first job failure fails the pool and cancels other
    # outstanding futures. Use `on_error: :continue` to isolate each job's
    # failure to its own future.
    #
    # The pool exposes these states through {#state}:
    # `:initialized`, `:running`, `:stopping`, `:cancelling`, `:cancelled`,
    # `:stopped`, and `:failed`.
    #
    #     pool = Ractor::Forge::Pool.new(size: 4, capacity: 12,
    #                                    on_error: :continue) do |input|
    #       transform(input)
    #     end
    #     pool.start
    #     future = pool.submit(input, timeout: 0.25)
    #     result = future&.value(timeout: 5)
    #     pool.shutdown
    #
    # @see Future
    # @see TaskContext
    # @!method cancel(reason: "pool cancelled")
    #   Stops accepting work and requests cooperative cancellation of accepted
    #   jobs. All outstanding futures settle as cancelled immediately; running
    #   jobs receive a signal and must observe their {TaskContext} and return
    #   before this call finishes. The first reason is retained on repeated
    #   calls.
    #
    #   @param reason [Object] value converted to a string and exposed on
    #     cancellation errors and task contexts
    #   @return [Pool] this pool after the pipeline exits
    # rubocop:disable Metrics/ClassLength
    class Pool
      include PoolAdmission
      include PoolCancellation
      include PoolOutcome
      include PoolDispatch
      include PoolResources

      # Configured number of persistent worker Ractors.
      #
      # @return [Integer] worker count specified at construction
      attr_reader :size

      # Creates a configured pool without starting its worker pipeline.
      #
      # The work block must be shareable by Ractors. Declare one positional
      # parameter for ordinary jobs, or a second parameter to receive a
      # {TaskContext} and support cooperative cancellation.
      # Resource-enabled pools require that second context parameter.
      #
      # @param size [Integer] number of persistent worker Ractors; must be
      #   positive
      # @param capacity [Integer] maximum accepted jobs with unsettled futures;
      #   defaults to twice `size` and must be positive
      # @param on_error [Symbol] `:fail_fast` (default) to stop the pool after
      #   the first job error, or `:continue` to isolate job errors. Retries
      #   are never automatic.
      # @param worker_resource [Hash, nil] optional `:factory` callable and
      #   optional `:close` callable, both Ractor-shareable. The factory runs
      #   once in each worker with its zero-based index; its result stays in
      #   that Ractor and is available as `context.resource`. `start` waits for
      #   all factories to finish. If setup fails, initialized resources are
      #   closed in their owners before startup fails. On shutdown or
      #   cancellation, the closer runs in the owner; cleanup errors are
      #   reported and do not replace an earlier task error.
      # @raise [ArgumentError] if the resource callables are not shareable or
      #   the work block does not accept a context
      # @yield [input] processes one input in a worker Ractor
      # @yieldparam input [Object] sendable input submitted to the pool
      # @yieldparam context [TaskContext] optional second or rest argument for
      #   cooperative cancellation
      # @yieldreturn [Object] sendable result returned by {Future#value}
      # @return [Pool] configured pool in the `:initialized` state
      # @raise [ArgumentError] if size, capacity, or on_error is invalid, or no
      #   work block is provided
      # @raise [Ractor::IsolationError] if the work block cannot be shared with
      #   worker Ractors
      def initialize(size:, capacity: size * 2, on_error: :fail_fast, worker_resource: nil, &work)
        configure(size, capacity, on_error, work, worker_resource)
        initialize_runtime(work)
      end

      def initialize_runtime(work)
        @context_monitor = ContextMonitor.new
        @worker = Worker.build_proc(
          Ractor.shareable_proc(&work), @context_monitor, accepts_context?(work), !@worker_resource.nil?
        )
        @worker_setup, @worker_teardown = build_worker_resource_callbacks(@worker_resource)
        @route = Ractor.shareable_proc { |job| job[4] }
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
        @task_lanes = {}
      end
      private :initialize_runtime
      private :initialize_lifecycle

      def configure(size, capacity, on_error, work, worker_resource)
        validate_options!(size, capacity, on_error, work)
        @worker_resource = validate_worker_resource!(worker_resource, work)
        @size = size
        @capacity = capacity
        @on_error = on_error
      end
      private :configure

      # Starts the worker pipeline and waits until it is ready for submissions.
      #
      # A pool can only be started once. For resource-enabled pools, this
      # returns only after every worker has created its local resource. If a
      # factory fails, already-created resources are closed in their owners,
      # started workers are joined, and {StartupError} is raised. Use
      # {#shutdown} to drain work or {#cancel} to request cooperative
      # cancellation; both paths run each closer in the owning worker.
      #
      # @return [Pool] this pool after worker startup succeeds
      # @raise [StateError] if called outside the `:initialized` state
      # @raise [StartupError] if worker startup fails; the original exception
      #   is available as `cause`
      # @raise [CleanupError] if resource teardown fails after successful work
      def start
        @mutex.synchronize { start_dispatcher }

        startup_error = wait_for_startup
        if startup_error
          @dispatcher&.join
          raise StartupError, "pool startup failed: #{startup_error.message}", cause: startup_error
        end

        self
      end

      # Submits one input and returns a future for its result. Passing `key:`
      # routes related inputs to the same worker for this pool run.
      #
      # Submission blocks while `capacity` accepted tasks are still
      # outstanding. A finite timeout bounds that wait; returning `nil` means
      # the input was not admitted. Inputs are copied or shared according to
      # Ruby's Ractor message rules.
      #
      # @param input [Object] sendable job input
      # @param key [Object, nil] optional Ractor-shareable affinity key. Keys
      #   with the same stable `hash` are routed to the same worker for this
      #   pool run; `nil` keeps demand-based scheduling. Keyed work is FIFO per
      #   key and is not stolen or remapped. A hot key can leave other workers
      #   idle; it still consumes the pool-wide capacity while waiting.
      # @param timeout [Numeric, nil] maximum time in seconds to wait for an
      #   admission slot; `nil` waits without a deadline
      # @return [Future, nil] future for an accepted input, or `nil` on timeout
      # @raise [ArgumentError] if timeout is negative or not numeric
      # @raise [StateError] if the pool has not been started
      # @raise [ClosedError] if the pool no longer accepts submissions
      def submit(input, key: nil, timeout: nil)
        validate_timeout!(timeout)
        raise ArgumentError, "key must be Ractor-shareable" unless key.nil? || Ractor.shareable?(key)

        deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout if timeout
        lane = key.nil? ? nil : key.hash % @size
        _, future = register_future(deadline, input, lane)
        return nil unless future

        future
      end

      # Stops accepting tasks, drains accepted work, and joins the pipeline.
      #
      # This is a graceful shutdown: jobs already accepted are allowed to
      # finish. Calling shutdown more than once is safe. A pool shut down before
      # it is started transitions directly from `:initialized` to `:stopped`.
      # It waits for accepted work to return; use {#cancel} for cooperative
      # cancellation instead of draining. After work finishes, each resource
      # closer runs inside its owning worker Ractor. A cleanup failure is
      # surfaced as {CleanupError}.
      #
      # @return [Pool] this pool after shutdown completes
      # @see #close
      def shutdown
        return self if begin_shutdown

        @dispatcher&.join
        raise @shutdown_error if @shutdown_error

        self
      end

      # Alias for {#shutdown}.
      #
      # @return [Pool] this pool after shutdown completes
      alias close shutdown

      # The current pool lifecycle state.
      #
      # Possible values are `:initialized`, `:running`, `:stopping`,
      # `:cancelling`, `:cancelled`, `:stopped`, and `:failed`.
      #
      # @return [Symbol] current state
      def state
        @mutex.synchronize { @state }
      end

      # Returns an immutable snapshot of pool state and job metrics.
      #
      # The returned hash is frozen and contains scalar values from one
      # pool-state snapshot. `submitted` counts admitted jobs, not timed-out
      # submission attempts. `active_workers` is maintained by the lifecycle
      # monitor and may briefly lag a worker transition. `queue_depth` counts
      # tasks waiting in the Pool's input queue; `in_flight` counts every
      # accepted task without a terminal outcome, including work in pipeline
      # links and executing jobs.
      #
      # Counter invariant:
      #
      #     submitted == completed + failed + cancelled + in_flight
      #
      # `completed` counts successful jobs only. Throughput is completed jobs
      # per elapsed monotonic second since startup began. `average_service_time`
      # is the mean worker-reported service duration for completed and failed
      # jobs, in seconds; cancelled jobs are excluded. Before the pool starts,
      # throughput and average service time are both zero.
      #
      # @return [Hash{Symbol => Object}] frozen snapshot with keys:
      #   `:state`, `:workers`, `:active_workers`, `:queue_depth`,
      #   `:submitted`, `:completed`, `:failed`, `:cancelled`, `:in_flight`,
      #   `:throughput_per_second`, and `:average_service_time`
      def metrics
        @mutex.synchronize do
          @metrics.snapshot(
            state: @state, queue_depth: @queue.size, in_flight: @futures.size,
            active_workers: @context_monitor.active_workers
          )
        end
      end

      private

      def begin_shutdown
        @mutex.synchronize do
          if @state == :initialized
            @state = :stopped
            @queue.close
            @context_monitor.stop
            @capacity_condition.broadcast
            return true
          end

          unless %i[stopped failed cancelled cancelling].include?(@state)
            @state = :stopping
            @queue.close
            @capacity_condition.broadcast
          end
        end
        false
      end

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
          transition_after_failure(error)
          @queue.clear
          @queue.close
          @capacity_condition.broadcast
          @futures.map { |task_id, future| [task_id, future, @task_lanes[task_id]] }
        end
        futures = pending
        signal_futures(futures.map { |_task_id, future, _lane| future })
        @context_monitor.cancel(@cancel_reason)
        futures.each { |task_id, future, lane| reject_after_failure(task_id, future, lane, error) }
      end

      def transition_after_failure(error)
        if @state == :cancelling
          @state = :cancelled
        else
          @state = :failed
          @cancel_reason = failure_reason(error)
        end
      end

      def failure_reason(error)
        return task_failure_reason(error) if error.is_a?(TaskFailure)

        worker_index = worker_index_for(error)
        return "pool failed" unless worker_index

        task_id = worker_task_id_for(error)
        task = " while task #{task_id} was running" if task_id
        "worker #{worker_index} failed#{task}"
      end

      def task_failure_reason(error)
        worker = " on worker #{error.worker_index}" if error.worker_index
        "task #{error.task_id} failed#{worker}"
      end

      def reject_after_failure(task_id, future, lane, error)
        return reject_after_job_failure(task_id, future, error) if error.is_a?(TaskFailure)

        worker_index = worker_index_for(error)
        return reject_after_worker_failure(task_id, future, lane, error, worker_index) if worker_index

        failure = Error.new("pool failed: #{error.class}: #{error.message}")
        failure.set_backtrace(error.backtrace)
        future.__send__(:reject, failure, status: :failed)
      end

      def reject_after_job_failure(task_id, future, error)
        if error.task_id == task_id
          task_error = TaskError.new(task_id, error.original_class, error.original_message,
                                     error.original_backtrace, worker_index: error.worker_index)
          @mutex.synchronize { @primary_task_error ||= task_error }
          future.__send__(:reject, task_error, status: :failed, service_time: error.service_time)
        else
          reason = "#{failure_reason(error)}; pool stopped before this task completed"
          future.__send__(:reject, CancelledError.new(reason), status: :cancelled)
        end
      end

      def reject_after_worker_failure(task_id, future, lane, error, worker_index)
        if task_id == worker_task_id_for(error) || lane == worker_index
          task_error = TaskError.new(task_id, failure_class(error), failure_message(error),
                                     failure_backtrace(error), worker_index:)
          attach_worker_cleanup_errors(task_error, error)
          @mutex.synchronize { @primary_task_error ||= task_error }
          future.__send__(:reject, task_error, status: :failed)
        else
          failed_task_id = worker_task_id_for(error)
          task = " while task #{failed_task_id} was running" if failed_task_id
          reason = "worker #{worker_index} failed#{task}; pool stopped before this task completed"
          future.__send__(:reject, CancelledError.new(reason), status: :cancelled)
        end
      end

      def attach_worker_cleanup_errors(task_error, error)
        cleanup_errors = if error.respond_to?(:secondary_errors)
                           error.secondary_errors
                         else
                           error.instance_variable_get(:@secondary_errors)
                         end
        Array(cleanup_errors).each do |cleanup_error|
          task_error.__send__(:add_secondary_error, forge_cleanup_error(cleanup_error))
        end
      end

      def forge_cleanup_error(error)
        return error if error.is_a?(CleanupError)

        CleanupError.new(error.worker_index, error.original_class, error.original_message)
      end

      def worker_index_for(error)
        return error.worker_index if error.respond_to?(:worker_index)

        worker_index = error.instance_variable_get(:@ractor_pipeline_worker_index)
        return worker_index if worker_index

        error.cause.worker_index if error.cause.respond_to?(:worker_index)
      end

      def worker_task_id_for(error)
        return error.task_id if error.respond_to?(:task_id)

        input = error.input if error.respond_to?(:input)
        input.first if input.is_a?(Array) && input.first.is_a?(Integer)
      end

      def failure_class(error)
        error.respond_to?(:original_class) ? error.original_class : error.class.name || error.class.to_s
      end

      def failure_message(error)
        error.respond_to?(:original_message) ? error.original_message : error.message
      end

      def failure_backtrace(error)
        error.respond_to?(:original_backtrace) ? error.original_backtrace : error.backtrace
      end
    end
    # rubocop:enable Metrics/ClassLength

    # Adapts the bounded submission queue to the pipeline's Enumerable source.
    # @private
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
