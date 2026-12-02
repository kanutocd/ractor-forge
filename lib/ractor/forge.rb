# frozen_string_literal: true

require "ractor/pipeline"
require_relative "forge/version"

class Ractor
  module Forge
    class Error < StandardError; end

    class ClosedError < Error; end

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

    # A single task's eventual value or failure.
    class Future
      def initialize(pool, task_id)
        @pool = pool
        @task_id = task_id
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

      def resolve(result)
        finish { @result = result }
      end

      def reject(error)
        finish { @error = error }
      end

      def finish
        @mutex.synchronize do
          return if @complete

          yield
          @complete = true
          @condition.broadcast
        end
        @pool.__send__(:release, @task_id)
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
      def initialize(size:, capacity: size * 2, &work)
        validate_options!(size, capacity, work)
        @size = size
        @capacity = capacity
        @worker = worker_proc(Ractor.shareable_proc(&work))
        @queue = SizedQueue.new(capacity)
        @mutex = Mutex.new
        @capacity_condition = ConditionVariable.new
        @state = :running
        @next_id = 0
        @futures = {}
        @accepted = 0
        @completed = 0
        @failed = 0
        @started_at = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        @service_time = 0.0
        @dispatcher = Thread.new { dispatch }
      end

      # Blocks when capacity accepted tasks are outstanding. A timeout
      # returns nil without accepting the task.
      def submit(input, timeout: nil)
        validate_timeout!(timeout)
        deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout if timeout
        task_id, future = register_future(deadline)
        return nil unless future

        begin
          @queue.push([task_id, input])
        rescue ClosedQueueError
          reject_future(task_id, ClosedError.new("pool is shutting down"))
          raise ClosedError, "pool is shutting down"
        end
        future
      end

      # Stops accepting tasks, processes all accepted tasks, and waits for
      # the worker pipeline to finish. Safe to call more than once.
      def shutdown
        @mutex.synchronize do
          return self if %i[stopped failed].include?(@state)

          @state = :closing
          @queue.close
          @capacity_condition.broadcast
        end
        @dispatcher.join
        self
      end

      def state
        @mutex.synchronize { @state }
      end

      def metrics
        @mutex.synchronize do
          elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - @started_at
          {
            state: @state,
            workers: @size,
            queue_depth: @queue.size,
            accepted: @accepted,
            completed: @completed,
            failed: @failed,
            in_flight: @futures.size,
            throughput_per_second: elapsed.positive? ? @completed / elapsed : 0.0,
            average_service_time: @completed.positive? ? @service_time / @completed : 0.0
          }.freeze
        end
      end

      private

      def validate_options!(size, capacity, work)
        raise ArgumentError, "size must be a positive Integer" unless size.is_a?(Integer) && size.positive?
        raise ArgumentError, "capacity must be a positive Integer" unless capacity.is_a?(Integer) && capacity.positive?
        raise ArgumentError, "no work block given" unless work
      end

      def validate_timeout!(timeout)
        return unless timeout

        raise ArgumentError, "timeout must be a non-negative number" unless timeout.is_a?(Numeric) && timeout >= 0
      end

      def worker_proc(work)
        Ractor.shareable_proc do |(task_id, input)|
          started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
          begin
            [:ok, task_id, work.call(input), nil, nil,
             Process.clock_gettime(Process::CLOCK_MONOTONIC) - started]
          rescue StandardError => e
            [:error, task_id, e.class.name, e.message, e.backtrace,
             Process.clock_gettime(Process::CLOCK_MONOTONIC) - started]
          end
        end
      end

      def register_future(deadline)
        @mutex.synchronize do
          while @futures.size >= @capacity
            raise ClosedError, "pool is not accepting tasks (#{@state})" unless @state == :running

            remaining = deadline && deadline - Process.clock_gettime(Process::CLOCK_MONOTONIC)
            return [nil, nil] if remaining && remaining <= 0

            @capacity_condition.wait(@mutex, remaining)
          end
          raise ClosedError, "pool is not accepting tasks (#{@state})" unless @state == :running

          task_id = (@next_id += 1)
          future = Future.__send__(:new, self, task_id)
          @futures[task_id] = future
          @accepted += 1
          [task_id, future]
        end
      end

      def reject_future(task_id, error)
        future = @mutex.synchronize do
          @accepted -= 1
          @futures[task_id]
        end
        future&.__send__(:reject, error)
      end

      def release(task_id)
        @mutex.synchronize do
          @futures.delete(task_id)
          @capacity_condition.broadcast
        end
      end

      def dispatch
        source = QueueSource.new(@queue)
        Ractor::Pipeline.stream(source)
                        .pipe(lanes: @size, &@worker)
                        .each { |outcome| receive_outcome(outcome) }
        @mutex.synchronize { @state = :stopped unless @state == :failed }
      rescue Exception => e # rubocop:disable Lint/RescueException
        fail_pool(e)
      end

      def receive_outcome(outcome)
        status, task_id, value, detail, trace, duration = outcome
        future = @mutex.synchronize do
          @completed += 1
          @service_time += duration
          @failed += 1 if status == :error
          @futures[task_id]
        end
        return unless future

        if status == :ok
          future.__send__(:resolve, value)
        else
          error = TaskError.new(task_id, value, detail, trace)
          future.__send__(:reject, error)
        end
      end

      def fail_pool(error)
        pending = @mutex.synchronize do
          @state = :failed
          @queue.close
          @capacity_condition.broadcast
          @completed += @futures.size
          @failed += @futures.size
          @futures.values.dup
        end
        failure = Error.new("pool failed: #{error.class}: #{error.message}")
        failure.set_backtrace(error.backtrace)
        pending.each { |future| future.__send__(:reject, failure) }
      end
    end

    # Adapts the bounded submission queue to the pipeline's Enumerable source.
    class QueueSource
      def initialize(queue)
        @queue = queue
      end

      def each
        loop do
          item = @queue.pop
          break if item.nil?

          yield item
        end
      end
    end
  end
end
