# frozen_string_literal: true

# Feature tour of Ractor Forge.
#
# Run from the repository root with:
#
#   bundle exec ruby -Ilib examples/demo.rb

Warning[:experimental] = false # suppress the Ractor API experimental warning

require "ractor/forge"

Pool = Ractor::Forge::Pool

# Print one named feature section at a time.
def section(title)
  puts
  puts "== #{title}"
  yield
end

section "basic: submit jobs and collect their futures" do
  pool = Pool.new(size: 2, capacity: 4) { |number| number * number }
  pool.start

  futures = (1..4).map { |number| pool.submit(number) }
  puts "results: #{futures.map(&:value).inspect}"

  pool.shutdown
  puts "state after shutdown: #{pool.state}"
end

section "capacity: timed submission when all slots are occupied" do
  pool = Pool.new(size: 1, capacity: 1) do |number|
    sleep 0.1
    number * 10
  end
  pool.start

  first = pool.submit(1)
  second = pool.submit(2, timeout: 0.01)
  puts "second job admitted: #{!second.nil?}"
  puts "first result: #{first.value}"

  pool.shutdown
end

section "future timeout: stop waiting without cancelling the job" do
  pool = Pool.new(size: 1) do |number|
    sleep 0.1
    number * 10
  end
  pool.start

  future = pool.submit(7)
  puts "result before deadline: #{future.value(timeout: 0.01).inspect}"
  puts "eventual result: #{future.value}"

  pool.shutdown
end

section "fail-fast: one job error cancels other outstanding futures" do
  pool = Pool.new(size: 1, capacity: 3) do |input|
    sleep 0.05
    raise ArgumentError, "invalid input" if input == :bad

    input
  end
  pool.start
  futures = %i[bad not_started also_not_started].map { |input| pool.submit(input) }

  outcomes = futures.map do |future|
    future.value
  rescue Ractor::Forge::TaskError => e
    [:failed, e.task_id, e.original_class]
  rescue Ractor::Forge::CancelledError => e
    [:cancelled, e.reason]
  end
  puts "outcomes: #{outcomes.inspect}"

  pool.shutdown
end

section "continue policy: report one task error and keep processing" do
  pool = Pool.new(size: 2, capacity: 3, on_error: :continue) do |input|
    raise ArgumentError, "invalid input" if input == :bad

    input.to_s.upcase
  end
  pool.start

  good = pool.submit(:hello)
  bad = pool.submit(:bad)
  after_error = pool.submit(:world)

  puts "first result: #{good.value}"
  begin
    bad.value
  rescue Ractor::Forge::TaskError => e
    puts "task #{e.task_id}: #{e.message} (original class: #{e.original_class})"
  end
  puts "later result: #{after_error.value}"

  pool.shutdown
end

section "cancellation: cooperate at safe points" do
  pool = Pool.new(size: 1) do |limit, context|
    total = 0
    limit.times do |number|
      context.checkpoint!
      total += number
      sleep 0.01
    end
    total
  end
  pool.start
  future = pool.submit(1_000)

  sleep 0.05
  pool.cancel(reason: "demo stopped")
  begin
    future.value
  rescue Ractor::Forge::CancelledError => e
    puts "future cancelled: #{e.reason}"
  end
  puts "state after cancellation: #{pool.state}"
end

section "Ractor boundary: mutable inputs are copied to workers" do
  pool = Pool.new(size: 1) { |input| input << " processed" }
  pool.start

  input = String.new("job")
  result = pool.submit(input).value
  puts "worker result: #{result.inspect}"
  puts "caller input: #{input.inspect}"

  pool.shutdown
end

section "CPU work: compare serial and pooled execution" do
  jobs = [2_000_000] * 4
  work = Ractor.shareable_proc do |iterations|
    checksum = 0
    iterations.times do |number|
      checksum = (checksum + number * number) % 1_000_003
    end
    checksum
  end

  started_at = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  serial_results = jobs.map { |iterations| work.call(iterations) }
  serial_seconds = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started_at

  pool = Pool.new(size: jobs.size, capacity: jobs.size, &work)
  pool.start
  started_at = Process.clock_gettime(Process::CLOCK_MONOTONIC)
  parallel_results = jobs.map { |iterations| pool.submit(iterations) }.map(&:value)
  parallel_seconds = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started_at
  pool.shutdown

  raise "serial and pooled results differ" unless parallel_results == serial_results

  printf "serial: %<serial>.3fs; pool: %<pool>.3fs; observed speedup: %<speedup>.2fx\n",
         serial: serial_seconds, pool: parallel_seconds,
         speedup: serial_seconds / parallel_seconds
  puts "Illustrative only: timings depend on Ruby, CPU, and system load."
end

section "metrics: inspect outcomes and shut down gracefully" do
  pool = Pool.new(size: 2, capacity: 4, on_error: :continue) { |n| n + 1 }
  pool.start
  futures = [10, 20, 30].map { |n| pool.submit(n) }
  futures.each(&:value)
  pool.close # close is an alias for shutdown

  puts "state: #{pool.state}"
  puts "metrics: #{pool.metrics}"
end

puts
puts "done."
