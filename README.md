# Ractor Forge

Ractor Forge is an experimental bounded CPU job pool for Ruby. It runs a
shareable work block in persistent Ractor workers, returns a `Future` for each
submitted job, and drains accepted work during graceful shutdown. The pipeline
topology and demand scheduling are provided by
[`ractor-pipeline`](https://github.com/kanutocd/ractor-pipeline).

Requires Ruby 4.0 or newer. Ruby's Ractor API and this project are experimental.

## Development setup

The Gemfile uses the `kanutocd/ractor-pipeline` GitHub fork for development;
the gemspec records `ractor-pipeline` as a runtime dependency. Run `bin/setup`,
then `bundle exec rake`.

## Usage

```ruby
require "ractor/forge"

pool = Ractor::Forge::Pool.new(size: 4, capacity: 16) do |input|
  expensive_cpu_work(input)
end

futures = (1..10).map { |n| pool.submit(n) }
results = futures.map(&:value)

pool.shutdown
```

`capacity` limits all accepted but not yet completed tasks, including work
already in the pipeline and currently executing. `submit` blocks when that
limit is reached. Pass `timeout:` to return `nil` instead of waiting for a slot:

```ruby
future = pool.submit(input, timeout: 0.1)
raise "pool is busy" unless future
```

`Future#value` waits for the result. It accepts an optional timeout in seconds;
it returns `nil` if the task has not completed by then. A task that raises a
`StandardError` causes `value` to raise `Ractor::Forge::TaskError`, which
provides `task_id`, `original_class`, and `original_backtrace`.

The work block must be Ractor-shareable. Inputs and successful results are sent
across Ractor boundaries using Ruby's normal copying rules, so results must be
sendable. The block should perform CPU work and avoid relying on mutable state
outside its Ractor.

`shutdown` stops accepting submissions, finishes all accepted tasks, and waits
for the worker pipeline to exit. It is safe to call repeatedly. `metrics`
returns a frozen snapshot with worker count, queue depth, accepted/completed/
failed counts, in-flight count, average service time, and average throughput
since pool creation.

## Current scope

The first version handles independent jobs in one process. It does not restart
failed workers, retry jobs, or support priorities, keyed routing, distributed
execution, or forced cancellation. If the pipeline itself fails, outstanding
futures fail and the pool enters `:failed` state. Per-job `StandardError`s do
not stop other jobs.

## License

MIT. See [LICENSE.txt](LICENSE.txt).
