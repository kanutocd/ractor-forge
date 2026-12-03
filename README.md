# Ractor Forge

Ractor Forge is an experimental bounded CPU job pool for Ruby. It runs a
shareable work block in persistent Ractor workers, returns a `Future` for each
accepted job, and drains accepted work during graceful shutdown. The pipeline
topology and demand scheduling are provided by
[`ractor-pipeline`](https://github.com/ko1/ractor-pipeline).

Requires Ruby 4.0 or newer. Ruby's Ractor API and this project are experimental.
CI requires Ruby 4.0.6 and tracks Ruby 4.1 preview as an allowed-to-fail job;
the suite checks Ractor shareability and task behavior on each CI runtime.

See the [generated API reference](https://kanutocd.github.io/ractor-forge/).

## Usage

```ruby
require "ractor/forge"

pool = Ractor::Forge::Pool.new(size: 4, capacity: 16, on_error: :fail_fast) do |input|
  expensive_cpu_work(input)
end

pool.state #=> :initialized
pool.start
futures = (1..10).map { |n| pool.submit(n) }
results = futures.map(&:value)

pool.shutdown
```

## Worker-local resources

A pool can create one resource inside each worker Ractor, reuse it for that
worker's jobs, and close it during shutdown. The factory and optional closer
must be Ractor-shareable; the resource they create may be unshareable because
it never leaves its owner. Resource setup is eager, so `start` returns only
after every worker is ready. Resource-enabled work receives `TaskContext` as
its second argument and reads the local resource with `context.resource`.

```ruby
factory = Ractor.shareable_proc do |_worker_index|
  File.open("input.dat", "rb")
end
closer = Ractor.shareable_proc(&:close)

pool = Ractor::Forge::Pool.new(
  size: 4,
  worker_resource: { factory:, close: closer }
) do |record, context|
  offset, length = record
  context.resource.seek(offset)
  context.resource.read(length).bytes.sum
end
```

If setup fails, `start` raises `StartupError` after initialized workers are
cleaned up. A cleanup failure after successful work makes the pool `:failed`
and raises `CleanupError` from `shutdown`. Cleanup failures are attached as
secondary errors when a job failure is already primary. Resources remain
worker-local during graceful shutdown and cooperative cancellation.

Pass `key:` to `submit` when related jobs must use the same worker. The key
must be Ractor-shareable and keep stable `hash` behavior while the pool runs.
The lane is selected with `key.hash % size`; this mapping is local to that pool
run. Keyless jobs continue using demand scheduling. A hot key can leave other
workers idle. All keyed and keyless jobs count against the same global
`capacity`; when it is full, submission blocks or returns `nil` on timeout,
even if another worker is idle. The pool does not steal keyed jobs or remap
keys, and resizing is not supported.

```ruby
pool.submit([:account, 42], key: 42)
```

`capacity` limits the number of accepted tasks whose futures have not settled.
It counts tasks in the Pool queue, in pipeline links, executing, or awaiting
result delivery. `submit` blocks when that limit is reached. Pass `timeout:` to
return `nil` without admitting the task if no slot becomes available:

```ruby
future = pool.submit(input, timeout: 0.1)
raise "pool is busy" unless future
```

Cancellation and fail-fast failure can settle a future while its worker code is
still unwinding. The pool still waits for the worker pipeline to exit before
`cancel` returns.

`queue_depth` in `metrics` counts only tasks waiting in the Pool's input queue;
it is distinct from `in_flight`. The current Pool topology has no tee or fan-out,
and each input produces one result. The underlying `ractor-pipeline` push links,
including single-lane links, are individually unbounded, so `queue_depth` can be
lower than `in_flight` while tasks wait in those links. The global capacity
limit bounds the number of outstanding tasks across this topology, not their
combined byte size. A single large input or result can still consume substantial
memory.

`Future#value` waits for the result. It accepts an optional timeout in seconds;
it returns `nil` if the task has not completed by then. A task that raises a
`StandardError` or a result that cannot be copied across a Ractor boundary
causes `value` to raise `Ractor::Forge::TaskError`, which provides `task_id`,
`worker_index`, `original_class`, and `original_backtrace`.

Pools have explicit states: `:initialized`, `:running`, `:stopping`,
`:cancelling`, `:cancelled`, `:stopped`, and `:failed`. Construction does not
start workers. Call `start` before submitting jobs. `shutdown` is idempotent;
it stops admission and drains accepted work. Calling `shutdown` before `start`
moves directly to `:stopped`.
Submitting before `start` raises `StateError`; submitting after shutdown starts
raises `ClosedError`. `close` is an alias for `shutdown`, and `pool.size` returns
the configured worker count.
`start` waits until the worker pipeline and feeder are established. If worker
startup fails, it joins the dispatcher, settles accepted futures, and raises
`StartupError` with the startup exception as its cause.

The default `on_error: :fail_fast` fails the pool on the first job error. The
failing future raises `TaskError` with its task and worker identity. Other
outstanding futures are cancelled, and running work is signalled to stop
cooperatively. A worker that fails outside ordinary job-error handling is not
restarted: keyed tasks queued for that worker fail with `TaskError`, while
other accepted tasks are cancelled because the pipeline has stopped. No job is
retried automatically. Select
`on_error: :continue`
to isolate a task error to that future and continue processing later jobs:

```ruby
pool = Ractor::Forge::Pool.new(size: 4, on_error: :continue) do |input|
  parse_and_transform(input)
end
pool.start
```

The work block must be Ractor-shareable. Inputs and successful results are sent
across Ractor boundaries using Ruby's normal copying rules, so results must be
sendable. The block should perform CPU work and avoid relying on mutable state
outside its Ractor.

Calling `cancel` stops admission, discards queued work, marks outstanding
futures cancelled, and signals active task contexts. The call waits for the
pipeline to exit and each initialized worker resource to be closed by its
owner. Active blocks must cooperate or return; Forge does not interrupt them.
Graceful `shutdown` instead drains accepted work before closing worker
resources. Cleanup errors are reported, and cleanup failures are attached as
secondary errors when a task failure is already primary.

`shutdown` stops accepting submissions, finishes all accepted tasks, and waits
for the worker pipeline to exit. It is safe to call repeatedly. `metrics`
returns a frozen snapshot with `submitted`, `completed`, `failed`, `cancelled`,
`in_flight`, `active_workers`, and `queue_depth`, plus throughput and average
service time. `workers` is the configured pool size; `active_workers` counts
workers reported as executing user work; the gauge is updated through worker
lifecycle messages and can briefly lag a transition. `queue_depth` counts
tasks in the Pool input queue. `in_flight` counts accepted tasks whose futures
do not yet have a terminal outcome.
`completed` counts successful tasks; `failed` and `cancelled` count futures
settled with those outcomes. Throughput is completed tasks divided by elapsed
monotonic time since `start`. Average service time is the arithmetic mean of
worker-reported service durations for completed and failed tasks, in seconds;
cancellations are excluded. Before start, both rate and average are zero. At
each snapshot:

```text
submitted = completed + failed + cancelled + in_flight
```

Explore the runnable [examples](examples/README.md) for complete usage scenarios.

## Cancellation

`shutdown` is a graceful drain. `cancel(reason:)` stops admission, settles all
outstanding futures as cancelled, and signals running work to stop at a safe
point. It is idempotent and waits for the pipeline to exit, even if futures
have already settled. Cancelling a pool before `start` moves it directly to
`:cancelled`.

Existing one-argument work blocks keep working. To cooperate with cancellation,
declare a second positional argument for the task context:

```ruby
pool = Ractor::Forge::Pool.new(size: 4) do |input, context|
  input.each_slice(1_000) do |batch|
    context.checkpoint!
    process_batch(batch)
  end
end

pool.start
future = pool.submit(input)
pool.cancel(reason: "request no longer needed")
```

`TaskContext#cancelled?` polls the request, `#reason` returns its string reason
after cancellation, and `#checkpoint!` raises `CancellationError` with that
reason. A context-aware job can also rescue the exception for local cleanup;
the future is already settled as cancelled, while `cancel` waits for the job to
return. `Future#value` raises `CancelledError`, which exposes `#reason`.

Cancellation is cooperative for running work. A job that does not check its
context continues until it returns, so `cancel` and `shutdown` can wait
indefinitely for uncooperative work. Ruby cannot forcibly interrupt arbitrary
code running in a Ractor. Fail-fast uses the same signal to notify active
contexts after a task error.

## Current scope

The first version handles independent jobs in one process. It does not restart
failed workers, retry jobs, or support priorities, keyed routing, or distributed
execution. The `:continue` error policy is opt-in; retries are not automatic.
If the pipeline itself fails outside an in-progress cancellation, outstanding
futures fail and the pool enters `:failed` state.

## Development setup

The Gemfile uses the `kanutocd/ractor-pipeline` GitHub fork for development;
the gemspec records `ractor-pipeline` as a runtime dependency. Run `bin/setup`,
then `bundle exec rake`.

## License

MIT. See [LICENSE.txt](LICENSE.txt).
