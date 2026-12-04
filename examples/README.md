# Ractor Forge examples

These runnable examples demonstrate the public pool API and its behavior.
The Redis and PostgreSQL examples include one-run serial-versus-pool timings for
the same fetch-and-process jobs. Treat them as illustrative measurements, not
benchmarks: results depend on local service latency, warm caches, Ruby, and system
load. Increase the job counts with `BENCHMARK_JOBS_PER_TENANT` or
`BENCHMARK_JOBS_PER_LANE` to make timings easier to observe. The PostgreSQL
example can also generate a larger pgvector table with `BENCHMARK_DATASET_SIZE`;
seed generation and `ANALYZE` are excluded from the measured times. For example:

~~~sh
BENCHMARK_DATASET_SIZE=100000 BENCHMARK_JOBS_PER_LANE=30 BUNDLE_WITH=examples bundle exec ruby -Ilib examples/postgres_connection_pool.rb
~~~

The example removes and recreates only its own `benchmark-*` rows each run.

The feature-tour format is inspired by the [Ractor::Pipeline examples](https://github.com/ko1/ractor-pipeline/tree/master/examples).

From the repository root, install the development dependencies and run:

~~~sh
bundle install
bundle exec ruby -Ilib examples/demo.rb
~~~

## Available examples

| File | Demonstrates |
|---|---|
| [demo.rb](demo.rb) | Futures, capacity limits, timeouts, fail-fast and continue policies, cooperative cancellation, Ractor message copying, CPU work, metrics, and shutdown |
| [worker_local_resource.rb](worker_local_resource.rb) | Per-worker resource creation, reuse, eager startup readiness, and cleanup in the owning Ractor |
| [keyed_work.rb](keyed_work.rb) | Stable key affinity, per-key FIFO execution, and simultaneous work on separate key lanes |
| [redis_connection_pool.rb](redis_connection_pool.rb) | Worker-local Redis connections, keyed tenant affinity, connection reuse, and CPU-side processing |
| [postgres_connection_pool.rb](postgres_connection_pool.rb) | Worker-local PostgreSQL connections, pgvector nearest-neighbor queries, and keyed lane affinity |

The CPU comparison in demo.rb checks that serial and pooled results match.
Its timing is illustrative and depends on the Ruby version, CPU, and system
load; use a dedicated benchmark for performance decisions.

Add future runnable examples to this index with a short description of the
behavior they demonstrate.

## Redis and PostgreSQL examples

These integration examples use optional `redis` and `pg` gems from the `:examples`
Gemfile group; neither is a runtime dependency of Ractor Forge. From the repository
root, install that group, then start the local services:

~~~sh
BUNDLE_WITH=examples bundle install
docker compose -f examples/compose.yaml up -d --wait
BUNDLE_WITH=examples bundle exec ruby -Ilib examples/redis_connection_pool.rb
BUNDLE_WITH=examples bundle exec ruby -Ilib examples/postgres_connection_pool.rb
docker compose -f examples/compose.yaml down
~~~

The Compose file binds Redis to `127.0.0.1:16379` and PostgreSQL to
`127.0.0.1:15432`, and health-checks both services. PostgreSQL initializes a
small pgvector dataset from [postgres/init.sql](postgres/init.sql). Use
`docker compose -f examples/compose.yaml down -v` only when you also want to
remove the services' stored data.

## Observing PostgreSQL concurrency

Run the PostgreSQL example with enough jobs to keep the workers busy. While it is
running, query `pg_stat_activity` from another terminal:

~~~sh
docker compose -f examples/compose.yaml exec -T postgres \
  psql -U ractor_forge -d ractor_forge_examples \
  -c "SELECT pid, state, wait_event_type, wait_event FROM pg_stat_activity WHERE datname = current_database() AND state = 'active' AND query LIKE 'SELECT id, label, embedding%';"
~~~

Multiple rows with distinct PIDs in one snapshot show PostgreSQL is executing
multiple example queries concurrently. An `IO` wait event such as
`AioIoCompletion` means that backend was waiting for asynchronous I/O at that
instant.

To inspect the Ruby process's native threads while the example runs:

~~~sh
ps -L -p "$(pgrep -n -f '[r]uby -Ilib examples/postgres_connection_pool.rb')" \
  -o pid,tid,psr,pcpu,stat,comm
~~~

This shows the Ruby/Ractor and support threads, but a thread listing alone does
not prove simultaneous execution. `%CPU` is averaged over the process lifetime,
and this example's database query work runs in PostgreSQL backends.

Override `REDIS_URL` or `DATABASE_URL` if you use different local endpoints.
