# Ractor Forge examples

These runnable examples demonstrate the public pool API and its behavior.
They are small feature demonstrations, not benchmarks.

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

Override `REDIS_URL` or `DATABASE_URL` if you use different local endpoints.
