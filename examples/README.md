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

The CPU comparison in demo.rb checks that serial and pooled results match.
Its timing is illustrative and depends on the Ruby version, CPU, and system
load; use a dedicated benchmark for performance decisions.

Add future runnable examples to this index with a short description of the
behavior they demonstrate.
