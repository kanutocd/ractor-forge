## [Unreleased]

- Define explicit pool lifecycle states and require `start` before submission.
- Add `:fail_fast` as the default error policy and preserve `:continue` as an opt-in.
- Distinguish failed and cancelled futures, and define disjoint terminal metrics.
- Document the cooperative cancellation contract and Ruby 4.0/4.1 compatibility policy.
- Add contract tests for lifecycle transitions, failure policies, and metric invariants.
- Add scaffold files.
- Expose the configured worker count through `Pool#size` and add `Pool#close` as a `shutdown` alias.
- Harden pipeline startup and teardown, joining owned workers and waking submitters when shutdown begins.
- Raise `StartupError` after partial startup cleanup and settle accepted futures on startup failure.
- Test partial worker startup, source and terminal failures, and concurrent lifecycle calls.
- Clarify that capacity bounds outstanding task count across the pipeline, while pipeline push links remain individually unbounded and queue depth reports only the Pool input queue.
- Stress the global capacity bound and blocked submission with a slow single-lane worker.
- Preserve task identity when result transfer fails, and keep fail-fast queued tasks out of pipeline links so they can be cancelled before execution.
- Test concurrent task failures, queued cancellation, uncopyable results, and submitters blocked when a failure occurs.
- Add idempotent `Pool#cancel`, cooperative `TaskContext` checkpoints, cancellation reasons, and cancellation propagation to queued and running tasks.
- Test cancellation before start, during queued and active work, during fail-fast, and repeated cancellation.
- Expose Ractor-reported active workers and document throughput and service-time metric definitions.
- Test immutable metric snapshots across lifecycle and outcome states, including concurrent reads.
