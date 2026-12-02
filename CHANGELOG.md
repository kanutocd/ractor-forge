## [Unreleased]

- Define explicit pool lifecycle states and require `start` before submission.
- Add `:fail_fast` as the default error policy and preserve `:continue` as an opt-in.
- Distinguish failed and cancelled futures, and define disjoint terminal metrics.
- Document the cooperative cancellation contract and Ruby 4.0/4.1 compatibility policy.
- Add contract tests for lifecycle transitions, failure policies, and metric invariants.
- Add scaffold files.
- Expose the configured worker count through `Pool#size` and add `Pool#close` as a `shutdown` alias.
