# Consumer batch processing

## Request

"ahh oke so thats why, can you refactore it so it would be going or processing to the consumer batch service"

## Files changed

- `src/config.rs` — adds `CONSUMER_BATCH_TIMEOUT_MS`, default `10` ms.
- `src/db.rs` — adds the regular-post consumer batch executor with sorted account pre-locking, per-command savepoints, receipts, idempotency handling, and transient rollback.
- `src/queue.rs` — adds bounded delivery collection, regular-post batch dispatch, ordered invalid-delivery handling, single-command fallback, and retry/backpressure preservation.
- `src/bin/consumer_batch_e2e_test.rs` — adds integration coverage for ordered execution, permanent-failure isolation, shared batch receipts, replay, idempotency-key misuse, transient rollback, fencing, version increments, and scope guarding.
- `README.md` and `PROJECT_NOTES.md` — document batch enablement and failure semantics.
- `agent-conv/2026-12-30T01-47-14Z-consumer-batch.md` — this audit record.

## Summary

- The consumer now collects up to `min(AMQP_PREFETCH, 1000)` deliveries within `CONSUMER_BATCH_TIMEOUT_MS` when prefetch is greater than one.
- Only batches containing more than one consecutive regular `post_transaction` command use the new batch executor. Mixed command types and single-delivery batches retain the existing per-command path.
- A regular-post batch uses one outer PostgreSQL transaction. Accounts are pre-locked in sorted order; each command retains its own savepoint, receipt, idempotency check, and ordered result.
- Permanent command failures are isolated and preserve permanent receipts. Transient batch failures roll back the outer transaction and fall back to the existing single-command retry flow.
- Invalid JSON deliveries are handled in sequence rather than being nacked early during collection. Collected deliveries are requeued if pause or circuit-breaker state changes between single-command fallback executions.
- Batch acknowledgements occur only after the outer transaction commits and each command outcome is durable.

## Verification commands and results

- `cargo check --all-targets` — passed.
- `make clippy` (`cargo clippy --all-targets -- -D warnings`) — passed.
- `cargo test --all-targets --quiet` — passed; 20 unit tests passed and other targets reported zero tests.
- Direct integration suite passed: `balance_e2e_test`, `reversal_e2e_test`, `idempotency_e2e_test`, `trial_balance_e2e_test`, `failsafe_e2e_test`, `atomic_journal_e2e_test`, `writer_fencing_e2e_test`, `consumer_batch_e2e_test`, and `observability_e2e_test`.
- `consumer_batch_e2e_test` passed: `ordered_batch_and_permanent_isolation=ok`, `batch_receipt_replay=ok`, `batch_idempotency_misuse=ok`, `transient_batch_rollback=ok`, `batch_fencing=ok`, and `batch_scope_guard=ok`.
- Final RabbitMQ smoke with `AMQP_PREFETCH=100` and `CONSUMER_BATCH_TIMEOUT_MS=100` passed: 27 receipts total, 24 succeeded and three deliberate permanent failures; 21 post receipts had two transaction timestamps, with 20 receipts sharing one batch timestamp. Unbalanced journals and balance drift were both zero.
- Default `AMQP_PREFETCH=1` smoke passed: 27 receipts total and 21 post receipts with 21 distinct transaction timestamps, confirming the original single-command path.
- Final FX E2E passed with `to_balance=16100000`, `pnl_balance=100000`, and `idempotent_replay=ok`.
- `git diff --check` — passed.
- No full 20k/10k throughput benchmark, latency-percentile measurement, or reliable resource measurement was run after this refactor. No performance improvement is claimed from the functional smoke tests.

## Full final response

Implemented consumer batch processing in draft [PR #20](https://github.com/arksocial/ledger-core/pull/20).

Regular `post_transaction` deliveries can now be collected and committed in one outer PostgreSQL transaction when `AMQP_PREFETCH` is greater than one. Each command keeps its own savepoint, receipt, idempotency check, ordering, and failure result. Mixed command types and single deliveries retain the existing path. `CONSUMER_BATCH_TIMEOUT_MS` controls the collection window and defaults to `10` ms.

Permanent failures are isolated with permanent receipts. Transient batch failures roll back the outer transaction and use the existing single-command retry flow. Fencing is checked at batch transaction start and commit, and collected deliveries are requeued on leadership or backpressure transitions.

Verification passed for compilation, strict Clippy, unit tests, direct PostgreSQL integration tests, writer fencing, the new batch integration test, observability, a real RabbitMQ batch smoke test, the default single-delivery path, and FX E2E.

The remaining step is a separately approved release-mode 20k/10k A/B benchmark with latency and resource measurements to determine the actual throughput improvement. The functional batch implementation is complete; a performance improvement is not yet claimed.

Prioritized follow-ups:

1. Review [PR #20](https://github.com/arksocial/ledger-core/pull/20) and monitor its CI.
2. Run the release-mode 20k/10k A/B benchmark after explicit load-test approval.
3. If further optimization is needed, evaluate bulk SQL execution separately while preserving the same receipt, ordering, idempotency, and fencing guarantees.
