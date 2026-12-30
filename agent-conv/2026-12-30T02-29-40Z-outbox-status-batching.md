# Outbox relay status batching

## Request

"yes please" — approval to implement bounded `mark_outbox_sent` batching with crash and idempotency tests, based on the measured relay confirmation and database-update costs.

## Files changed

- `src/outbox.rs` — collects sequentially confirmed command IDs and flushes them in bounded batches on completion, pause, or publish error.
- `src/db.rs` — adds `mark_outbox_sent_batch` using one PostgreSQL `UPDATE ... WHERE command_id = ANY($1)` statement.
- `src/bin/outbox_relay_e2e_test.rs` — adds real PostgreSQL/RabbitMQ coverage for crash-before-flush recovery, batched status timestamps, duplicate publication, and idempotent execution.
- `README.md`, `PROJECT_NOTES.md` — documents batch bounds, at-least-once crash behavior, metrics semantics, and the new integration test.
- `agent-conv/2026-12-30T02-29-40Z-outbox-status-batching.md` — this record.

## Design and invariants

- Publish order is unchanged: each message is still published sequentially with mandatory routing and a broker confirmation before its ID is collected.
- The confirmed-ID vector is bounded by the existing outbox fetch bound, capped at `1,000` rows by `pending_outbox`.
- Confirmed IDs are flushed at batch completion, when pause/breaker state stops collection, and before returning a publish error.
- A single SQL statement atomically marks the batch sent. If the process crashes before the flush, all unflushed rows remain `pending` and may be republished. This is an intentional larger at-least-once duplicate window; command IDs, payload hashes, receipts, and ledger idempotency prevent duplicate accounting effects.
- No migration, configuration, API schema, or ledger accounting rule changed.

## Verification commands and results

- `CARGO_HTTP_CAINFO=/tmp/sandbox-proxy/sandbox-proxy-ca-bundle.crt cargo check --all-targets` — passed.
- `cargo test --all-targets --quiet` — 21 passed, 0 failed.
- `make clippy` — passed with `cargo clippy --all-targets -- -D warnings`.
- `cargo run --bin outbox_relay_e2e_test` — passed twice:
  - `crash_before_batch_flush=ok`
  - `batched_status_flush=ok`
  - `duplicate_delivery_idempotency=ok`
  - `outbox_relay_e2e_test=ok`
- `cargo run --bin failsafe_e2e_test` — passed.
- `cargo run --bin idempotency_e2e_test` — passed.
- `cargo run --bin observability_e2e_test` — passed.
- `cargo run --bin consumer_batch_e2e_test` — passed.
- `git diff --check` — passed.
- Rustfmt check passed for `src/outbox.rs` and the new test file. The repository's existing `src/db.rs` formatting differences were left untouched.

The first two test-harness attempts failed for harness reasons: a passive queue declaration closed the polling channel, and aborting a Tokio task did not cancel the already-blocked PostgreSQL statement. The test now uses fresh polling channels and explicitly cancels the blocked backend query. The final test passed twice. No dedicated broker connection-failure injection test was run; the publish-error flush branch is implemented but not separately exercised.

The post-fix 20k-transaction/10k-account benchmark was not run. It requires explicit load-test approval and must be compared with the diagnostic run at `246.323122` transactions/sec using the same workload.

## Full final response

Implemented bounded outbox status batching. The relay still performs sequential confirmed publishes, but now collects confirmed IDs and marks them sent with one batched PostgreSQL update instead of one update per message. Flushes occur at batch completion, pause/breaker stops, and publish errors. The batch is bounded by the existing outbox fetch limit of at most 1,000 rows.

The crash test blocks the status update after confirmed publication, cancels the relay/backend operation, verifies that rows remain pending, restarts the relay, and verifies duplicate publication followed by exactly one ledger effect per command. It also verifies that rows flushed together share one `sent_at` timestamp. All related unit, lint, failsafe, idempotency, observability, and consumer-batch checks passed.

The intentional trade-off is a larger at-least-once duplicate window for unflushed rows. This is safe only because the existing command ID, payload hash, receipt, and ledger idempotency protections remain intact; it is not exactly-once delivery.

Prioritized next steps:

1. Run the approved same-workload release benchmark with relay phase metrics enabled to measure the actual improvement; this requires separate load-test approval.
2. If confirmation waits remain dominant, design bounded confirmation pipelining with an explicit ordering policy rather than publishing concurrently without ordering.
3. Before merging [PR #20](https://github.com/arksocial/ledger-core/pull/20), resolve the existing pause/breaker coordination, consumer byte-bound, timeout-documentation, and automated broker regression-test findings.
