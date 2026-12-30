# Relay phase metrics

## Request

Add temporary, opt-in phase-level metrics for the outbox relay so the next slowness check can distinguish outbox fetch/polling time, RabbitMQ publish calls, publisher-confirmation waits, and `mark_outbox_sent` database updates. Do not run the 20k load benchmark without separate approval.

## Files changed

- `src/outbox.rs` — added bounded recent-sample latency histograms, periodic summaries, and phase timing around the existing relay operations.
- `src/config.rs` — added the `RELAY_PHASE_METRICS` environment setting, defaulting to `false`.
- `.env.example`, `README.md`, `PROJECT_NOTES.md` — documented the diagnostic flag and its output.
- `agent-conv/2026-12-30T02-18-18Z-relay-phase-metrics.md` — this record.

## Summary

- `src/outbox.rs:16-145` keeps only the latest 4,096 samples per phase and logs count, average, p50, p95, p99, and maximum latency every five seconds when enabled.
- `src/outbox.rs:208-266` separately measures outbox fetches, publish calls, confirmation waits, and outbox status updates. Polling sleeps are measured at `src/outbox.rs:147-153`.
- The existing mandatory publish, publisher confirmation, routing check, retry, and `mark_outbox_sent` ordering remain unchanged. No command payloads or credentials are logged.
- The metrics are process-local diagnostics and are disabled by default through `src/config.rs:17,52`.

## Verification

- `cargo check --all-targets` — passed from `/workspace/github__arksocial__ledger-core`.
- `cargo test --lib outbox::tests -- --nocapture` — 1 passed; the bounded recent-sample test passed.
- `cargo test --all-targets --quiet` — 21 passed, 0 failed.
- `make clippy` — passed with `cargo clippy --all-targets -- -D warnings`.
- `cargo run --bin observability_e2e_test` — passed: queue metrics, broker health, confirmed DLQ replay, replay marker, operational metrics, and unroutable replay preservation.
- `cargo run --bin failsafe_e2e_test` — passed: outbox idempotency, receipt replay, permanent receipt/replay, retry attempts, and reconciliation pause/fail-closed checks.
- `git diff --check` — passed.
- The 20k-transaction/10k-account benchmark was not run. It requires explicit load-test approval.

## Final response

Implemented opt-in relay phase metrics. Set `RELAY_PHASE_METRICS=true` to emit five-second summaries for fetch, publish, confirmation, database status-update, and polling-sleep latency. Each phase retains a bounded recent window of 4,096 samples and reports count, average, p50, p95, p99, and maximum latency without logging payloads.

The relay's publish confirmation and `mark_outbox_sent` sequence is unchanged. Verification passed: all-target compilation, 21 unit tests, Clippy with warnings denied, the broker observability integration test, the failsafe outbox integration test, and `git diff --check`.

The next step is to run the same loopback 20k/10k benchmark with this flag enabled and compare the phase timings. That load test has not been run and still needs explicit approval. If confirmation wait dominates, investigate bounded pipelined confirmations with ordering preservation; if the database update dominates, evaluate batched status updates; if polling dominates, tune polling/fetch behavior.
