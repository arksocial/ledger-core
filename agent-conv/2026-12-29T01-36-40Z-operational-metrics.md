# Operational observability metrics

## Request

Implement phase 2 operational observability for ledger-core: processed, failed, and replayed command counters; processing latency and error rates; preserve existing queue and DLQ metrics; add tests and documentation. The user approved implementation and delivery with “Yes, please. Yes, please. Send it.”

## Files changed

- `src/metrics.rs` — process-local atomic counters and latency snapshots with unit tests
- `src/main.rs` — shared metrics wiring for the API and single-writer consumer
- `src/queue.rs` — command arrival, outcome, invalid-payload, batch, retry, and latency instrumentation
- `src/api.rs` — operational metrics response and replay counter updates
- `src/admin.rs` — replay callback for counting each confirmed replay without changing existing replay behavior
- `src/bin/observability_e2e_test.rs` — RabbitMQ coverage for operational replay metrics and existing queue/DLQ assertions
- `README.md` — metric names, units, retry semantics, and verification documentation
- `PROJECT_NOTES.md` — operational observability architecture and project structure
- `docs/feature-roadmap.md` — phase 2 implementation status and completion criteria
- `agent-conv/2026-12-29T01-36-40Z-operational-metrics.md` — this record

## Summary

- Added received, succeeded, permanent-failure, transient-failure, invalid-payload, and DLQ-replayed counters.
- Added error-rate and processing-latency snapshots with millisecond units.
- Preserved the existing `queue` and `dlq` metric objects and added an `operational` object to `GET /metrics`.
- Instrumented individual commands and micro-batches, including permanent failures, transient retries, and whole-batch requeues.
- Counted replayed messages only after confirmed publish and DLQ acknowledgement, including partial replay progress.
- Kept metrics process-local and excluded command payloads, tokens, and secrets.

## Verification

- `cargo check --all-targets` — passed with existing dead-code warnings.
- `cargo test --all-targets --quiet` — passed, including the new metrics unit tests.
- `cargo clippy --all-targets` — passed with existing dead-code warnings.
- `cargo run --bin balance_e2e_test` — passed.
- `cargo run --bin reversal_e2e_test` — passed.
- `cargo run --bin fx_e2e_test` — passed.
- `cargo run --bin observability_e2e_test` — passed; queue metrics, confirmed replay, operational replay metrics, and unroutable replay preservation verified.
- `cargo run --bin trial_balance_e2e_test` — passed.
- Isolated loopback API smoke test — valid and permanently failing commands produced the expected counters, latency count, and error rate; existing queue and DLQ fields remained present.
- `git diff --check` — passed.

## Final response summary

Operational observability is implemented and verified. Committed as `eb2dcfc`, pushed on `vibe/operational-metrics-3d6ba3`, and opened as PR #8 at https://github.com/arksocial/ledger-core/pull/8. CI monitoring found no checks or Actions runs because GitHub Actions CI was removed in PR #5. The user approved marking the PR ready for review; it is open, non-draft, and has a clean merge state.
