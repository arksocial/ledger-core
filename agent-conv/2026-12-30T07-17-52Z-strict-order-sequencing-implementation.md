# Strict-order sequencing implementation

## Request

Explicit approval to implement PR #25's strict-order sequencing design, including database migrations and failure-injection tests, with terminal skip and other replay paths disabled. Implementation and tests are sandbox-only; no merge, deployment, production change, or GitHub Actions workflow is included.

## Files changed

- `migrations/0014_command_sequencing.sql` — adds transactional sequence allocation, consumer watermark, independent relay leadership, durable publish attempts, and outbox resolution state with legacy backfill.
- `src/commands.rs` — carries an optional sequence on parsed commands.
- `src/config.rs`, `.env.example` — adds opt-in sequencing, reorder-buffer, relay lease, publish retry, and confirmation-timeout settings.
- `src/error.rs` — adds relay leadership errors.
- `src/db.rs` — implements duplicate-safe sequence allocation, relay fencing, durable publish attempts, sequence-aware execution, watermark advancement, resolution handling, receipt reconciliation, and same-sequence replay requests.
- `src/outbox.rs` — publishes sequence headers with bounded confirmation waits, durable attempts, resolution handling, and relay-fenced status updates.
- `src/queue.rs` — adds the opt-in sequenced consumer with bounded reorder buffering, watermark enforcement, duplicate identity checks, retry-exhaustion blocking, and invalid-payload outcomes.
- `src/admin.rs`, `src/api.rs`, `src/main.rs` — adds the confirmed same-sequence replay operation and rejects DLQ replay in sequenced mode.
- `src/bin/sequencing_e2e_test.rs` — adds real PostgreSQL/RabbitMQ coverage for allocation, backfill, fencing, ordering, full pipeline, replay, invalid payloads, reconciliation, and retry exhaustion.
- `src/bin/outbox_relay_e2e_test.rs` — initializes test topology and verifies relay sequence headers.
- `README.md`, `PROJECT_NOTES.md`, `docs/consumer-sequencing-design.md`, `docs/sequencing-policies.md` — documents rollout, configuration, API, and remaining restrictions.
- `agent-conv/2026-12-30T07-17-52Z-strict-order-sequencing-implementation.md` — this record.

## Summary

- Added contiguous transactional outbox sequences without consuming values for duplicate or changed-payload enqueues.
- Added independent relay leadership and durable publish-attempt tracking without taking outbox row locks during attempt recording.
- Added sequence metadata, bounded confirmation waits, and relay-fenced batched status updates while retaining sequential publish confirmations.
- Added an opt-in sequenced consumer with bounded reorder buffering and atomic ledger/receipt/resolution/watermark commits.
- Added strict pending-resolution behavior, receipt reconciliation for ambiguous confirmations, and explicit same-sequence administrative replay.
- Kept sequencing disabled by default and kept terminal skip, DLQ replay, skipped-outbox replay, and confirmation pipelining disabled.

## Verification commands and results

- `CARGO_HTTP_CAINFO=/tmp/sandbox-proxy/sandbox-proxy-ca-bundle.crt cargo check --all-targets` — passed.
- `CARGO_HTTP_CAINFO=/tmp/sandbox-proxy/sandbox-proxy-ca-bundle.crt cargo test --all-targets --quiet` — **21 passed, 0 failed**.
- `CARGO_HTTP_CAINFO=/tmp/sandbox-proxy/sandbox-proxy-ca-bundle.crt make clippy` — passed with `-D warnings`.
- `git diff --check` — passed.
- Fresh-database migration and writer fencing test — passed.
- `cargo run --bin sequencing_e2e_test` — passed:
  - `legacy_backfill=ok`
  - `concurrent_sequence_allocation=ok`
  - `relay_fencing_and_attempts=ok`
  - `out_of_order_and_duplicate=ok`
  - `relay_sequenced_pipeline=ok`
  - `pending_resolution_and_same_sequence_replay=ok`
  - `invalid_payload_sequence_outcome=ok`
  - `missing_sequence_header_blocked=ok`
  - `receipt_reconciles_pending_sequence=ok`
  - `retry_exhaustion_blocks_sequence=ok`
  - `sequencing_e2e_test=ok`
- Fresh-database `outbox_relay_e2e_test` — passed `crash_before_batch_flush`, `batched_status_flush`, `duplicate_delivery_idempotency`, and the new sequence-header assertion.
- Fresh-database direct regression tests passed: `atomic_journal_e2e_test`, `balance_e2e_test`, `consumer_batch_e2e_test`, `failsafe_e2e_test`, `idempotency_e2e_test`, `observability_e2e_test`, `reversal_e2e_test`, `trial_balance_e2e_test`, and `writer_fencing_e2e_test`.
- Compatibility-mode engine with raw RabbitMQ producers — `fx_e2e_test` passed, including FX revaluation and idempotent replay.
- Temporary HTTP harness `/tmp/sequencing_api_check.py` — passed `api_sequence_replay=ok` and `api_dlq_replay_disabled=ok` against the real loopback API.
- No 20k load benchmark or controlled A/B performance run was performed for this implementation; those require separate load-test approval.

## Full final response

Implemented the approved strict-order sequencing design behind `SEQUENCING_ENABLED=false` by default. Migration `0014` adds the allocator, consumer watermark, independent relay lease, durable publish-attempt table, and outbox resolution state, including a tested legacy backfill. New outbox rows receive contiguous sequences transactionally without duplicate enqueue gaps.

The relay now publishes `x-ledger-sequence`, uses bounded confirmation waits and durable attempt tracking, and fences status updates through independent relay leadership. It retains sequential confirmations; no unsafe confirmation pipelining was added.

The opt-in consumer uses a bounded reorder buffer and sequential execution. It validates sequence identity and resolution state, buffers later deliveries, acknowledges duplicates only with matching durable terminal outcomes, and commits ledger/receipt/resolution/watermark changes atomically. Pending resolutions block automatic publication and execution. Ambiguous confirmations are reconciled from committed receipts. Retry exhaustion leaves the watermark blocked for operator action.

`POST /sequence/replay` implements the confirmed same-sequence administrative replay protocol, including idempotent retry while `replay_requested` and rejection after watermark advancement. `/dlq/replay` is rejected in sequenced mode. Terminal skip and other replay paths remain disabled.

Prioritized follow-ups:

1. Before production cutover, drain old producers/consumers, reconcile legacy rows and receipts, and deploy sequenced producer/consumer components together.
2. After separate load-test approval, run controlled A/B benchmarks at in-flight `1`, `8`, `16`, and `32`, including allocator contention and p50/p95/p99 latency.
3. Keep terminal skip, other replay protocols, and confirmation pipelining blocked until separate design and approval.
4. Promote the temporary HTTP replay check into the permanent integration suite if additional API coverage is desired.
