# Optimize main consumer batch reads

## Request

Fix the slow consumer/database batch path on current `main` without changing the closed sequencing implementation or weakening accounting, ordering, idempotency, fencing, receipt, or recovery guarantees.

## Files changed

- `src/db.rs`
- `src/bin/consumer_batch_e2e_test.rs`
- `agent-conv/2026-12-30T08-12-20Z-optimize-main-batch-read-cache.md`

## Summary

The durable consumer batch path previously locked account codes in bulk but then performed repeated per-command SQL reads for account state and transaction idempotency state. This change bulk-loads those rows once per batch transaction and uses an in-memory read cache for subsequent commands in that transaction.

The cache preserves the existing command boundary:

- Account rows are still locked with `ORDER BY code FOR UPDATE`.
- Commands execute sequentially in their original order.
- Per-command savepoints, permanent-failure isolation, transient batch rollback, receipt replay, payload-hash checks, account version increments, and balance snapshots remain in place.
- A per-command checkpoint restores only the accounts and idempotency key that the command can modify if execution or receipt finalization fails, preventing stale cache state after savepoint rollback.
- Direct single-command posts retain the original SQL fallback and sorted currency-validation behavior.
- Relay confirmation and outbox behavior were not changed.

A regression case was added for two envelopes with different command IDs, the same idempotency key, and identical payloads. The first posts, the second replays, exactly one transaction and balance effect exist, and both receipts succeed.

## Verification

All database integration commands used a newly created isolated PostgreSQL database and dropped it afterward:

- `cargo check --all-targets` — passed.
- `cargo run --bin consumer_batch_e2e_test` with `DATABASE_URL=<fresh-database-url>` — passed: `ordered_batch_and_permanent_isolation=ok`, `batch_receipt_replay=ok`, `batch_idempotency_misuse=ok`, `transient_batch_rollback=ok`, `batch_fencing=ok`, `batch_same_key_idempotency=ok`, `batch_scope_guard=ok`, `consumer_batch_e2e_test=ok`.
- `cargo run --bin atomic_journal_e2e_test` with `DATABASE_URL=<fresh-database-url>` — passed: `single_final_net=ok`, `batch_final_net=ok`, `single_invalid_final=ok`, `batch_invalid_final=ok`, `batch_sequential=ok`, `single_frozen_entry=ok`, `batch_frozen_entry=ok`, `batch_overflow_isolation=ok`.
- `cargo run --bin idempotency_e2e_test` with `DATABASE_URL=<fresh-database-url>` — passed all seven checks: account configuration, transaction payload binding, batch payload binding, hold payload binding, FX payload binding, revaluation payload binding, and reversal payload binding.
- `cargo test --all-targets --quiet` — passed: 21 passed, 0 failed.
- `CARGO_HTTP_CAINFO=/tmp/sandbox-proxy/sandbox-proxy-ca-bundle.crt make clippy` — passed with `-D warnings`.
- `git diff --check` — passed.

No new 20k/10k load benchmark was run because separate load-test approval is required. Throughput improvement is therefore not yet measured; the change is a correctness-checked reduction in database reads, not a claimed benchmark result.

## Full final response

The compatibility consumer was slow because each command in a durable batch could issue separate SQL reads for the same accounts and idempotency keys. The implementation now bulk-loads account state and transaction idempotency state once in `src/db.rs:646-718`, then reuses that state in `src/db.rs:1245-1437` while retaining the existing writes and receipt flow.

The important correctness safeguard is `BatchCacheCheckpoint` in `src/db.rs:54-100`: if a command fails after changing cached state, the checkpoint restores the affected entries before `handle_command_error_in_tx` rolls back to the command savepoint (`src/db.rs:731-849`). This avoids a later command in the same batch observing balances or idempotency records that PostgreSQL rolled back.

The new regression at `src/bin/consumer_batch_e2e_test.rs:293-335` verifies same-batch idempotency with distinct command IDs. Existing tests also verify permanent-failure isolation, receipt replay, transient rollback, fencing, sequential balance updates, and payload-hash misuse.

Prioritized next steps:

1. With explicit load-test approval, run a controlled compatibility-path benchmark against the same workload and report throughput and latency before claiming a performance improvement.
2. Review any further write-side batching separately; do not pipeline relay confirmations or change command ordering without an approved ordering design.
3. Keep the closed sequencing implementation and Phase 4 design unchanged.
