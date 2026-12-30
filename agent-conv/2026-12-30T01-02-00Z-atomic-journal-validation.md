# Atomic journal final-net validation

## Request

Confirm whether repeated account references were already handled correctly before PR #16/#17, then implement the user-approved final-net funds-validation policy for regular single and batch journals. Preserve original entries, account-status checks, ordered snapshots, sequential batch behavior, and per-journal version increments. Deliver through a new task branch and draft PR rather than reopening closed PR #17.

## Files changed

- `src/db.rs` — separates entry-status validation from final-balance validation; regular single and batch posting now aggregate repeated account deltas, preserve transaction-local snapshots, commit final net balances, and increment versions once per accepted journal. Batch snapshot overflow is isolated as a per-command error.
- `src/bin/atomic_journal_e2e_test.rs` — adds baseline and regression coverage for single and batch repeated accounts, ordered snapshots, invalid final balances, sequential batches, frozen entries, version stability, and overflow isolation.
- `README.md`, `PROJECT_NOTES.md` — documents the approved final-net policy and new integration test.
- `agent-conv/2026-12-30T01-02-00Z-atomic-journal-validation.md` — this task record.

## Baseline confirmation

The new test was first run against unmodified `main` code. It exited `1` and reported both:

- `single_final_net=rejected: insufficient funds ... balance=100, delta=-150`
- `batch_final_net=rejected: insufficient funds ... balance=100, delta=-150`

This confirmed that the existing single path performed another per-entry funds check after its aggregate check, and the batch path validated each entry independently.

## Summary and design

The approved policy is final-net validation for atomic journals. Closed and frozen-account status checks remain per original entry. Held-funds and non-negative-balance checks apply to each account’s final net balance. Original entries and ordered transaction-local snapshots are preserved, but only the final net balance is committed.

Batch processing computes final balances and next version values before changing shared state. Snapshot calculation errors, including overflow, produce a per-command error instead of aborting the entire batch. Valid later commands can still commit.

## Verification commands and results

All database commands used the local loopback-only PostgreSQL/RabbitMQ test environment; credentials are omitted from this record.

- `cargo check --all-targets` — passed.
- `cargo test --all-targets --quiet` — passed; 20 unit tests passed and all other targets reported zero tests.
- `make clippy` — passed with `-D warnings`.
- `cargo run --bin atomic_journal_e2e_test` — passed: `single_final_net=ok`, `batch_final_net=ok`, `single_invalid_final=ok`, `batch_invalid_final=ok`, `batch_sequential=ok`, `single_frozen_entry=ok`, `batch_frozen_entry=ok`, and `batch_overflow_isolation=ok`.
- `cargo run --bin balance_e2e_test` — passed.
- `cargo run --bin writer_fencing_e2e_test` — passed, including commit-time lease expiry.
- `cargo run --bin reversal_e2e_test` — passed.
- `cargo run --bin idempotency_e2e_test` — passed.
- `cargo run --bin trial_balance_e2e_test` — passed.
- `cargo run --bin failsafe_e2e_test` — passed.
- `cargo run --bin fx_e2e_test` — passed with the loopback engine and RabbitMQ.
- `cargo run --bin observability_e2e_test` — passed.
- `BENCH_COUNT=20 cargo run --bin bench_e2e_rmq` — passed; all 20 deliveries were processed, with deliberate invalid cases routed to DLQ.
- `git diff --check` — passed.
- The ledger engine was stopped after service testing. PostgreSQL and RabbitMQ remained healthy and loopback-only. The destructive recovery drill was not run.

## Full final response

Implemented the approved final-net validation policy on `vibe/atomic-journal-validation-3d6ba3`.

`src/db.rs` now distinguishes entry-status checks from final-balance checks. Regular single and batch posting aggregate repeated account deltas with checked arithmetic, preserve original entries and ordered snapshots, validate final funds constraints once per account per journal, and increment versions once per accepted journal. Batch final states and version values are computed before shared-state mutation, and snapshot overflow is isolated per command.

The new `atomic_journal_e2e_test` first failed against baseline `main` in both single and batch paths, confirming the issue. After the fix, it passes all final-net, invalid-balance, sequential, frozen-entry, version, and overflow-isolation checks. The existing balance, writer-fencing, reversal, idempotency, trial-balance, failsafe, FX, observability, and RabbitMQ benchmark tests also pass, along with compile, unit, Clippy, and whitespace checks.

Remaining prioritized work:

1. Reproduce and define the FX revaluation lifecycle and accounting policy.
2. Define legacy idempotency scope and safe handling of `NULL` payload hashes.
3. Continue global failsafe, outbox leasing, retry isolation, and database-invariant follow-ups.
4. Keep Phase 4 sharding design-only and the destructive recovery drill confirmation-gated.
