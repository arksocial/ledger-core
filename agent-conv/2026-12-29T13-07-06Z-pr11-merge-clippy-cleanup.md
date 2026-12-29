# PR #11 merge and Clippy cleanup

## Request

Review and merge PR #11 after explicit approval, then fix all Clippy warnings in a separate follow-up change rather than reopening or replacing PR #11.

## Files changed

- `src/lib.rs` — new library target exporting the shared modules.
- `src/main.rs` — imports the library modules and constructs the shared API context.
- `src/api.rs` — groups API state in `AdminContext` and reduces `run`/`route` argument counts.
- `src/queue.rs` — makes `setup_topology` visible across the library/binary boundary.
- `src/bin/balance_e2e_test.rs`
- `src/bin/bench_20k_mix.rs`
- `src/bin/bench_e2e_rmq.rs`
- `src/bin/bench_loans.rs`
- `src/bin/bench_trial_balance.rs`
- `src/bin/failsafe_e2e_test.rs`
- `src/bin/fx_e2e_test.rs`
- `src/bin/idempotency_e2e_test.rs`
- `src/bin/observability_e2e_test.rs`
- `src/bin/reversal_e2e_test.rs`
- `src/bin/trial_balance_e2e_test.rs`
- `agent-conv/2026-12-29T13-07-06Z-pr11-merge-clippy-cleanup.md` — this record.

The binary changes replace duplicated `#[path = "../..."] mod ...` declarations with imports from `ledger_core`; the idempotency test also uses `std::slice::from_ref` instead of cloning a batch into a slice.

## Summary of changes

- PR #11 was reviewed, marked ready, and merged into `main` as merge commit `4428816b2ffaf91bd4e32ba793386f6664dc08d5` after explicit user approval.
- Added a library target so shared code is compiled once instead of once per benchmark/test binary.
- Removed all duplicated `#[path]` module declarations from `src/bin` targets.
- Grouped API connection, metrics, breaker, writer, broker, exchange, queue, and DLQ state in `api::AdminContext`; this removes the two `too_many_arguments` lints without changing route behavior.
- Replaced the unnecessary batch clone in `src/bin/idempotency_e2e_test.rs` with `std::slice::from_ref`.
- No warnings were suppressed globally.

## Verification commands and results

- `cargo check --all-targets` — passed.
- `cargo clippy --all-targets --message-format=short` — passed with exit `0` and no warnings.
- `make clippy` — passed with `-D warnings` and exit `0`.
- `cargo test --all-targets --quiet` — passed.
- `cargo run --quiet --bin balance_e2e_test` — passed.
- `cargo run --quiet --bin reversal_e2e_test` — passed.
- `cargo run --quiet --bin fx_e2e_test` — passed.
- `cargo run --quiet --bin observability_e2e_test` — passed.
- `cargo run --quiet --bin trial_balance_e2e_test` — passed.
- `cargo run --quiet --bin failsafe_e2e_test` — passed.
- `cargo run --quiet --bin idempotency_e2e_test` — passed all account, transaction, batch, hold, FX, revaluation, and reversal checks.
- `cargo build --bin ledger-core` and `bash /tmp/ledger-hardening-smoke.sh` — passed deterministic API retry, nil identity rejection, paused backpressure, fresh reconciliation resume, durable intake during outage, broker-health-gated resume, outbox recovery, healthy resume, and the complete API/outbox smoke test.
- `git diff --check` — passed.
- The destructive recovery drill was not executed; it remains confirmation-gated and requires the unavailable PostgreSQL client tools.

## Full final response

PR #11 is merged. The separate Clippy cleanup is implemented on `vibe/clippy-warning-cleanup-3d6ba3`. The previous 108 warnings are now zero: most were duplicate dead-code diagnostics caused by compiling shared modules independently into every binary, and the remaining three lints were fixed directly. The library/binary refactor preserves the existing APIs and behavior, and all unit tests, seven integration binaries, strict Clippy, and the loopback API/outage smoke test pass.

Remaining non-Clippy follow-ups are unchanged: FX revaluation accounting still needs a finance-approved policy, legacy NULL payload hashes retain compatibility behavior, and the previously documented reconciliation, HA, database-invariant, benchmark, security, backup, and Phase 4 sharding items remain separate design or implementation tasks.
