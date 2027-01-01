# Hold reconciliation guard

- **Recorded at:** 2027-01-01T21:41:25Z (UTC).
- **Repository/branch:** `arksocial/ledger-core`, `vibe/hold-reconciliation-6ba228`.
- **User request:** Continue the Phase 0 implementation, review, fix, and merge flow without further policy questions.

## Changes

- `src/reports.rs` — adds `hold_mismatches` to trial-balance totals and includes it in the reconciliation result by comparing each account's `held_balance` with the sum of its active holds in the same repeatable-read snapshot.
- `src/bin/trial_balance_e2e_test.rs` — adds coverage showing that active-hold drift is detected, fails reconciliation without changing journal balancing, and is cleaned up successfully.
- `agent-conv/2027-01-01T21-41-25Z-hold-reconciliation.md` — records this task.

## Scope

This adds reconciliation detection for hold drift. It does not change normal hold creation or release behavior, reverse account-status restrictions, alter FX policy, or implement the generalized asset/journal model.

## Verification

- `git diff --check` — passed.
- `cargo check --all-targets` — passed.
- `cargo test --all-targets --quiet` — passed, 28 tests passed and 0 failed.
- `cargo clippy --all-targets -- -D warnings` — passed.
- File-level rustfmt reported pre-existing formatting differences in `src/bin/trial_balance_e2e_test.rs` at the import block and existing query formatting; unrelated formatting was left unchanged.
- PostgreSQL and RabbitMQ end-to-end tests were not run locally because ports `5432` and `5672` were closed. The new hold-drift assertion remains to be executed in the supported environment.

## Final response

Added hold-drift detection to trial-balance reconciliation with regression coverage in the existing trial-balance end-to-end test. Rust compilation, unit tests, Clippy, and diff checks passed locally; unrelated pre-existing formatting was preserved, and the database end-to-end test still needs the supported environment. Delivery is through `vibe/hold-reconciliation-6ba228` as a separate draft pull request; no merge is authorized by this record.
