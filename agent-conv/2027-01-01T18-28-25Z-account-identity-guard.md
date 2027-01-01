# Account identity guard

- **Recorded at:** 2027-01-01T18:28:25Z (UTC).
- **Repository/branch:** `arksocial/ledger-core`, `vibe/account-identity-guard-6ba228`.
- **User request:** Prepare Phase 0 correctness changes, starting with unambiguous invariants while leaving reversal and FX policy decisions explicit.

## Changes

- `migrations/0018_account_identity_guard.sql` — adds a PostgreSQL trigger preventing account ID, code, or currency changes after entries exist for the account.
- `src/bin/atomic_journal_e2e_test.rs` — extends the existing journal end-to-end test to verify that a pre-posting account-code rename is allowed and that post-posting code and currency changes are rejected without changing the balance.
- `agent-conv/2027-01-01T18-28-25Z-account-identity-guard.md` — records this task.

## Scope

This is a focused database-integrity change. It does not change reversal behavior, FX conversion policy, clearing-account ownership, legacy idempotency compatibility, or the generalized asset/journal model. Those decisions remain separate.

## Verification

- `git diff --check` — passed.
- `cargo check --all-targets` — passed.
- `cargo test --all-targets --quiet` — passed, 28 tests passed and 0 failed.
- `cargo clippy --all-targets -- -D warnings` — passed after installing the missing Clippy component.
- `rustfmt --edition 2021 --check src/bin/atomic_journal_e2e_test.rs` — passed after installing the missing rustfmt component.
- PostgreSQL and RabbitMQ end-to-end tests were not run because local ports `5432` and `5672` were closed and no local PostgreSQL client tools were available. The new database regression assertion therefore remains unexecuted in this sandbox.

## Final response

Added a database-enforced account identity guard and regression coverage in the existing atomic journal end-to-end test. Rust compilation, unit tests, Clippy, formatting, and diff checks passed locally; the PostgreSQL end-to-end test still needs to run in the supported database environment. Delivery is through `vibe/account-identity-guard-6ba228` as a separate draft pull request; no merge is authorized by this record.
