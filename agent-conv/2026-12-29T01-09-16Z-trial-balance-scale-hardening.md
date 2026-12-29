# Trial-balance scale hardening

## Request

Harden draft PR #7 using consistent queries and report indexes for large datasets, with consistency checks and a bounded scale benchmark.

## Files changed

- `src/reports.rs` — repeatable-read, read-only report transaction and statement timeout
- `src/api.rs` — outer trial-balance request timeout
- `migrations/0007_report_indexes.sql` through `migrations/0010_report_transactions_created_index.sql` — concurrent report indexes
- `src/bin/trial_balance_e2e_test.rs` — index and snapshot-isolation checks
- `src/bin/bench_trial_balance.rs` — bounded scale benchmark
- `README.md`, `PROJECT_NOTES.md`, and `docs/feature-roadmap.md` — updated operational documentation
- `agent-conv/2026-12-29T01-09-16Z-trial-balance-scale-hardening.md` — this record

## Summary

- All trial-balance queries now share one repeatable-read, read-only snapshot.
- Added a five-second database statement timeout and a ten-second API timeout.
- Added concurrent indexes for currency/account lookups and report date ranges.
- Split concurrent index migrations into separate files so SQLx does not wrap multiple statements in an implicit transaction.
- Added index existence and snapshot-isolation checks.
- Added a scale benchmark capped at 100,000 transactions for automatic local runs.

## Verification

- `cargo check --all-targets` — passed.
- `cargo test --all-targets --quiet` — passed.
- `cargo clippy --all-targets` — passed with existing dead-code warnings.
- Balance, reversal, FX, observability, and trial-balance integration tests — passed.
- Repeatable-read snapshot-isolation check — passed.
- `cargo run --bin bench_trial_balance` — passed with 1,000 transactions.
- Trial-balance API smoke test — valid currency returned HTTP 200 and invalid currency returned HTTP 400.
- `git diff --check` — passed.

## Final response summary

PR #7 now includes consistent report snapshots, report indexes, timeouts, consistency checks, and a bounded scale benchmark. Hardening commit `674e118` was pushed to the existing draft PR at https://github.com/arksocial/ledger-core/pull/7.
