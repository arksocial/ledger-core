# Read-only accounting views

- **Recorded at:** 2027-01-02T18:46:04Z (UTC).
- **Repository/branch:** `arksocial/ledger-core`, `vibe/read-reporting-6ba228`.
- **User request:** Break the approved roadmap into small subtasks and, for each subtask, review the code, perform focused verification rather than full local e2e, re-review, and deliver the change.

## Files changed

- `src/reports.rs` — adds account balance and statement read models, checked entry aggregation, keyset pagination, and shared repeatable-read report transactions.
- `src/api.rs` — adds `GET /accounts/{code}/balance` and `GET /accounts/{code}/statement`, RFC3339 `as_of` parsing, shared pagination validation, and snapshot-backed account-entry reads.
- `src/bin/account_reports_e2e_test.rs` — adds PostgreSQL integration coverage for current/historical balances, statements, cursors, drift detection, and validation.
- `scripts/rest_api_e2e.py` — adds REST assertions for balance, statement, historical cutoff, pagination, and invalid input behavior.
- `.github/workflows/ci.yml` — runs the new PostgreSQL integration binary in the existing e2e job.
- `README.md` — documents the endpoints, cutoff semantics, currency handling, and pagination.
- `agent-conv/2027-01-02T18-46-04Z-read-reporting.md` — records this task.

## Summary

- `GET /accounts/{code}/balance` derives the selected balance from immutable entries in the account currency and exposes current stored/entry balances and reconciliation state.
- `GET /accounts/{code}/statement` returns that read model with descending-entry-ID, keyset-paginated statement entries.
- Optional `as_of` is an inclusive RFC3339 filter on `entries.created_at` recording time; it is not an economic effective-date, value-date, accounting-period, or commit-time visibility implementation.
- Balance, statement, and account-entry reads use one repeatable-read, read-only PostgreSQL transaction with statement and API timeouts.
- The existing `/accounts/{code}/entries` response shape is preserved while its multi-query read now uses the same snapshot boundary.
- Aggregation uses PostgreSQL numeric sums and checked conversion to `i64`; mismatched-currency entries are excluded from the account-currency balance and counted rather than silently mixed.

## Verification

- `cargo check --all-targets` — passed.
- `cargo test --all-targets --quiet` — passed; library result `30 passed; 0 failed`; binary suites compiled and reported zero unit tests.
- `cargo clippy --all-targets -- -D warnings` — passed.
- `rustfmt --edition 2021 --check src/reports.rs src/bin/account_reports_e2e_test.rs` — passed.
- Python AST parsing of `scripts/rest_api_e2e.py` — passed (`rest_api_e2e_syntax=ok`).
- `git diff --check` — passed.
- File-level rustfmt on `src/api.rs` still reports pre-existing formatting differences; newly added lines were aligned without changing unrelated formatting.
- PostgreSQL, RabbitMQ, and REST e2e tests were **not run locally** because those services are unavailable. The new integration binary and REST assertions are included for hosted CI and have not been claimed as passed locally.

## Final response

Implemented the focused read-only accounting-view subtask: account balance and statement endpoints, optional recording-time cutoffs, consistent repeatable-read snapshots, checked currency-aware aggregation, and keyset pagination while preserving the existing account-entry response shape. Added PostgreSQL and REST integration coverage, CI wiring, documentation, and this task record. Local compile, unit tests, Clippy, targeted formatting, Python syntax, and diff checks passed. PostgreSQL/RabbitMQ/REST e2e execution remains dependent on hosted CI. The change is on `vibe/read-reporting-6ba228`; no direct `main` push or merge has been performed.

## Post-delivery update

- [PR #58](https://github.com/arksocial/ledger-core/pull/58) was reviewed and merged at `2027-01-02T18:55:07Z` as merge commit `327c34bd5912ef13237ff5441da4a5d2ecba3bb6`.
- Hosted CI run `53341832686` passed both Rust checks and the full PostgreSQL/RabbitMQ e2e job. Logs confirmed `account_reports_e2e_test=ok`, `rest_api_account_balance_statements=ok`, `rest_api_entry_pagination=ok`, and `rest_api_holds=ok`.
- Final delivered result: the read-only accounting-view change is merged into `main`; no direct push to `main` was performed.
