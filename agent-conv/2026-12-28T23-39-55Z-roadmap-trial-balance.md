# Feature roadmap and trial-balance phase

## Request

Document all feature plans as steps and workflow managers first, then implement the next phase. Keep bank-specific loan functionality outside ledger-core.

## Files changed

- `docs/feature-roadmap.md` — phased roadmap, workflow managers, completion gates, and non-goals
- `src/reports.rs` — read-only trial-balance and reconciliation model
- `src/api.rs` — authenticated trial-balance endpoint and currency validation
- `src/main.rs` — report module wiring
- `src/bin/trial_balance_e2e_test.rs` — PostgreSQL integration coverage
- `README.md` — endpoint and verification documentation
- `PROJECT_NOTES.md` — report architecture and project structure
- `agent-conv/2026-12-28T23-39-55Z-roadmap-trial-balance.md` — this record

## Summary

- Documented delivered foundations, phase 1 trial balance, phase 2 observability, and phase 3 scalability.
- Assigned responsibilities to command, queue, ledger, balance, FX, observability, report, and scaling workflow managers.
- Explicitly excluded loan origination, interest, repayment schedules, collateral, and complete banking workflows.
- Implemented read-only per-account and currency trial-balance reporting.
- Added entry-to-ledger reconciliation, debit/credit totals, held and available balances, currency mismatch detection, and drift detection.
- Added `GET /reports/trial-balance?currency=USD` with validation and authentication.

## Verification

- `cargo check --all-targets` — passed.
- `cargo test --all-targets --quiet` — passed.
- `cargo clippy --all-targets` — passed with existing dead-code warnings.
- `cargo run --bin balance_e2e_test` — passed.
- `cargo run --bin reversal_e2e_test` — passed.
- `cargo run --bin fx_e2e_test` — passed.
- `cargo run --bin observability_e2e_test` — passed.
- `cargo run --bin trial_balance_e2e_test` — passed repeatedly against the shared database.
- Trial-balance API smoke test — valid currency returned HTTP 200; invalid and missing currencies returned HTTP 400.
- `git diff --check` — passed.

## Final response summary

The roadmap and phase 1 trial-balance implementation are complete and verified. Committed as `b6da4cd`, pushed on `vibe/trial-balance-3d6ba3`, and opened as draft PR #7 at https://github.com/arksocial/ledger-core/pull/7. CI monitoring was offered and is pending user approval.
