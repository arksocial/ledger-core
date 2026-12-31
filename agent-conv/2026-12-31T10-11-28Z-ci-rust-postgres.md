# Rust and PostgreSQL CI

- **Recorded at:** 2026-12-31T10:11:28Z (UTC).
- **User request:** “oke then if its possible” — approved adding the Rust and PostgreSQL GitHub Actions workflow if the hosted runner can provide disposable services.
- **Files changed:**
  - `.github/workflows/ci.yml` — adds pull-request and main-branch CI with Rust and PostgreSQL jobs.
  - This conversation record.

## Summary

The Rust job runs `cargo check --all-targets`, `cargo test --all-targets --quiet`, and `cargo clippy --all-targets -- -D warnings` on GitHub-hosted Ubuntu with Cargo caching. The PostgreSQL job starts a disposable PostgreSQL 16 service container with loopback-only test connectivity and trust authentication for the CI database, then runs the legacy FX provenance regression followed by the ten existing PostgreSQL e2e suites. The legacy regression runs first because it constructs a pre-0015 schema before applying migration 0015. Workflow concurrency cancels superseded runs, and both jobs have bounded timeouts. RabbitMQ and full-pipeline tests are intentionally not included in this first CI increment. A repository-wide formatting gate is not included because the existing tree has unrelated pre-existing `cargo fmt --all -- --check` differences.

## Local verification

- Parsed `.github/workflows/ci.yml` with PyYAML — **passed**; jobs `rust` and `postgres` were present.
- `cargo test --all-targets --quiet` — **27 passed; 0 failed** across the library and binary test harnesses.
- The exact credential-free PostgreSQL test sequence on fresh loopback cluster `127.0.0.1:55456/postgres` — **all passed**: `fx_revaluation_legacy_e2e_test`, `fx_revaluation_e2e_test`, `relay_guard_e2e_test`, `atomic_journal_e2e_test`, `consumer_batch_e2e_test`, `balance_e2e_test`, `reversal_e2e_test`, `idempotency_e2e_test`, `trial_balance_e2e_test`, `failsafe_e2e_test`, and `writer_fencing_e2e_test`.
- `git diff --check` — **passed** after the credential-free workflow edit.
- GitHub Actions run [52945912023](https://github.com/arksocial/ledger-core/actions/runs/52945912023) on PR #41 — **passed**: `Rust checks` completed in 2m0s and `PostgreSQL e2e` completed in 1m35s; both jobs succeeded.
- GitHub Actions run [52946312454](https://github.com/arksocial/ledger-core/actions/runs/52946312454) — **passed**: `Rust checks` completed in 40s and `PostgreSQL e2e` completed in 55s. Its only annotation was the non-blocking Node.js deprecation warning for `actions/checkout@v4`; the workflow now uses `actions/checkout@v7`.

## Full final response

Added a focused Rust and PostgreSQL CI workflow to [PR #41](https://github.com/arksocial/ledger-core/pull/41). It uses disposable GitHub-hosted service infrastructure, runs the Rust checks and the complete PostgreSQL e2e sequence, and leaves RabbitMQ/full-pipeline coverage for a separate increment. Local YAML, Rust, PostgreSQL, and diff validation passed. Two GitHub Actions runs passed both jobs; the final workflow uses `actions/checkout@v7` to avoid the earlier non-blocking Node.js deprecation annotation. PR #41 provides the final remote check status, and RabbitMQ/full-pipeline coverage remains the next CI increment.
