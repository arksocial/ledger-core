# FX rate append-only observations

- **Recorded at:** 2027-01-01T21:38:16Z (UTC).
- **Repository/branch:** `arksocial/ledger-core`, `vibe/fx-rate-append-only-6ba228`.
- **User request:** Implement the Phase 0 correctness flow without further policy questions, starting with unambiguous fixes.

## Changes

- `src/db.rs` — changes `set_fx_rate_tx` from an upsert to insert-or-replay behavior. Identical observations return the existing rate ID; a conflicting rate or source at the same pair and effective timestamp is rejected.
- `migrations/0019_fx_rate_immutability.sql` — adds append-only triggers for `fx_rates` updates, deletes, and truncation.
- `src/bin/fx_e2e_test.rs` — adds coverage for identical replay, conflicting observation rejection, and direct-update rejection.
- `agent-conv/2027-01-01T21-38-16Z-fx-rate-append-only.md` — records this task.

## Scope

This change makes FX rate history append-only. It does not change FX conversion validation, clearing-account ownership, reversal policy, legacy idempotency compatibility, or the generalized asset/journal model.

## Verification

- `git diff --check` — passed.
- `cargo check --all-targets` — passed.
- `cargo test --all-targets --quiet` — passed, 28 tests passed and 0 failed.
- `cargo clippy --all-targets -- -D warnings` — passed.
- `rustfmt --edition 2021 --check src/bin/fx_e2e_test.rs` — reported a pre-existing formatting difference at line 60; unrelated formatting was left unchanged.
- PostgreSQL and RabbitMQ end-to-end tests were not run locally because ports `5432` and `5672` were closed. The new FX rate assertions remain to be executed in the supported environment.

## Final response

Made FX rate observations append-only with insert-or-replay behavior and database immutability triggers, plus regression coverage in the existing FX end-to-end test. Rust compilation, unit tests, Clippy, and diff checks passed locally; the file-level rustfmt check found unrelated pre-existing formatting, and the database end-to-end test still needs the supported environment. Delivery is through `vibe/fx-rate-append-only-6ba228` as a separate draft pull request; no merge is authorized by this record.
