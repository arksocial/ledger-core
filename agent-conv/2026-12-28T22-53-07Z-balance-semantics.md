# Balance semantics implementation

## Request

Continue the approved ledger-core balance semantics work: holds/reservations, available balance versus ledger balance, and active/frozen/closed account states. Preserve the existing branch and deliver the feature through a pull request.

## Files changed

- `migrations/0006_balance_semantics.sql`
- `src/domain.rs`
- `src/error.rs`
- `src/db.rs`
- `src/queue.rs`
- `src/api.rs`
- `src/bin/balance_e2e_test.rs`
- `README.md`
- `agent-conv/2026-12-28T22-53-07Z-balance-semantics.md`

## Summary

- Added `held_balance`, `status`, and `fund_holds` persistence.
- Added `hold_funds`, `release_hold`, and `set_account_status` commands and repository methods.
- Centralized posting rules across regular, FX, reversal, and batch paths.
- Enforced held-balance floors, frozen debit rejection, closed-account rejection, and guarded status transitions.
- Added `held_balance`, `available_balance`, and `status` to the account API response.
- Added queue handling, documentation, and a permanent PostgreSQL integration test.

## Verification

- `cargo check --all-targets` — passed.
- `cargo test --all-targets --quiet` — passed; 10 tests per target.
- `cargo clippy --all-targets` — passed with existing dead-code warnings.
- `cargo run --bin balance_e2e_test` — passed; hold/release idempotency, held-funds enforcement, batch enforcement, and frozen/closed states verified.
- `cargo run --bin reversal_e2e_test` — passed; regular/FX reversals and balance restoration verified.
- `cargo run --bin fx_e2e_test` — passed; FX revaluation and idempotent replay verified.
- `git diff --check` — passed.

## Final response summary

Balance semantics are implemented, verified, committed as `640df3d`, and pushed on `vibe/balances-3d6ba3`. Draft PR #4 is open at https://github.com/arksocial/ledger-core/pull/4. CI monitoring was offered and is pending user approval.
