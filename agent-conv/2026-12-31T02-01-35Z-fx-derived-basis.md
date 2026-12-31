# Derived FX valuation basis

- **Recorded at:** 2026-12-31T02:01:35Z (UTC)
- **User request:** "yes please" — approved completing all three items: the final merge/next-step record, derived FX valuation basis with safe correction reversal and replay behavior, and a separate command-status endpoint benchmark.
- **Files changed:**
  - `src/db.rs` — derives the FX basis from correction metadata and a recursive PostgreSQL reversal walk; supports correction reversal and reversal-of-reversal; repeats reversal replay checks after locking the original FX row; retains legacy replay behavior and leaves migration 0014 unused.
  - `src/domain.rs` — adds checked decimal transition summation and unit coverage for active, legacy, negative, and fractional-rate transitions.
  - `src/bin/fx_revaluation_e2e_test.rs` — covers correction reversal, replay, derived-basis revaluation, reversal-of-reversal, concurrent reversal replay, and regular reversal behavior.
  - `README.md`, `PROJECT_NOTES.md` — documents the derived-basis and reversal policy.
  - This conversation record.

## Summary

The mutable `fx_valuation_state` basis is no longer read or written. For each original FX transaction, the current basis is the original exchange rate plus the sum of `new_rate - old_rate` for corrections with an even reversal count. A recursive CTE follows each correction's reversal chain and detects cycles; checked `i128` decimal arithmetic preserves rate precision and rejects a non-positive derived basis. Reversing a correction removes its transition from the active set, and reversing that reversal restores it.

Correction reversal is now an explicit journal operation rather than a rejected operation. Replay checks are repeated after the original FX row `FOR UPDATE` lock, so concurrent reversals produce one posting and one replay instead of racing into a uniqueness error. Existing per-correction `fx_revaluation_delta` rounding is unchanged; the derived basis is rate-transition state, not a recalculation of account balances. Original FX transaction reversal behavior remains unchanged.

## Verification commands and results

Environment: userspace PostgreSQL 16 and RabbitMQ 4.1.3 on loopback; fresh temporary clusters/databases were used for the full suites. No service was exposed beyond loopback.

- `cargo test --lib` — **27 passed; 0 failed**.
- `DATABASE_URL=postgresql://ledger@127.0.0.1:5432/ledger_fx_derived cargo run --bin fx_revaluation_e2e_test` — **passed**: incremental revaluation, round trip, idempotent replay, correction reversal and replay, derived basis after reversal, reversal-of-reversal, concurrent reversal replay, and regular reversal.
- Ten PostgreSQL e2e suites on a fresh cluster at `127.0.0.1:55432/postgres` — **all passed**: `fx_revaluation_e2e_test`, `relay_guard_e2e_test`, `atomic_journal_e2e_test`, `consumer_batch_e2e_test`, `balance_e2e_test`, `reversal_e2e_test`, `idempotency_e2e_test`, `trial_balance_e2e_test`, `failsafe_e2e_test`, and `writer_fencing_e2e_test`.
- `cargo run --bin outbox_relay_e2e_test` and `cargo run --bin observability_e2e_test` against RabbitMQ — **both passed**.
- Full pipeline `cargo run --bin fx_e2e_test` with the release engine, API/outbox/RabbitMQ path — **passed** (`to_balance=16100000`, `pnl_balance=100000`, `idempotent_replay=ok`).
- `cargo clippy --all-targets -- -D warnings` — **passed**.
- `cargo check --all-targets` — **passed**.
- `git diff --check` — **passed**.

## Full final response recorded

Implemented derived FX valuation basis on `vibe/fx-derived-basis-6ba228`. The basis now comes from active correction rate transitions and reversal parity instead of `fx_valuation_state`; correction reversal and reversal-of-reversal are supported with idempotent replay and a concurrent-reversal regression test. Documentation and unit/e2e coverage were added. All 27 unit tests, ten PostgreSQL e2e suites, both broker-backed suites, the full-pipeline FX test, clippy, check, and diff checks passed. The separate status-endpoint benchmark is recorded in `2026-12-31T02-01-35Z-command-status-benchmark.md`; the earlier final-merge/next-step record remains draft PR #40.
