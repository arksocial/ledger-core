# Derived FX valuation basis

- **Recorded at:** 2026-12-31T02:01:35Z (UTC)
- **User request:** "yes please" — approved completing all three items: the final merge/next-step record, derived FX valuation basis with safe correction reversal and replay behavior, and a separate command-status endpoint benchmark.
- **Files changed:**
  - `migrations/0015_fx_revaluation_corrections.sql` — adds the append-only correction registry and a guarded backfill for valid legacy correction journals.
  - `src/db.rs` — derives the FX basis from the correction registry and a recursive PostgreSQL reversal walk; supports correction reversal and reversal-of-reversal; repeats reversal replay checks after locking the original FX row; writes registry rows atomically with new revaluations; retains legacy replay behavior and leaves migration 0014 unused.
  - `src/domain.rs` — adds checked decimal transition summation and unit coverage for active, legacy, negative, and fractional-rate transitions.
  - `src/bin/fx_revaluation_e2e_test.rs` — covers correction reversal, replay, derived-basis revaluation, reversal-of-reversal, concurrent reversal replay, forged-metadata isolation, and regular reversal behavior.
  - `README.md`, `PROJECT_NOTES.md` — documents the derived-basis and reversal policy.
  - This conversation record.

## Summary

The mutable `fx_valuation_state` basis is no longer read or written. For each original FX transaction, the current basis is the original exchange rate plus the sum of `new_rate - old_rate` for registry corrections with an even reversal count. A recursive CTE follows each correction's reversal chain and detects cycles; checked `i128` decimal arithmetic preserves rate precision and rejects a non-positive derived basis. Reversing a correction removes its transition from the active set, and reversing that reversal restores it.

Migration 0015 creates an append-only `fx_revaluation_corrections` registry and backfills legacy rows only after validating their rates, delta, original FX transaction, currencies, and three-entry correction shape. New revaluations insert registry rows in the same transaction as their journal corrections. Basis derivation and reversal classification use the registry, not caller-controlled metadata, so forged `revaluation` metadata on an ordinary transaction cannot alter FX state.

Correction reversal is now an explicit journal operation rather than a rejected operation. Replay checks are repeated after the original FX row `FOR UPDATE` lock, so concurrent reversals produce one posting and one replay instead of racing into a uniqueness error. Existing per-correction `fx_revaluation_delta` rounding is unchanged; the derived basis is rate-transition state, not a recalculation of account balances. Original FX transaction reversal behavior remains unchanged.

## Review follow-up

- **Recorded at:** 2026-12-31T03:11:44Z (UTC)
- **User request:** "yes please" — fix the confirmed forged-metadata issue found during PR review and update PR #41.
- **Finding:** `fx_valuation_basis_tx` originally trusted arbitrary `metadata.revaluation` rows. A balanced ordinary transaction with forged metadata changed the next revaluation's basis and delta.
- **Resolution:** added the append-only correction registry, atomic revaluation writes, registry-based reversal classification, validated legacy backfill, and a permanent forged-metadata regression test.

## Verification commands and results

Environment: userspace PostgreSQL 16 and RabbitMQ 4.1.3 on loopback; fresh temporary clusters/databases were used for the final suites. No service was exposed beyond loopback.

- `cargo test` — **27 passed; 0 failed**, including doc tests.
- `DATABASE_URL=postgresql://ledger@127.0.0.1:55437/postgres cargo run --quiet --bin fx_revaluation_e2e_test` — **passed**: incremental revaluation, round trip, idempotent replay, correction reversal and replay, derived basis after reversal, reversal-of-reversal, concurrent reversal replay, forged-metadata isolation, and regular reversal.
- Ten PostgreSQL e2e suites on fresh cluster `127.0.0.1:55437/postgres` with final migration 0015 — **all passed**: `fx_revaluation_e2e_test`, `relay_guard_e2e_test`, `atomic_journal_e2e_test`, `consumer_batch_e2e_test`, `balance_e2e_test`, `reversal_e2e_test`, `idempotency_e2e_test`, `trial_balance_e2e_test`, `failsafe_e2e_test`, and `writer_fencing_e2e_test`.
- Legacy compatibility driver on fresh cluster `127.0.0.1:55438/postgres` — **passed**: two pre-registry corrections were backfilled, the derived basis was `16300.00`, the next delta was `100000`, and the destination balance was `16400000`.
- Original forged-metadata reproducer against final cluster `127.0.0.1:55437/postgres` — **passed**: no registry row was created for the forged transaction; the next correction used `old_rate=16000.0000` and `delta=2` instead of the forged transition.
- `cargo run --bin outbox_relay_e2e_test` and `cargo run --bin observability_e2e_test` against RabbitMQ — **both passed**.
- Full pipeline `cargo run --bin fx_e2e_test` with the release engine and final migration — **passed** (`to_balance=16100000`, `pnl_balance=100000`, `idempotent_replay=ok`).
- `cargo clippy --all-targets -- -D warnings` — **passed**.
- `cargo check --all-targets` — **passed**.
- `git diff --check` — **passed**.

## Full final response recorded

Implemented derived FX valuation basis on `vibe/fx-derived-basis-6ba228` and fixed the review finding by adding migration 0015's immutable correction registry and validated legacy backfill. Basis derivation and reversal classification no longer trust caller-controlled metadata; new revaluations write registry rows atomically, and forged metadata has a passing regression test. Correction reversal, reversal-of-reversal, concurrent replay, legacy compatibility, documentation, and all final unit/PostgreSQL/broker/full-pipeline/clippy/check/diff verification passed. The separate status-endpoint benchmark is recorded in `2026-12-31T02-01-35Z-command-status-benchmark.md`; the earlier final-merge/next-step record remains draft PR #40.
