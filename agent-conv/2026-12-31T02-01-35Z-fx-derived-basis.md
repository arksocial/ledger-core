# Derived FX valuation basis

- **Recorded at:** 2026-12-31T02:01:35Z (UTC)
- **User request:** "yes please" — approved completing the final merge/next-step record, derived FX valuation basis with safe correction reversal and replay behavior, and a separate command-status endpoint benchmark.
- **Files changed:**
  - `migrations/0015_fx_revaluation_corrections.sql` — adds the append-only correction registry, validated legacy backfill, and `i128`-safe rate bounds for backfilled rates.
  - `src/db.rs` — derives the FX basis from the correction registry and a recursive PostgreSQL reversal walk; supports correction reversal and reversal-of-reversal; repeats reversal replay checks after locking the original FX row; writes registry rows atomically with new revaluations; retains legacy replay behavior and leaves migration 0014 unused.
  - `src/domain.rs` — adds checked decimal transition summation and unit coverage for active, legacy, negative, and fractional-rate transitions.
  - `src/bin/fx_revaluation_e2e_test.rs` — covers correction reversal, replay, derived-basis revaluation, reversal-of-reversal, concurrent reversal replay, forged-metadata isolation, and regular reversal behavior.
  - `README.md`, `PROJECT_NOTES.md` — documents the derived-basis, registry, and reversal policy.
  - This conversation record.

## Summary

The mutable `fx_valuation_state` basis is no longer read or written. For each original FX transaction, the current basis is the original exchange rate plus the sum of `new_rate - old_rate` for registry corrections with an even reversal count. A recursive CTE follows each correction's reversal chain and detects cycles; checked `i128` decimal arithmetic preserves rate precision and rejects a non-positive derived basis. Reversing a correction removes its transition from the active set, and reversing that reversal restores it.

Migration 0015 creates an append-only `fx_revaluation_corrections` registry and backfills legacy rows only after validating their field types, rates, delta, original FX transaction, currencies, and three-entry correction shape. Backfilled rates must also remain parseable and rescalable within `i128` at up to 18 fractional digits; oversized rates are skipped rather than causing later FX operations to fail. New revaluations insert registry rows in the same transaction as their journal corrections. Basis derivation and reversal classification use the registry, not caller-controlled metadata, so forged `revaluation` metadata on an ordinary transaction cannot alter FX state.

Correction reversal is an explicit journal operation rather than a rejected operation. Replay checks are repeated after the original FX row `FOR UPDATE` lock, so concurrent reversals produce one posting and one replay instead of racing into a uniqueness error. Existing per-correction `fx_revaluation_delta` rounding is unchanged; the derived basis is rate-transition state, not a recalculation of account balances. Original FX transaction reversal behavior remains unchanged.

## Review follow-ups

- **2026-12-31T03:11:44Z:** User requested a fix for the confirmed forged-metadata issue. Resolution: added the registry, atomic writes, registry-based reversal classification, validated legacy backfill, and permanent forged-metadata regression coverage.
- **2026-12-31T09:32:06Z:** User approved fixing the remaining oversized-rate migration issue. Resolution: added scale-18 `i128` bounds to migration 0015 and verified that an oversized correction-shaped legacy row is excluded while valid legacy corrections still backfill and revalue.

## Final verification commands and results

Environment: userspace PostgreSQL 16.4 on loopback; fresh temporary clusters/databases were used for the final PostgreSQL suites. No service was exposed beyond loopback.

- `cargo test` — **27 passed; 0 failed**, including doc tests.
- `DATABASE_URL=postgresql://ledger@127.0.0.1:55439/postgres cargo run --quiet --bin fx_revaluation_e2e_test` — **passed** with the final migration, including `forged_metadata_ignored=ok` and concurrent reversal replay.
- Ten PostgreSQL e2e suites on fresh cluster `127.0.0.1:55442/postgres` with the final migration — **all passed**: `fx_revaluation_e2e_test`, `relay_guard_e2e_test`, `atomic_journal_e2e_test`, `consumer_batch_e2e_test`, `balance_e2e_test`, `reversal_e2e_test`, `idempotency_e2e_test`, `trial_balance_e2e_test`, `failsafe_e2e_test`, and `writer_fencing_e2e_test`.
- Oversized-rate compatibility driver on fresh pre-0015 cluster `127.0.0.1:55441/postgres` — **passed**: two valid legacy corrections were backfilled, the oversized row was not registered, and the subsequent revaluation used `old_rate=16300.00` and `delta=100000`. The final balance was `16400001`, including the deliberate `+1` entry from the forged oversized journal row.
- `cargo clippy --all-targets -- -D warnings` — **passed** after installing the missing clippy component in the restored toolchain.
- `cargo check --all-targets` — **passed**.
- `git diff --check` — **passed**.

## Earlier verification not rerun after the sandbox reset

Before the final oversized-rate bound was added, the registry implementation had passed `outbox_relay_e2e_test`, `observability_e2e_test`, and the full-pipeline `fx_e2e_test` (`to_balance=16100000`, `pnl_balance=100000`, `idempotent_replay=ok`) against RabbitMQ 4.1.3. RabbitMQ/Erlang binaries and running services were removed by the sandbox reset, so those broker and full-pipeline checks were **not rerun** after the final bound and are not claimed as fresh verification.

## Full final response recorded

Implemented derived FX valuation basis on `vibe/fx-derived-basis-6ba228` with an immutable correction registry and validated legacy backfill. Fixed both review findings: caller-controlled metadata can no longer create correction identity, and oversized legacy rates are rejected before they can break later `i128` parsing. Correction reversal, reversal-of-reversal, concurrent replay, forged-metadata isolation, legacy compatibility, documentation, and final unit/PostgreSQL/clippy/check/diff verification passed. RabbitMQ and full-pipeline checks were passed earlier but were not rerun after the sandbox reset and final bound; that limitation is explicit above. The separate status-endpoint benchmark remains recorded in `2026-12-31T02-01-35Z-command-status-benchmark.md`, and the final-merge/next-step record remains draft PR #40.
