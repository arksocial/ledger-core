# Derived FX valuation basis

- **Recorded at:** 2026-12-31T02:01:35Z (UTC); provenance follow-up recorded at 2026-12-31T10:03:05Z (UTC).
- **User request:** Complete the derived FX valuation basis with safe correction reversal and replay behavior, then repair the remaining legacy-backfill vulnerability without merging PR #41 prematurely.
- **Files changed:**
  - `migrations/0015_fx_revaluation_corrections.sql` — adds the append-only correction registry, provenance-based legacy backfill, manual-review records, and `i128`-safe rate bounds.
  - `src/db.rs` — derives the FX basis from the correction registry and a recursive PostgreSQL reversal walk; supports correction reversal and reversal-of-reversal; repeats reversal replay checks after locking the original FX row; writes registry rows atomically with new revaluations; retains legacy replay behavior and leaves migration 0014 unused.
  - `src/domain.rs` — adds checked decimal transition summation and unit coverage for active, legacy, negative, and fractional-rate transitions.
  - `src/bin/fx_revaluation_e2e_test.rs` — covers correction reversal, replay, derived-basis revaluation, reversal-of-reversal, concurrent reversal replay, forged-metadata isolation, and regular reversal behavior.
  - `src/bin/fx_revaluation_legacy_e2e_test.rs` — adds pre-0015 provenance backfill coverage for valid, exact-shaped forged, replayed, and oversized rows, including review records and post-backfill basis derivation.
  - `README.md`, `PROJECT_NOTES.md` — documents the derived-basis, registry, provenance, review, and reversal policy.
  - This conversation record.

## Summary

The mutable `fx_valuation_state` basis is no longer read or written. For each original FX transaction, the current basis is the original exchange rate plus the sum of `new_rate - old_rate` for registry corrections with an even reversal count. A recursive CTE follows each correction's reversal chain and detects cycles; checked `i128` decimal arithmetic preserves rate precision and rejects a non-positive derived basis. Reversing a correction removes its transition from the active set, and reversing that reversal restores it.

Migration 0015 creates an append-only `fx_revaluation_corrections` registry. New revaluations insert registry rows in the same transaction as their journal corrections. Legacy rows are backfilled only after validating their field types, rates, delta, original FX transaction, currencies, three-entry shape, and durable command provenance. Provenance requires a successful `revalue_fx_transaction` receipt whose `posted.transaction_id` and `posted.idempotency_key` match the correction and whose `posted.replayed` is boolean `false`. This matches the actual serialized `CommandOutcome::Posted` receipt shape and excludes both unrelated command receipts and replays of pre-existing rows. An outbox row is not required, so legacy broker commands with receipts but no outbox record remain compatible.

Backfilled rates must remain parseable and rescalable within `i128` at up to 18 fractional digits; oversized rates are skipped rather than causing later FX operations to fail. Correction-shaped rows without trustworthy provenance are not imported. They are recorded in `fx_revaluation_correction_review` with reason `missing_non_replay_revaluation_receipt`, and the migration emits a warning so they require manual review rather than being silently trusted or silently lost.

Correction reversal is an explicit journal operation rather than a rejected operation. Replay checks are repeated after the original FX row `FOR UPDATE` lock, so concurrent reversals produce one posting and one replay instead of racing into a uniqueness error. Existing per-correction `fx_revaluation_delta` rounding is unchanged; the derived basis is rate-transition state, not a recalculation of account balances. Original FX transaction reversal behavior remains unchanged.

## Review follow-ups

- **2026-12-31T03:11:44Z:** Fixed the confirmed forged-metadata issue by adding the registry, atomic writes, registry-based reversal classification, and permanent forged-metadata regression coverage.
- **2026-12-31T09:32:06Z:** Fixed the oversized-rate migration issue by adding scale-18 `i128` bounds.
- **2026-12-31T10:03:05Z:** Reproduced a third blocking issue: an exact-shaped forged pre-0015 row was registered solely from metadata and journal shape (`forged_legacy_registered=true registered=3`). Replaced shape-only backfill with receipt provenance and non-replay validation, added persistent review records, and added a permanent pre-0015 regression. At that point, PR #41 remained open and unmerged pending review.
- **2026-12-31T10:57:06Z:** PR #41 merged into `main` as `dbb026c`. Fresh GitHub Actions full-e2e verification subsequently passed on the PR head and merge commit, including RabbitMQ relay/observability and the engine-backed FX pipeline.

## Final verification commands and results

Environment: userspace PostgreSQL 16.4 on loopback; fresh temporary clusters/databases were used. No service was exposed beyond loopback.

- A live durable-command probe on `127.0.0.1:55450/postgres` confirmed the receipt shape `{"posted":{"transaction_id":"...","idempotency_key":"...","entry_count":3,"replayed":false}}` and the corresponding outbox envelope.
- `DATABASE_URL=postgresql://ledger@127.0.0.1:55451/postgres cargo run --quiet --bin fx_revaluation_legacy_e2e_test` — **passed**: valid provenance backfilled; exact-shaped forged, replayed, and oversized rows were excluded; forged and replayed rows received review records; the next revaluation used `old_rate=16100.00` and `delta=100000`.
- The final formatted regression was rerun on fresh cluster `127.0.0.1:55454/postgres` with the same **passed** result.
- `DATABASE_URL=postgresql://ledger@127.0.0.1:55452/postgres cargo run --quiet --bin fx_revaluation_e2e_test` — **passed**, including forged-metadata isolation and concurrent reversal replay.
- Ten PostgreSQL e2e suites on fresh cluster `127.0.0.1:55453/postgres` — **all passed**: `fx_revaluation_e2e_test`, `relay_guard_e2e_test`, `atomic_journal_e2e_test`, `consumer_batch_e2e_test`, `balance_e2e_test`, `reversal_e2e_test`, `idempotency_e2e_test`, `trial_balance_e2e_test`, `failsafe_e2e_test`, and `writer_fencing_e2e_test`.
- `cargo test` — **27 passed; 0 failed**, including doc tests.
- `cargo clippy --all-targets -- -D warnings` — **passed**.
- `cargo check --all-targets` — **passed**.
- `rustfmt --edition 2021 --check src/bin/fx_revaluation_legacy_e2e_test.rs` — **passed**.
- `git diff --check` — **passed**.

## Broker verification history

Before the provenance follow-up, the registry implementation had passed `outbox_relay_e2e_test`, `observability_e2e_test`, and the full-pipeline `fx_e2e_test` (`to_balance=16100000`, `pnl_balance=100000`, `idempotent_replay=ok`) against RabbitMQ 4.1.3. RabbitMQ/Erlang binaries and running services were removed by the sandbox reset, so those local broker and full-pipeline checks were not rerun after the provenance fix. Fresh hosted GitHub Actions verification subsequently passed on PR #41 run `52951539795` and `main` merge run `52952067266`, including `outbox_relay_e2e_test`, `observability_e2e_test`, and `fx_e2e_test` with the expected balances and idempotent replay. The earlier local limitation is historical; the hosted runs provide the fresh broker and full-pipeline verification for the merged code.

## Full final response

Implemented provenance-based legacy FX correction backfill on `vibe/fx-derived-basis-6ba228`. Migration 0015 requires a successful, non-replay revaluation receipt bound to the correction id and idempotency key; exact-shaped forged rows and replay-only receipts are excluded and recorded in `fx_revaluation_correction_review` for manual review. The pre-0015 regression verifies valid backfill, forged/replayed/oversized exclusion, review records, and post-backfill basis derivation. Unit tests, ten PostgreSQL e2e suites, focused FX tests, clippy, all-target checks, formatting, and diff checks passed as detailed above. PR #41 was merged into `main` as `dbb026c` at `2026-12-31T10:57:06Z`. Fresh GitHub Actions CI passed on the PR head (`52951539795`) and the `main` merge commit (`52952067266`), including RabbitMQ relay/observability and the engine-backed FX pipeline. This documentation correction records the completed merge and the later hosted verification.
