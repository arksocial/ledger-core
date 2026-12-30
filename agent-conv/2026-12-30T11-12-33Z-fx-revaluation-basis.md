# Fix FX revaluation to apply incremental deltas from the last committed valuation rate

- **Recorded at:** 2026-12-30T11:12:33Z (UTC)
- **User request:** "oke please" — approved starting with the FX revaluation fix and its reproduction test, after a review found that repeated revaluation computed every delta from the original transaction rate instead of the last committed valuation rate.
- **Files changed:**
  - `src/db.rs` — `revalue_fx_transaction_tx`: lock the original transaction row (`FOR UPDATE`); look up the committed valuation basis in `fx_valuation_state` (falling back to the original rate on first revaluation); compute each correction delta incrementally from that basis; record the revalue command hash in the correction metadata; upsert the new basis in the same database transaction; add an early replay check that returns the existing correction for same-payload replays and rejects changed-payload key reuse; legacy corrections without a command hash retain the previous original-rate replay behavior without touching the basis.
  - `src/domain.rs` — reworded the same-rate rejection to "new rate must differ from the current valuation rate".
  - `migrations/0014_fx_valuation_state.sql` — new `fx_valuation_state` table (transaction_id PK, basis_rate, updated_at).
  - `src/bin/fx_revaluation_e2e_test.rs` — new integration test covering repeated revaluation, round-trip back to the original rate, and idempotent replay.
  - `README.md`, `PROJECT_NOTES.md` — documented incremental revaluation semantics.
  - This conversation record.

## Summary of changes

Repeated `revalue_fx_transaction` commands previously computed every correction delta from the **original** FX rate, so a second revaluation double-counted earlier adjustments (e.g. 16000→16100 posts +100,000, then 16100→16200 incorrectly posted +200,000 instead of +100,000), and revaluing back to the original rate was rejected outright. The fix tracks the last committed valuation rate in `fx_valuation_state` and applies only the incremental change, atomically with each correction. Replay safety is preserved by recording the revalue command hash in the correction metadata and checking it before delta computation.

## Verification commands and results

Environment: userspace PostgreSQL 16 (zonky embedded binaries) on localhost:5432, database `ledger`; no RabbitMQ available.

- **Reproduction before fix:** `cargo run --bin fx_revaluation_e2e_test` — **failed** with "after revalue to 16200 expected incremental delta +100000, fx_to=16200000" (confirmed the bug: cumulative +200,000 was posted).
- **After fix:** `cargo run --bin fx_revaluation_e2e_test` — passed: `incremental_revaluation=ok`, `revaluation_round_trip=ok`, `idempotent_replay=ok`.
- `cargo run --bin idempotency_e2e_test` — passed (including `revaluation_payload_binding=ok`: changed-payload key reuse still rejected).
- `cargo run --bin reversal_e2e_test` — passed.
- `cargo run --bin balance_e2e_test`, `atomic_journal_e2e_test`, `consumer_batch_e2e_test`, `trial_balance_e2e_test`, `failsafe_e2e_test`, `writer_fencing_e2e_test` — all passed.
- `cargo test --lib` — 23 passed; 0 failed.
- `cargo clippy --all-targets -- -D warnings` — passed.
- **Not run:** RabbitMQ-backed tests (`fx_e2e_test`, `outbox_relay_e2e_test`, `observability_e2e_test`) — no broker available in the sandbox.

## Known limitation / follow-up

Reversing a revaluation **correction** transaction negates its entries but does not roll back `fx_valuation_state`, so the basis can diverge from posted history if a correction is reversed. Reversal-of-revaluation policy (reject, or recompute basis) is a separate lifecycle decision and was intentionally left out of this focused fix.

## Full final response recorded

Implemented the FX revaluation basis fix on branch `vibe/fx-revaluation-basis-6ba228`:

1. **Reproduced the bug** with a new e2e test (`fx_revaluation_e2e_test`): before the fix, revaluing 16000→16100→16200 posted +100,000 then +200,000 (cumulative) instead of +100,000 incremental; the test failed as expected.
2. **Fix**: new `fx_valuation_state` table (migration 0014) tracks the last committed valuation rate per FX transaction. `revalue_fx_transaction_tx` now locks the original transaction row, reads the committed basis (falling back to the original rate on first revaluation), posts only the incremental delta, and upserts the new basis in the same transaction.
3. **Replay safety preserved**: the revalue command hash is stored in the correction metadata; an early check returns the existing correction for same-payload replays (any position) and rejects changed-payload key reuse. Legacy corrections without a command hash keep the previous replay behavior and do not mutate the basis.
4. **Verified**: reproduction test now passes (incremental revaluation, round-trip to original rate, idempotent replay); idempotency, reversal, balance, atomic-journal, consumer-batch, trial-balance, failsafe, and writer-fencing e2e tests all pass against real PostgreSQL 16; `cargo test --lib` 23 passed; clippy `-D warnings` clean. RabbitMQ-backed tests were not run (no broker in sandbox).
5. **Follow-up noted**: reversing a revaluation correction does not roll back the valuation basis; reversal-of-revaluation policy is a separate decision.
