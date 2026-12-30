# FX revaluation correction reversal policy

- **Recorded at:** 2026-12-30T22:18:41Z (UTC)
- **User request:** "oke please" — approved starting with the FX reversal-of-revaluation policy fix, chosen as the only confirmed correctness gap within the ledger engine's scope.
- **Files changed:**
  - `src/db.rs` — `reverse_transaction_tx`: after the existing idempotent replay checks (so legacy reversal replays remain idempotent) and before creating a new reversal, load the original transaction's metadata and reject the reversal when the original is a revaluation correction (`metadata.revaluation.original_transaction_id` present) or a reversal of one (its `metadata.reversal.original_transaction_id` resolves to a correction). Rejection is a permanent validation error: "revaluation corrections cannot be reversed; revalue to the desired rate instead".
  - `src/bin/fx_revaluation_e2e_test.rs` — new cases: reversing a correction is rejected with a validation error; the valuation basis is unchanged afterwards (next revaluation posts the correct incremental delta); regular transaction reversal still succeeds.
  - `README.md`, `PROJECT_NOTES.md` — documented the policy.
  - This conversation record.

## Summary of changes

Reversing a revaluation correction previously negated its entries without rolling back `fx_valuation_state`, so the committed valuation basis could diverge from posted history and later revaluations would compute wrong deltas. Policy: valuation corrections are undone by **revaluing to the desired rate**, not by journal reversal. `reverse_transaction_tx` now rejects new reversals of revaluation corrections (and of reversals of corrections), while idempotent replays of previously posted reversals remain allowed. Reversing regular transactions, FX transactions, and reversals of regular transactions is unchanged.

## Verification commands and results

Environment: userspace PostgreSQL 16 (zonky embedded binaries) on localhost:5432, fresh database `ledger_fx`; no RabbitMQ in this sandbox session.

- `cargo run --bin fx_revaluation_e2e_test` — passed, including new cases: `correction_reversal_rejected=ok`, `basis_stable_after_rejected_reversal=ok`, `regular_reversal_still_works=ok` (plus existing `incremental_revaluation=ok`, `revaluation_round_trip=ok`, `idempotent_replay=ok`).
- Full PostgreSQL e2e suite — all passed: `atomic_journal_e2e_test`, `consumer_batch_e2e_test`, `balance_e2e_test`, `reversal_e2e_test`, `idempotency_e2e_test`, `trial_balance_e2e_test`, `failsafe_e2e_test`, `writer_fencing_e2e_test`.
- `cargo test --lib` — 24 passed; `cargo clippy --all-targets -- -D warnings` — clean; `cargo check --all-targets` — clean.
- **Not run:** RabbitMQ-backed tests (no broker in this sandbox session); the changed path is database-level and is covered by the PostgreSQL suites.

## Policy notes / follow-ups

- Reversing the **original** FX transaction after revaluations remains allowed: corrections stay posted and the basis still matches them, so no basis divergence occurs; the business meaning of that sequence is a separate policy question.
- Reversing a reversal of a correction (R2: R2→R→C) is allowed: the check loads R and finds `reversal` (not `revaluation`) metadata. This is reachable only with legacy data (new reversals of corrections are rejected) and does not create a new divergence mechanism. Follow-up: derive the valuation basis on read from the active correction chain instead of storing it in `fx_valuation_state`; that would eliminate this bug class entirely and would allow correction reversals safely.

## Full final response recorded

Implemented the FX reversal policy on branch `vibe/fx-reversal-policy-6ba228`: `reverse_transaction_tx` now rejects new reversals of revaluation corrections (and reversals of corrections) with a permanent validation error, while legacy idempotent replays remain allowed. This keeps `fx_valuation_state` consistent with posted history — a revaluation is undone by revaluing to the desired rate. Extended `fx_revaluation_e2e_test` with rejection, basis-stability, and regular-reversal cases; all pass, along with the full PostgreSQL e2e suite, 24 unit tests, and clean clippy. Docs updated; broker-backed tests not run (no broker this session).
