# Improvement loop: provenance, failsafe, concurrency, and database guards

- **Recorded at:** 2026-12-31T12:46:20Z (UTC).
- **Repository/branch:** `arksocial/ledger-core`, `vibe/improvement-loop-6ba228`.
- **User request:** Review the repository and perform the authorized improvement loop across correctness, provenance, concurrency, failsafe, API, benchmark, CI, and database-guard issues; add regressions and run all available verification. Frontend work remains deferred.

## Request and scope

The loop preserves the previously merged PR #41/#42/#43 work and does not redo the earlier benchmark or documentation PRs. It addresses confirmed legacy provenance weaknesses, process-local failsafe state, idempotency races, batch held-funds validation, benchmark false positives, malformed API input handling, reconciliation coverage, and database integrity guards. Legacy rows without durable provenance fail closed and require manual review.

## Files changed

- `migrations/0016_provenance_and_failsafe.sql` — adds server-controlled FX provenance, correction/reversal verification flags, review tables, and shared `writer_failsafe` state.
- `migrations/0017_entry_currency_guard.sql` — adds entry/account currency enforcement and immutable-table truncate guards.
- `src/db.rs` — implements provenance checks and durable review recording, transaction-scoped advisory locks, shared failsafe checks, and the server-controlled FX provenance write.
- `src/domain.rs`, `src/error.rs` — rejects reserved metadata across command variants and adds typed permanent provenance errors.
- `src/api.rs`, `src/main.rs`, `src/outbox.rs`, `src/queue.rs`, `src/reconciliation.rs` — uses shared database failsafe state and returns `400` for malformed transaction IDs and FX-rate query parameters.
- `src/bin/fx_revaluation_e2e_test.rs`, `src/bin/fx_revaluation_legacy_e2e_test.rs`, `src/bin/reversal_e2e_test.rs`, `src/bin/consumer_batch_e2e_test.rs`, `src/bin/idempotency_e2e_test.rs`, `src/bin/failsafe_e2e_test.rs`, `src/bin/trial_balance_e2e_test.rs`, `src/bin/outbox_relay_e2e_test.rs` — adds direct/queued provenance, old-registry upgrade, concurrency, held-funds, failsafe, and database-guard regressions.
- `scripts/e2e_20k_10k_bench.py` — makes HTTP, readiness, and accounting-invariant failures fatal.
- `docker-compose.yml` — aligns local RabbitMQ with the CI-tested 4.1.3 image.
- `README.md`, `PROJECT_NOTES.md`, and this record — document the final policy and verification limits.

## Implementation findings

1. **Legacy provenance:** `src/db.rs:154` now accepts only a server-controlled `transactions.fx_provenance_verified` flag or a matching successful `post_fx_transaction` receipt. Caller-controlled metadata markers are not proof. Migration `0016` requires durable provenance for both the original FX transaction and the correction before verifying an existing registry row; unverified rows are excluded from the derived basis and recorded for review.
2. **Rollback-safe review records:** `src/db.rs:208` records typed provenance failures after rollback for direct calls and after savepoint rollback for queued commands. Rejected operations leave no ledger correction while retaining a queryable review row and, for queued commands, a permanent receipt.
3. **Metadata injection:** `src/domain.rs:91` and the FX/revaluation/reversal validators reject reserved `fx` and `reversal` metadata, including the consumer batch fast path.
4. **Concurrency:** transaction, hold, and reversal advisory locks are acquired in deterministic order; batch keys are sorted and deduplicated. New tests cover simultaneous duplicate posts, reversals, and holds.
5. **Failsafe:** `src/db.rs:545` and the API/relay/queue/reconciliation paths use the shared `writer_failsafe` row. Fenced writes check pause state at begin and commit; reconciliation also includes currencies found only in `entries`.
6. **Batch and API correctness:** batch final-net validation includes held funds and uppercase currencies; malformed `/transactions/{id}` and `/fx-rates` inputs return `400` (`src/api.rs:614`, `src/api.rs:757`).
7. **Database guards:** migration `0017` rejects entry/account currency mismatches and truncation of `transactions` and `entries`.

## Verification

All results below are fresh results for the final working tree unless explicitly noted.

- `cargo check --all-targets` — passed.
- `cargo test --all-targets --quiet` — **28 passed, 0 failed**.
- `cargo clippy --all-targets -- -D warnings` — passed.
- `git diff --check` — passed.
- `python3 -m py_compile scripts/e2e_20k_10k_bench.py` — passed; generated `scripts/__pycache__` was removed.
- CI YAML parsing and `bash -n` for all seven embedded run scripts — passed.
- Fresh loopback PostgreSQL 16.4 cluster `127.0.0.1:55458/postgres`, in order:
  - `fx_revaluation_legacy_e2e_test` — passed: valid correction verified; forged old registry row remained unverified; replayed/oversized rows excluded; review rows retained; post-backfill basis `16100.00`, delta `100000`.
  - `fx_revaluation_e2e_test` — passed, including `queued_forged_legacy_review=ok`, incremental revaluation, replay, correction reversal, reversal-of-reversal, and forged metadata rejection.
  - `relay_guard_e2e_test`, `atomic_journal_e2e_test`, `consumer_batch_e2e_test`, `balance_e2e_test`, `reversal_e2e_test`, `idempotency_e2e_test`, `trial_balance_e2e_test`, `failsafe_e2e_test`, and `writer_fencing_e2e_test` — all passed. The suite also covered held-funds batch isolation, forged batch metadata rejection, concurrent replay, fenced failsafe pause/resume, and commit-time lease expiry.

## Not run / remaining limitations

- RabbitMQ/Erlang and Docker are unavailable in this sandbox, so `observability_e2e_test`, `outbox_relay_e2e_test`, and the engine-backed `fx_e2e_test` were **not run locally**. Hosted CI must provide fresh broker verification for this branch.
- The 20k/10k benchmark was not rerun; earlier benchmark numbers are historical and are not claimed as results for this branch.
- A full multi-instance RabbitMQ failover drill was not run. Database-level leader election, stale-writer fencing, simultaneous startup, and commit-time lease expiry were tested.
- Manual resolution of rows in the provenance review tables remains an operator/database-operations task. API connection/resource-limit hardening and a frontend are separate follow-ups.
- Repository-wide `cargo fmt --all -- --check` was not used as a gate because the repository has unrelated pre-existing formatting differences.

## Final response

Implemented the improvement loop with fail-closed legacy provenance, durable review records for direct and queued failures, reserved-metadata rejection, deterministic concurrency locks, shared database failsafe state, batch/API corrections, benchmark failure handling, and database integrity guards. Fresh unit, static, workflow, and 11-suite PostgreSQL verification passed. RabbitMQ/full-pipeline and benchmark verification remain explicitly pending; no merge is authorized by this record. Delivery is through `vibe/improvement-loop-6ba228` as a draft pull request.
