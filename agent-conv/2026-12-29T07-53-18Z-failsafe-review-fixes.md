# Failsafe review fixes

## Request

Review PR #9 and fix the failsafe/recovery findings without merging the pull request: permanent-failure replay, reconciliation fail-closed behavior, intake/backpressure during pauses, recovery-drill target safety and restored-ledger verification, and deterministic API command identity.

## Files changed

- `src/commands.rs` — deterministic API identities, non-nil UUID validation for API and broker envelopes, and explicit replay parsing
- `src/db.rs` — explicit replay of permanently failed receipts while preserving ordinary duplicate behavior and transient rollback semantics
- `src/admin.rs`, `src/queue.rs` — confirmed DLQ replay marker propagation and replay-aware command processing
- `src/reconciliation.rs`, `src/api.rs` — fail-closed reconciliation checks and fresh reconciliation before confirmed resume
- `src/api.rs`, `src/outbox.rs`, `src/main.rs` — 503 intake backpressure and relay suspension while paused or open
- `scripts/recovery_drill.sh`, `scripts/verify_recovery.sql` — same-server and database-name safeguards, existing-target refusal, and restored-ledger invariant checks
- `src/bin/failsafe_e2e_test.rs`, `src/bin/observability_e2e_test.rs` — regression coverage for permanent replay, fail-closed reconciliation, and replay markers
- `README.md`, `PROJECT_NOTES.md`, `docs/recovery-runbook.md`, `docs/feature-roadmap.md` — updated operator and architecture documentation
- `agent-conv/2026-12-29T07-53-18Z-failsafe-review-fixes.md` — this record

## Summary

- Ordinary duplicate API requests now retain a deterministic command identity when no idempotency header is supplied; nil command and header IDs are rejected.
- Confirmed DLQ replay marks messages explicitly, allowing a permanently failed command to be retried after its cause is corrected. Ordinary duplicates still return the stored failure or success receipt.
- Reconciliation query/report failures pause the writer. `/failsafe/resume` performs a fresh bounded reconciliation and resumes only after a clean result.
- Paused or open-circuit states reject new API intake with `503` and stop outbox publication to apply backpressure.
- The recovery drill rejects non-loopback, different-server, mismatched-path, same-database, and existing-target configurations. It verifies restored entry balance, transaction entries, currency consistency, and account balance drift.

## Verification

- `cargo check --all-targets` — passed with existing dead-code warnings.
- `cargo test --all-targets --quiet` — passed, including deterministic identity, nil rejection, and explicit replay unit tests.
- `cargo clippy --all-targets` — passed with existing dead-code warnings.
- `cargo run --quiet --bin balance_e2e_test` — passed.
- `cargo run --quiet --bin reversal_e2e_test` — passed.
- `cargo run --quiet --bin fx_e2e_test` — passed.
- `cargo run --quiet --bin observability_e2e_test` — passed, including `replay_marker=ok`.
- `cargo run --quiet --bin trial_balance_e2e_test` — passed.
- `cargo run --quiet --bin failsafe_e2e_test` — passed, including `permanent_replay=ok` and `reconciliation_fail_closed=ok`.
- Isolated API/outbox smoke test using a temporary loopback-only database and RabbitMQ container — passed deterministic API retry, nil identity rejection, paused intake and relay backpressure, fresh reconciliation resume, durable intake during broker outage, and outbox recovery after reconnect. Temporary resources were removed.
- Non-destructive recovery guard checks — missing confirmation, non-loopback source, different server, mismatched restore path, same source/target database, and missing PostgreSQL client tools were rejected before database access.
- `docker compose config --quiet`, `bash -n scripts/recovery_drill.sh`, and `git diff --check` — passed.
- The destructive recovery drill was not executed because `pg_dump`, `pg_restore`, and `psql` are unavailable in the sandbox host; it remains confirmation-gated and loopback-only.

## Final response summary

The PR #9 review findings are addressed and verified locally. The delivery target remains the existing pull request at https://github.com/arksocial/ledger-core/pull/9 on branch `vibe/failsafe-recovery-3d6ba3`; it must not be merged without explicit user approval.
