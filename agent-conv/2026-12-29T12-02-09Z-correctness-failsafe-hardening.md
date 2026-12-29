# Correctness and failsafe hardening

## Request

Implement the approved first hardening increment: add regression coverage and fixes for failsafe health/resume behavior, idempotency payload binding, and account-creation validation. Keep FX revaluation accounting as a separate design decision.

## Files changed

- `src/admin.rs` — added broker health checking with queue metrics
- `src/api.rs` — failsafe resume now requires clean reconciliation, a reachable broker, and an active writer consumer
- `src/main.rs` — passes the AMQP URL into the API context
- `src/queue.rs` — invalid payloads and permanent business errors no longer reset infrastructure breaker health
- `src/outbox.rs` — relay connection and outbox-read failures now record breaker failures
- `src/db.rs` — added deterministic idempotency payload hashes, payload-conflict checks, and account-configuration validation
- `migrations/0012_idempotency_payload_hashes.sql` — adds nullable payload hashes to transactions and fund holds for new records and legacy compatibility
- `src/bin/observability_e2e_test.rs` — covers successful and unavailable broker health checks
- `src/bin/idempotency_e2e_test.rs` — new integration coverage for account, transaction, batch, hold, FX, revaluation, and reversal behavior
- `README.md`, `PROJECT_NOTES.md` — documents payload binding, legacy compatibility, broker-health-checked resume, and the new integration test
- `agent-conv/2026-12-29T12-02-09Z-correctness-failsafe-hardening.md` — this record

## Summary of changes

- Failsafe resume no longer clears a breaker based only on database reconciliation. It now performs a bounded broker health check and requires an active writer consumer before resuming.
- Invalid JSON and permanent business failures no longer call `record_success()` on the infrastructure circuit breaker.
- Outbox relay connection failures and database read failures now call `record_failure()`.
- New transaction and hold records store deterministic payload hashes. Reusing a domain idempotency key with a different payload is rejected, including regular, batch, FX, revaluation, hold, and reversal paths.
- Reversing the same original transaction with a new idempotency key still returns the existing reversal. Reusing the same key with a changed payload is rejected.
- Legacy transaction and hold rows with a NULL payload hash retain their previous replay behavior. New records are payload-bound.
- Account creation now returns an existing account only when currency and `allow_negative` match; conflicting definitions are rejected without modifying the account.

## Verification commands and results

- `cargo check --all-targets` — passed.
- `cargo test --all-targets --quiet` — passed.
- `cargo clippy --all-targets` — passed with 108 dead-code warnings.
- `make clippy` — exited `2` because `-D warnings` promotes dead-code warnings from shared modules compiled into binaries to errors. This remains a tooling follow-up.
- `cargo run --quiet --bin balance_e2e_test` — passed.
- `cargo run --quiet --bin reversal_e2e_test` — passed.
- `cargo run --quiet --bin fx_e2e_test` — passed.
- `cargo run --quiet --bin observability_e2e_test` — passed, including `broker_health_check=ok`.
- `cargo run --quiet --bin trial_balance_e2e_test` — passed.
- `cargo run --quiet --bin failsafe_e2e_test` — passed.
- `cargo run --quiet --bin idempotency_e2e_test` — passed all account, transaction, batch, hold, FX, revaluation, and reversal checks.
- Isolated API/outbox smoke test with temporary loopback services — passed deterministic intake, nil-ID rejection, paused backpressure, fresh reconciliation resume, durable intake during broker outage, `resume_requires_broker_health=ok`, outbox recovery after reconnect, and `healthy_resume=ok`.
- Non-destructive recovery guard checks — missing confirmation, non-loopback source, and missing PostgreSQL client tools were rejected.
- `docker compose config --quiet`, `bash -n scripts/recovery_drill.sh`, and `git diff --check` — passed.
- The destructive recovery drill was not executed because `pg_dump`, `pg_restore`, and `psql` are unavailable in the sandbox host.

## Full final response

The first hardening increment is implemented on `vibe/correctness-failsafe-hardening-3d6ba3`. It fixes the demonstrated failsafe health/resume problem and adds payload-bound idempotency and account-configuration checks with integration coverage. All unit tests, seven integration binaries, static checks, and the isolated API/outage smoke test pass.

Important remaining concerns are unchanged or require separate work:

1. FX revaluation still needs a finance-approved accounting policy. The current `+delta` destination, `+delta` P&L, and `-2 × delta` clearing entry was not changed because balanced arithmetic alone does not establish accounting correctness. Initial FX amount/rate consistency and FX rate upsert behavior also need explicit rules.
2. Legacy rows without payload hashes retain old replay compatibility. New records are protected, but legacy rows cannot be retroactively payload-bound without a separate data migration decision.
3. The API admin connection used by metrics and DLQ replay still needs lazy reconnection. Resume now checks broker and writer health, but that does not repair the existing admin connection object.
4. Reconciliation/resume serialization, retry head-of-line blocking, singleton/HA behavior, database-level currency and balance-snapshot invariants, batch version consistency, benchmark assertions, and production backup/security hardening remain follow-up tasks.
5. `make clippy` still fails on dead-code warnings. A library/shared-module refactor or deliberate lint-scope change is needed; simply suppressing all warnings is not recommended.
6. Phase 4 sharding remains design-only and should not begin until its coordination, read-consistency, cutover, and rollback decisions are approved.

The change is ready for draft review on `vibe/correctness-failsafe-hardening-3d6ba3`; it has not been merged.

## Follow-up verification — Docker and test rerun

### Request

> oke run docker and postgresql then rerun the test

### Actions and verification

- The existing `ledger-core` Compose project was already healthy. A Compose invocation from the repository selected a different project name and conflicted with the existing container names; no existing container was removed.
- Reused the running `ledger-postgres` and `ledger-rabbitmq` containers and removed only the empty network and volume created by the failed Compose invocation.
- `sudo -n docker start ledger-postgres ledger-rabbitmq` — both containers remained healthy.
- `cargo test --all-targets --quiet` — passed.
- `cargo run --quiet --bin balance_e2e_test`, `reversal_e2e_test`, `fx_e2e_test`, `observability_e2e_test`, `trial_balance_e2e_test`, `failsafe_e2e_test`, and `idempotency_e2e_test` — all passed.

### Full final response

Docker, PostgreSQL, and RabbitMQ are healthy. The complete unit suite and all seven integration binaries pass against the running services. This follow-up changed no source files; it only added this verification record to PR #11.
