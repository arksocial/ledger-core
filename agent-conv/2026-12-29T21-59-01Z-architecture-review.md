# Architecture and correctness review

## Request

Check for updates to the current `main` branch, re-read the implementation, and identify missing architectural safeguards or correctness issues. Record the review suggestions and deliver them to `main` through the repository's protected-branch pull-request workflow.

## Files changed

- `agent-conv/2026-12-29T21-59-01Z-architecture-review.md` — this documentation record only.

No application source, migration, script, configuration, or infrastructure files were changed.

## Summary of changes

- Confirmed that remote `main` had advanced from local commit `387dd23` to `3c5b82d`.
- Confirmed that the remote update added only `agent-conv/20261230-ledger-review-suggestions.md`; application source, migrations, scripts, and build files were unchanged.
- Re-read the application, database, queue, API, reporting, migration, and recovery code.
- Recorded prioritized correctness, concurrency, reliability, and operability findings with file references.

## Review findings

### P0 — correctness and concurrency

1. **FX revaluation lifecycle can double-count.** `src/db.rs:1084-1166` calculates every revaluation from the original transaction rate instead of the latest committed valuation. Revaluing `16000 → 16100` and then `16000 → 16200` with a new key applies `+100000` and `+200000`, totaling `+300000` instead of the expected final-rate adjustment of `+200000`. The correction entries at `src/db.rs:1202-1214` also assign `+delta` to destination and P&L and `-2 × delta` to clearing; balanced arithmetic alone does not establish the intended accounting policy. Fee basis and whether the new rate must be registered are also undefined.
   - Suggested action: model explicit valuation state/events, serialize revaluation per original transaction, calculate incremental changes from the last committed rate, define the accounting legs and fee basis, and add repeated/concurrent revaluation tests.

2. **Single-writer ownership is not global.** `src/queue.rs:66-73` starts a consumer, but multiple application instances can consume the same queue concurrently. `WriterControl` is process-local (`src/resilience.rs:91-108`), and there is no database-backed leadership or fencing token. Account locks do not provide global command ordering or writer exclusion.
   - Suggested action: add database-backed writer leadership with a fencing token checked inside every ledger transaction. A process that loses leadership must stop executing commands, and failsafe state must be global rather than process-local.

3. **Legacy idempotency rows can cause cross-type false replay.** All transaction types share the globally unique `transactions.idempotency_key` (`migrations/0001_init.sql:17`), while payload hashes include command type. Legacy rows have `NULL` payload hashes, so reusing a legacy key with a different command type can return the existing transaction as `replayed=true` without performing the requested entries (`src/db.rs:100-117` and the transaction/FX/reversal lookup paths).
   - Suggested action: define global versus per-command-type idempotency scope, store and enforce command type, reject cross-type reuse even for legacy rows, and plan a careful data migration with cross-type tests.

### P1 — reliability and invariants

4. **Outbox rows are not leased.** `pending_outbox` selects pending rows without locking (`src/db.rs:168-188`), so multiple relay instances can publish the same records concurrently (`src/outbox.rs:48-91`). At-least-once delivery permits duplicates, but ordering and load are not controlled.
   - Suggested action: use row leases with `FOR UPDATE SKIP LOCKED` or elect a fenced relay, and make status transitions conditional.

5. **Database invariants are incomplete.** Migrations do not enforce entry/account currency equality, validate `balance_after`, or tie `held_balance` to active holds. Batch processing increments version once per entry (`src/db.rs:1646-1655`), while the single-transaction path increments once per account transaction (`src/db.rs:841-853`).
   - Suggested action: add appropriate constraints or triggers, extend reconciliation, and define consistent version semantics.

6. **Admin and failsafe coordination is incomplete.** The API broker connection is created once (`src/main.rs:80-110`) and does not reconnect. Resume is not serialized (`src/api.rs:323-369`), broker health only checks for any consumer (`src/api.rs:330-354`), and replay locking is process-local.
   - Suggested action: add reconnecting admin connections, global failsafe coordination, writer identity/heartbeat checks, and database-backed replay coordination where needed.

7. **Shared breaker and retry behavior can block unrelated work.** One breaker is shared by API, outbox, and consumer paths, and transient retry requeues and sleeps in the consumer loop (`src/queue.rs:145-164`).
   - Suggested action: separate breakers by failure domain and use persistent delayed-retry scheduling.

8. **FX input and rate semantics need explicit rules.** `src/domain.rs:229-278` does not enforce amount/rate consistency or a rounding rule. `set_fx_rate` updates only an exact `(base, quote, effective_at)` conflict, while an omitted timestamp uses `NOW()` and creates a new row (`src/db.rs:485-510`).
   - Suggested action: define amount/rate rounding, fee treatment, rate registration requirements, and append-only versus upsert history semantics.

### P2 — operability and verification

9. Metrics are process-local and lack outbox age, database pool saturation, writer leadership, and reconciliation state. Retention/archival policy is undefined, configuration silently falls back to local defaults, and there are no CI workflows or comprehensive failure-injection tests.
   - Suggested action: add operational telemetry, retention rules, fail-fast production configuration, CI, and tests for commit-before-ack, publish-before-mark-sent, duplicate delivery, writer loss, and concurrent instances.

## Verification commands and results

- `git fetch origin main` — passed; remote `main` was `3c5b82d919de00ecc54bcc4295126a71516c52bf`.
- `git diff --name-status 387dd23..3c5b82d` — showed only `agent-conv/20261230-ledger-review-suggestions.md`.
- `git diff --stat 387dd23..3c5b82d -- src migrations scripts Cargo.toml Makefile` — empty; application code was unchanged by the remote update.
- Source review covered `src/db.rs`, `src/domain.rs`, `src/commands.rs`, `src/queue.rs`, `src/outbox.rs`, `src/api.rs`, `src/admin.rs`, `src/reconciliation.rs`, `src/reports.rs`, `src/resilience.rs`, `src/metrics.rs`, `src/main.rs`, migrations, and recovery scripts.
- No build, test, lint, benchmark, or destructive recovery command was run during this read-only review.

## Full final response

The review confirmed a strong foundation—integer minor units, checked arithmetic, atomic ledger/receipt transactions, immutable entries, balancing triggers, transactional outbox, and repeatable-read reports—but identified important gaps before production or multi-instance use.

The highest-priority work is to enforce global writer leadership/fencing, fix the FX valuation lifecycle, and make legacy idempotency behavior safe across command types. Next should come outbox leasing, database invariants, admin/failsafe coordination, and retry isolation. Finally, add operational telemetry, configuration hardening, CI, and failure-injection/recovery testing.

Keep Rust, PostgreSQL, and RabbitMQ for now. Do not introduce sharding or replace the queue before these correctness guarantees are established. The destructive recovery drill remains confirmation-gated and was not executed.
