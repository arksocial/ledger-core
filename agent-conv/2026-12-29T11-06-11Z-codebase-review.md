# Codebase Review and Suggestions

## Request

> nice, can you read all the codes and see what you thing of the current states of the project and your suggestion

## Files changed

- `agent-conv/2026-12-29T11-06-11Z-codebase-review.md` (added conversation record)

## Summary of changes

Read and reviewed all core source files in `src/` (`main.rs`, `config.rs`, `error.rs`, `domain.rs`, `commands.rs`, `resilience.rs`, `metrics.rs`, `outbox.rs`, `reconciliation.rs`, `admin.rs`, `queue.rs`, `api.rs`, `reports.rs`, `db.rs`), `Cargo.toml`, `README.md`, and `docs/feature-roadmap.md`. No source files were modified.

## Verification commands and results

- `find . -maxdepth 4 -not -path '*/.git*' | sort` — listed all repository files.
- Read-only review via file views.

## Full Review and Suggestions

Overall, the project is in **very good shape for an MVP/v0.1 single-writer ledger engine**. The architecture is clean, dependencies are minimal, and Phases 0–3 (double-entry core, FX, holds/states, trial balance, operational metrics, outbox/receipts, failsafe pause/resume, and recovery drills) are all thoughtfully implemented.

### What's Strong

- **Correctness & invariants:** Deterministic lock ordering (`BTreeMap` / `ORDER BY code FOR UPDATE`) in `src/db.rs`, per-currency zero-sum expansion for FX in `src/domain.rs`, atomic `command_receipts` + `SAVEPOINT` handling for permanent vs. transient failures, and `REPEATABLE READ READ ONLY` snapshots with `statement_timeout` in `src/reports.rs`.
- **Durability & failsafes:** Transactional outbox with confirmed mandatory publishes in `src/outbox.rs`, persistent `command_attempts`, circuit breaker + `WriterControl` backpressure, and confirmed operator endpoints (`/failsafe/resume`, `/dlq/replay`).
- **Low-bloat design:** Very lean `Cargo.toml`, clear module boundaries, and good end-to-end test binaries covering FX, reversals, balance semantics, observability, trial balance, and failsafes.

### Issues & Risks Spotted

1. **FX revaluation accounting looks double-counted** (`src/db.rs` lines 1097–1147):
   `revalue_fx_transaction_tx` posts `to_account: +delta`, `pnl_account: +delta`, and `to_clearing: -2 * delta`. Usually an FX revaluation either adjusts `to_account` vs `to_clearing` OR recognizes unrealized gain/loss (`pnl`) against `to_clearing`/`to_account`, not crediting both `to_account` and `pnl` with `+delta` simultaneously. Worth double-checking the intended accounting entry.
2. **Stale broker connection in API server** (`src/main.rs` lines 81–108):
   `api_connection` is created once at startup. If RabbitMQ is down at startup or later drops, `GET /metrics` and `POST /dlq/replay` stay unavailable until process restart (even though the writer and outbox relay reconnect automatically).
3. **Hand-rolled HTTP/1.1 parser** (`src/api.rs` lines 172–242):
   It works for loopback admin traffic and avoids extra dependencies, which is fine for now—just note that it rejects chunked encoding, doesn't URL-decode query params or `/accounts/{code}` (so codes with special chars or encoded colons could fail), and `POST /commands` returns `400` instead of `409 Conflict` when a `command_id` is reused with a different payload.
4. **Reconciliation concurrency nuance** (`src/reconciliation.rs` lines 36–49):
   A reconciliation timeout sets `clean = false` and pauses the writer cleanly, which is good. However, `POST /failsafe/resume` calls `reconciliation::check_once` while holding no lock against the background `reconciliation::run` loop, so they can run concurrently.
5. **Head-of-line blocking on `retry_backoff`** (`src/queue.rs` lines 162–165):
   `nack(..., true)` immediately requeues the message and then sleeps `retry_backoff`. With a single writer and `prefetch=1`, one flaky command stalls the queue for up to 30s per attempt (expected for strict ordering, just something to keep in mind as traffic grows).
6. **Code duplication in `src/db.rs`**:
   `src/db.rs` is ~1,623 lines and repeats the account-locking, balance-updating, and entry-insertion loops across `post_transaction_tx`, `post_fx_transaction_tx`, and `reverse_transaction_tx`. Extracting a small helper for locking/applying multi-account deltas would make it much easier to maintain and less error-prone.

### Suggestions (Prioritized)

1. **Verify `revalue_fx_transaction_tx` accounting** with finance/domain expectations and add a test assertion on all three account balances (`to_account`, `pnl`, `to_clearing`).
2. **Add reconnect/lazy-connect for `api_connection`** so `/metrics` and `/dlq/replay` recover from broker restarts without restarting the whole engine.
3. **Refactor `src/db.rs`** into focused helpers (or submodules like `db/posting.rs`, `db/fx.rs`, `db/outbox.rs`) to remove the duplicated lock/entry/update loops.
4. **Minor API polish:** URL-decode path/query parameters in `src/api.rs`, return `409 Conflict` for payload-hash mismatches, and consider `axum` only if the API surface grows beyond internal admin/intake.
5. **Observability next step:** Expose a Prometheus text format endpoint (e.g. `GET /metrics/prometheus`) and add `outbox_pending_count` / `outbox_oldest_age_ms` so alerting can catch stuck outbox relays.

## Final response summary

Provided a structured review covering what is strong about the current state (correctness/invariants, durability/failsafes, low-bloat design), six specific issues/risks with file and line references, and five prioritized suggestions for next steps.
