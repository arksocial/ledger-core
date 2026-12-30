# Set-based per-command posting in post_transaction_tx_inner

- **Recorded at:** 2026-12-30T16:09:59Z (UTC)
- **User request:** "yes pleas enext" — approved investigating the remaining throughput lever: `execute_post_transaction_batch` DB cost (~2–4 ms/tx) found by prior profiling.
- **Files changed:**
  - `src/db.rs` — `post_transaction_tx_inner`: (a) account rows are loaded with one `SELECT … WHERE code = ANY($1) ORDER BY code FOR UPDATE` instead of one `SELECT … FOR UPDATE` per account (deterministic lock order preserved; missing-account and currency-mismatch errors keep the same sorted-order semantics); (b) entry legs are collected in Rust and inserted with one multi-row `UNNEST` statement instead of one `INSERT` per entry, preserving entry order and `balance_after` snapshots; (c) final account balances are persisted with one `UPDATE … FROM UNNEST` instead of one `UPDATE` per account, keeping the once-per-command version bump.
  - This conversation record.

## Profiling method and findings

Built userspace PostgreSQL 16 with `pg_stat_statements` and measured a 2,000-command `bench_e2e_rmq` run against the engine with `AMQP_PREFETCH=500`:

- Dominant cost was **row-by-row writes**, not triggers: 6,802 single-row `INSERT INTO entries` (1,031 ms total) + 6,802 single-row `UPDATE accounts` (1,000 ms total). Trigger queries were negligible (~30 ms total).
- Root cause of the row-by-row path: the bench workload has 15% intentionally invalid commands, so every fetched batch fails the all-or-nothing bulk fast-path gate in `execute_post_transaction_batch_tx` and falls back to per-command processing — which previously issued one `INSERT` per entry and one `UPDATE` per account.

## Summary of changes

The per-command posting path is now set-based: one account-lock query, one multi-row entries insert, one multi-row accounts update per command (down from ~2N+3 statements for N entries/accounts). Semantics are unchanged: same balance_after snapshots in entry order, same final-net validation, same once-per-command version bumps, same deterministic lock ordering and error precedence.

## Verification commands and results

- `cargo test --lib` — 23 passed; `cargo clippy --all-targets -- -D warnings` — clean; `cargo check --all-targets` — clean.
- Fresh PostgreSQL 16 database, full e2e suite — all passed: `atomic_journal_e2e_test`, `consumer_batch_e2e_test`, `balance_e2e_test`, `reversal_e2e_test`, `idempotency_e2e_test`, `trial_balance_e2e_test`, `failsafe_e2e_test`, `writer_fencing_e2e_test`, `outbox_relay_e2e_test`, `observability_e2e_test`.
- `pg_stat_statements` after the change (2,000-command runs): `INSERT INTO entries … UNNEST` — 1 call per command (was 4 per command); `UPDATE accounts … FROM UNNEST` — 1 call per command (was ~4 per command); per-account lock `SELECT`s eliminated (10 calls total vs per-account before).
- End-to-end drain (5,000 mixed commands, prefetch 500, fresh DB/broker): optimized code ~11 s; main baseline ~31 s (same methodology; approx. 2.8x). Server-side execution time per statement is similar — the win is fewer client/server round trips, which matters most with network latency.

## Benchmark harness caveat (follow-up)

`bench_e2e_rmq` publishes without publisher confirms and exits immediately; intermittent tail message loss was observed on **both main and the change branch** (queue empty, no receipts for the tail). This is a benchmark harness flake, not a regression from this change. Follow-up: make the bench await publisher confirms (or flush before exit) so benchmarks are reliable.

## Full final response recorded

Profiled the batch DB cost with pg_stat_statements and found row-by-row writes dominate (triggers negligible). The per-command posting path in `post_transaction_tx_inner` now uses one account-lock query, one multi-row UNNEST entries insert, and one UNNEST accounts update per command instead of per-row statements. All e2e suites, unit tests, and clippy pass on a main-based branch. pg_stat_statements confirms one entries insert and one accounts update per command (down from ~4 each), and an end-to-end 5,000-command drain improved from ~31 s on main to ~11 s. A benchmark harness flake (no-confirm publish + immediate exit causing intermittent tail loss on main and the change) is documented as a follow-up.
