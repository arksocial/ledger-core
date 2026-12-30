# Hardcoded Configuration Audit

## Request

Identify anything in `src/` that should not be hardcoded.

## Files changed

- `agent-conv/2026-12-30T08-16-46Z-hardcoded-values-audit.md` — this audit record.
- No implementation, configuration, or migration files were modified.

## Summary of findings

### High impact (throughput & scaling)
- `src/main.rs:40` — `.max_connections(5)`: single shared pool for API intake, outbox relay, single-writer consumer, and reconciliation.
- `src/main.rs:41` — `.acquire_timeout(Duration::from_secs(5))`: hardcoded DB pool wait timeout.
- `src/db.rs:353` — `limit.min(1_000)`: silent cap on `OUTBOX_BATCH_SIZE` even if configured higher.
- `src/queue.rs:281` — `prefetch.min(1_000)`: silent cap on consumer batch size even if `AMQP_PREFETCH` is higher.
- `src/outbox.rs:222,234,260,275,284` — `config.outbox_poll_ms.max(10)`: hardcoded 10 ms minimum floor on outbox poll sleep.

### Medium impact (timeouts, backoff & observability)
- `src/api.rs:86` — `Duration::from_secs(10)`: HTTP request read timeout.
- `src/api.rs:315` — `Duration::from_secs(30)`: reconciliation check timeout in `/failsafe/resume`.
- `src/api.rs:322` — `Duration::from_secs(5)`: broker health check timeout in `/failsafe/resume`.
- `src/api.rs:390` — `Duration::from_secs(30)`: DLQ replay timeout in `/dlq/replay`.
- `src/api.rs:428` — `Duration::from_secs(10)`: trial balance report timeout in `/reports/trial-balance`.
- `src/reconciliation.rs:37` — `Duration::from_secs(10)`: background reconciliation pause/sleep interval.
- `src/queue.rs:48,74,296` — `.max(100)`: hardcoded 100 ms minimum floor on retry/circuit-breaker sleeps.
- `src/queue.rs:287` — `Duration::from_secs(1)`: sleep while writer is paused.
- `src/queue.rs:458` — `.min(30_000)`: hardcoded 30 s max retry backoff cap (`exponent.min(6)` / `multiplier.unwrap_or(64)` at line 456–457).
- `src/outbox.rs:18-19` — `RELAY_LATENCY_SAMPLES = 4_096`, `RELAY_METRICS_LOG_INTERVAL = 5s`.

### Low impact / protocol limits
- `src/api.rs:164` — `16 * 1024`: max HTTP header size (16 KiB).
- `src/api.rs:202` — `1024 * 1024`: max HTTP request body size (1 MiB).
- `src/api.rs:380` — `request.limit.unwrap_or(100)`: default DLQ replay limit.
- `src/api.rs:456` — `LIMIT 100` in `GET /fx-rates` SQL query.
- `src/db.rs:139` — `Duration::from_secs(30)`: default lease duration in `LedgerRepository::new`.

## Verification commands and results

- `rg -n "max_connections|acquire_timeout|from_secs|from_millis|min\(1_000\)|unwrap_or\(|const " src/ --glob '!src/bin/*'`
- No code changes were made, and no tests or benchmarks were executed for this audit.
