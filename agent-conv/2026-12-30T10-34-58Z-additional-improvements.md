# Additional Improvement Ideas (at `7b83ded`)

## Request

> what are other improvement that we could do

## Files changed

- `agent-conv/2026-12-30T10-34-58Z-additional-improvements.md` (added conversation record)

## Summary of changes

Provided a complementary set of improvement ideas beyond the previous review (`2026-12-30T10-32-14Z-updated-codebase-review.md`), covering observability, durability/recovery, database/schema hygiene, API/security hardening, and developer/testing experience. No source files were modified.

## Verification commands and results

- Read-only brainstorming based on the codebase reviewed at `7b83ded`.

## Full Final Response

Beyond the 5 items from the previous review (parallel intake batcher, lazy `api_connection` reconnect, `CreateAccount` bulk `UNNEST`, `complete_batch_delivery` transient handling, and API/db.rs cleanup), here are other high-value improvements grouped by area:

### 1. Observability & Alerting
- **Outbox backlog & age metrics:** Expose `outbox_pending_count` and `outbox_oldest_age_ms` on `GET /metrics` so operators can alert immediately when the relay falls behind or stalls.
- **Prometheus format endpoint (`GET /metrics/prometheus`):** Makes scraping and dashboarding straightforward with standard tooling without building a custom JSON poller.
- **Writer leadership visibility:** Include `is_leader`, `fence_token`, and `lease_expires_at` in `GET /health` and `GET /metrics` so you can tell which instance currently holds the lock during failover or debugging.
- **Structured correlation IDs:** Propagate `command_id` across API intake → outbox → relay → consumer logs so tracing a single command end-to-end is effortless.

### 2. Durability, Failure Safety & Data Lifecycle
- **Outbox & receipt retention/archival job:** `command_outbox` (once `sent`) and `command_receipts` grow unboundedly over time. A configurable TTL/archival strategy keeps hot tables small and indexes fast.
- **Graceful shutdown draining:** On `SIGINT`/`SIGTERM`, stop accepting new HTTP requests, drain the intake batcher's in-flight `mpsc` channel, finish the active consumer batch, and *then* release writer leadership (`src/main.rs:141-148`). Right now `ctrl_c` exits the `select!` immediately, which can drop buffered intake items before they're flushed.
- **Stale `processing` receipt recovery:** Document/test how `command_receipts` stuck in `processing` (if any) are handled across crashes, and consider a periodic check or metric for age of any non-terminal receipts.
- **Mutual exclusion for reconciliation:** Serialize `POST /failsafe/resume` and background `reconciliation::run` with a shared `tokio::sync::Mutex` so they can't overlap under heavy DB load.

### 3. API, Security & Operability
- **Rate limiting / max concurrent HTTP connections:** `api::run` spawns an unbounded `tokio::spawn` per accepted TCP connection (`src/api.rs:35-45`). Adding a `Semaphore` cap protects memory and file descriptors during traffic spikes.
- **Request-ID / trace header & consistent error codes:** Map domain errors cleanly (`409` for payload mismatch, `422` for validation, `503` for paused/fenced) so clients can reliably distinguish retryable vs. permanent failures.
- **Configuration validation at startup:** Validate/warn on invalid or out-of-range env values instead of silently falling back to defaults in `env_u64`/`env_u32`/`env_usize`/`env_bool` (`src/config.rs:75-105`).
- **Separate read-only DB pool (optional):** Under heavy `GET /reports/trial-balance` or `GET /accounts/{code}` traffic, a dedicated pool (or read replica) prevents reporting queries from competing with the writer and outbox relay.

### 4. Testing & Benchmarking
- **Automated crash-window integration tests:** Add targeted tests for:
  - DB commit succeeds, then broker ACK fails (verifying idempotent redelivery),
  - Outbox publish confirms, then `mark_outbox_sent_batch` fails,
  - Two engine instances competing for leadership during lease expiry.
- **Continuous CI checks in GitHub Actions:** Ensure `cargo check --all-targets`, `cargo clippy --all-targets`, `cargo test --lib`, and key integration tests run automatically on PRs.
- **Commit the untracked `agent-conv` notes** when ready so the repository's audit trail stays up to date with `origin/main`.
