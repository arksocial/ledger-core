# Database-backed writer leadership and fencing

## Request

Implement the first P0 architecture finding: enforce global single-writer behavior across application processes with PostgreSQL-backed leadership and fencing tokens. Validate ownership inside every ledger mutation transaction, test lease expiry and stale-writer resumption, and deliver the change through a draft pull request without merging it implicitly.

## Files changed

- `migrations/0013_writer_leadership.sql` — adds the singleton leadership row, owner, fencing token, lease expiry, and heartbeat.
- `src/db.rs` — adds fenced repository identities, election/release, transaction-scoped ownership checks, fencing-token advancement, and fenced retry-metadata writes. The default constructor is fenced; isolated test/benchmark callers use the explicit unfenced constructor.
- `src/queue.rs` — adds election before consumption, heartbeat renewal, leadership-loss requeue/re-election, and leadership-aware retry handling.
- `src/main.rs` — validates lease settings, constructs the fenced repository, and releases leadership during shutdown.
- `src/config.rs`, `.env.example` — add writer lease and heartbeat configuration.
- `src/error.rs` — adds writer leadership errors and classification.
- `src/bin/writer_fencing_e2e_test.rs` — adds election, expiry, stale-write, token, release, and simultaneous-start coverage.
- Existing integration and benchmark binaries — explicitly select the unfenced constructor where they intentionally perform isolated direct database setup.
- `README.md`, `PROJECT_NOTES.md` — document the leadership protocol, configuration, safety boundary, and new test.
- `agent-conv/2026-12-29T22-22-35Z-writer-fencing.md` — this task record.

## Summary and design

PostgreSQL is the authority for writer exclusion. The singleton `writer_leadership` row is locked with `FOR UPDATE`; a contender cannot acquire an unexpired lease owned by another process. A leadership takeover increments `fence_token`. Ordinary write transactions require the same owner and an unexpired lease, and hold the leadership row lock until commit. An expired owner must explicitly re-enter election rather than silently renewing during a write.

The production engine uses `LedgerRepository::new_fenced`. `LedgerRepository::new` now enables fencing by default with a 30-second lease. `new_unfenced` is reserved for isolated tests and benchmarks and is not a production writer mode. API outbox intake and relay status updates remain independent so intake and publishing can continue during writer election or outages.

## Verification commands and results

- `CARGO_HTTP_CAINFO=/tmp/sandbox-proxy/sandbox-proxy-ca-bundle.crt cargo check --all-targets` — passed.
- `CARGO_HTTP_CAINFO=/tmp/sandbox-proxy/sandbox-proxy-ca-bundle.crt cargo test --all-targets --quiet` — passed; 20 unit tests passed and all other targets reported zero tests.
- `CARGO_HTTP_CAINFO=/tmp/sandbox-proxy/sandbox-proxy-ca-bundle.crt make clippy` — passed with `-D warnings`.
- `git diff --check` — passed.
- `rustfmt --edition 2021 src/bin/writer_fencing_e2e_test.rs` — passed for the new test file.
- `cargo fmt --all -- --check` — not clean because of pre-existing formatting differences in unrelated files; whole-repository formatting was not applied.
- `cargo run --bin writer_fencing_e2e_test` — not run: PostgreSQL client tools and a running PostgreSQL server are unavailable, and `sudo -n docker ps` cannot connect to a Docker daemon.
- Existing PostgreSQL/RabbitMQ integration binaries — not run for the same environment limitation.
- Destructive recovery drill — not run; it remains confirmation-gated and requires the missing PostgreSQL tools.

## Full final response

Implemented database-backed writer leadership and fencing on `vibe/writer-fencing-3d6ba3`.

The new migration creates the singleton leadership state. `src/db.rs:124-260` now provides fenced identities, election, release, and transaction-scoped validation. Every fenced ledger write and retry-metadata write goes through `begin_write_tx`; the leadership row remains locked through commit. `src/queue.rs:24-220` prevents non-leaders from consuming, renews leadership while idle and before processing, requeues deliveries after leadership loss, and returns to election instead of consuming the normal retry budget. `src/main.rs:28-45` validates the lease configuration and uses fenced mode, with release during shutdown at `src/main.rs:140`.

The new integration binary covers initial election, contender rejection, expired-owner write rejection, stale-writer rejection after takeover, monotonically increasing tokens, release/reacquisition, and six simultaneous candidates with exactly one leader. It also checks that the default constructor enables fencing.

Compile, unit tests, Clippy, and whitespace checks pass. The real PostgreSQL fencing test and existing service integration tests were not executed because this sandbox has no running database/broker or Docker daemon. No PR has been merged and no destructive recovery drill was performed.

Remaining prioritized work:

1. Run `writer_fencing_e2e_test` and the existing integration suites against real PostgreSQL and RabbitMQ before production rollout.
2. Coordinate failsafe/pause state globally and add multi-relay leasing; those remain separate follow-ups rather than being hidden by this writer-election change.
3. Resolve the FX revaluation accounting policy and legacy idempotency scope separately, with explicit accounting and migration decisions.
4. Keep direct unfenced test/benchmark mode isolated from production writers.
