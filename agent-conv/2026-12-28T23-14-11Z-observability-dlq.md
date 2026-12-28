# Observability and DLQ administration

## Request

Add metrics and DLQ administration as the next ledger-core increment.

## Files changed

- `src/admin.rs` — queue metrics and confirmed DLQ replay
- `src/api.rs` — authenticated `GET /metrics` and `POST /dlq/replay` routes
- `src/main.rs` — separate admin channel and DLQ configuration wiring
- `src/bin/observability_e2e_test.rs` — isolated RabbitMQ integration test
- `README.md` — endpoint, replay safety, and verification documentation
- `PROJECT_NOTES.md` — observability architecture and project structure
- `agent-conv/2026-12-28T23-14-11Z-observability-dlq.md` — this record

## Summary

- Added JSON queue/DLQ message and consumer depth metrics.
- Added confirmed, bounded DLQ replay with a maximum of 100 messages per request.
- Used a separate admin channel and broker-confirmed publishes before acknowledging DLQ messages.
- Required explicit replay confirmation and retained loopback-only bearer-token authentication.
- Documented at-least-once replay behavior and idempotency requirements.

## Verification

- `cargo check --all-targets` — passed.
- `cargo test --all-targets --quiet` — passed.
- `cargo clippy --all-targets` — passed with existing dead-code warnings.
- `cargo run --bin balance_e2e_test` — passed.
- `cargo run --bin reversal_e2e_test` — passed.
- `cargo run --bin fx_e2e_test` — passed.
- `cargo run --bin observability_e2e_test` — passed; queue metrics and confirmed replay verified.
- Isolated API smoke test — `/metrics` returned live depths, confirmed replay succeeded, and unconfirmed replay returned HTTP 400.
- `git diff --check` — passed.

## Final response summary

Metrics and confirmed DLQ administration are implemented and verified. Committed as `7da6571`, pushed on `vibe/observability-3d6ba3`, and opened as draft PR #6 at https://github.com/arksocial/ledger-core/pull/6. CI monitoring was offered and is pending user approval.
