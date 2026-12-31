# Command status query endpoint

- **Recorded at:** 2026-12-31T01:16:00Z (UTC)
- **User request:** "oke then" — approved implementing `GET /commands/{command_id}` (the recommended next step: caller observability of command outcomes).
- **Files changed:**
  - `src/api.rs` — new route `GET /commands/{command_id}`: returns the command receipt (`succeeded` with result, `failed_permanent` with error, `processing`) with timestamps; falls back to the outbox row (`pending` with outbox status) when no receipt exists yet; 404 for unknown command ids; 400 for malformed ids. Follows the existing dynamic-route pattern (`/accounts/{code}`, `/transactions/{id}`) and bearer auth.
  - `README.md` — documents the endpoint.
  - This conversation record.
- **No schema changes.**

## Summary

Closes the caller-observability gap: external callers previously had no API to learn a command's outcome after the `202 accepted`. The endpoint makes the accepted-versus-executed model queryable, which the poison-message policy (PR #37) relies on.

## Verification commands and results

- `cargo check --all-targets` and `cargo clippy --all-targets -- -D warnings` — clean.
- Live HTTP smoke test against the engine with API enabled (userspace PostgreSQL 16 + RabbitMQ 4.1.3):
  - `POST /commands` (create_account) → `202` + command_id; `GET /commands/{id}` → `200 succeeded` with `result.id` (account uuid) and timestamps.
  - `POST /commands` (unbalanced post_transaction) → `202`; `GET /commands/{id}` → `200 failed_permanent` with the validation error.
  - `GET /commands/{id}` immediately after accept → `200 pending` with `outbox_status` (observed while in flight).
  - Unknown command id → `404`; malformed id → `400`.
- PostgreSQL e2e regression — all passed: `fx_revaluation_e2e_test`, `reversal_e2e_test`, `idempotency_e2e_test`, `consumer_batch_e2e_test`.

## Full final response recorded

Implemented `GET /commands/{command_id}` on branch `vibe/command-status-6ba228`: receipt status (succeeded with result / failed_permanent with error / processing) with timestamps, outbox pending fallback, 404 unknown, 400 malformed. Verified with a live HTTP smoke test covering all response shapes and a PostgreSQL e2e regression suite; clippy and check clean. README updated.
