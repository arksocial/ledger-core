# Implement `POST /commands/batch`

## Request

> oke please

(Following the agreed Step 1 plan from `agent-conv/2026-12-30T10-38-34Z-intake-batch-plan.md`: implement `POST /commands/batch` on a task branch.)

## Files changed

- `src/commands.rs` — added `parse_api_command_batch` and unit tests (`api_batch_accepts_envelopes_and_legacy_commands`, `api_batch_rejects_empty_oversized_and_nil_ids`).
- `src/api.rs` — added `POST /commands/batch` route bypassing the single-command micro-batcher and calling `repo.enqueue_commands_batch(&envelopes)` directly.
- `agent-conv/2026-12-30T10-39-36Z-post-commands-batch.md` (added conversation record)

## Summary of changes

- Created branch `feat/post-commands-batch` from `main` (`7b83ded`).
- Added `parse_api_command_batch(payload: &[u8], max_batch: usize) -> Result<Vec<CommandEnvelope>, String>` in `src/commands.rs` supporting both `CommandEnvelope` (requiring non-nil `command_id`) and legacy `LedgerCommand` (deriving deterministic `command_hash`), rejecting empty or oversized batches and malformed items with item index context.
- Added `("POST", "/commands/batch")` in `src/api.rs` with `MAX_API_BATCH_SIZE = 500`:
  - Returns `503` when `writer_control.is_paused() || breaker.is_open()` (matching `POST /commands`).
  - Returns `400` on malformed, empty, or oversized payloads.
  - Calls `repo.enqueue_commands_batch(&envelopes)` directly (single Postgres `UNNEST` transaction, zero 5 ms micro-batcher wait).
  - Returns `202 Accepted` with `{ "status": "accepted", "count": N, "results": [{ "command_id": ..., "status": "accepted" | "duplicate" | "rejected", "error": ... }] }`.
- Left `POST /commands` (with the micro-batcher) untouched for single-command callers.

## Verification commands and results

- `git checkout -b feat/post-commands-batch` — exit code 0.
- `cargo test --lib` — exit code 0; `23 passed; 0 failed; 0 ignored`.
- Not yet run: live PostgreSQL/RabbitMQ integration test or 20k/10k benchmark against `POST /commands/batch`.

## Full Final Response

Implemented **`POST /commands/batch`** on branch `feat/post-commands-batch`:

- **[commands.rs](file:///home/antigravity/arksocial/ledger-core/src/commands.rs):** Added `parse_api_command_batch(payload, max_batch)` supporting both `CommandEnvelope` (non-nil `command_id`) and legacy `LedgerCommand` (deterministic `command_hash`), rejecting empty, oversized, and malformed items with index-specific error messages. Added 2 unit tests.
- **[api.rs](file:///home/antigravity/arksocial/ledger-core/src/api.rs):** Added `POST /commands/batch` (`MAX_API_BATCH_SIZE = 500`) that respects pause/circuit-breaker backpressure (`503`), calls `repo.enqueue_commands_batch(&envelopes)` directly (bypassing the 5 ms single-command micro-batcher), and returns `202` with per-item `accepted` / `duplicate` / `rejected` status.
- **`POST /commands`** remains unchanged for single-command callers.

**Verification:**
- `cargo test --lib` passed (`23 passed; 0 failed; 0 ignored`).
- Recorded in `agent-conv/2026-12-30T10-39-36Z-post-commands-batch.md`.

Let me know if you want me to commit/push this branch, run a live DB/RMQ test, or move straight to **Step 2 (contiguous-run batching in `src/queue.rs`)**.
