# Implementation Plan: What to Do First

## Request

> based on what your suggestion before whats the plan we need to do first

## Files changed

- `agent-conv/2026-12-30T10-38-34Z-intake-batch-plan.md` (added conversation record)

## Summary of changes

Outlined a concrete, ordered implementation plan starting with `POST /commands/batch` (highest E2E impact since intake is ~90% of total time at `7b83ded`), followed by contiguous-run batching in `src/queue.rs` and targeted reliability/observability follow-ups. No source files were modified.

## Verification commands and results

- Plan drafted against the current repository state at `7b83ded`.

## Full Final Response

Since API intake is ~90% of total E2E time right now (`20.8s` of `23.2s` at `7b83ded`), the highest-ROI first step is **Plan 1: Add `POST /commands/batch`**.

### Step-by-Step Plan (Do First)

#### 1. `POST /commands/batch` in `src/api.rs` (+ small helper in `src/commands.rs`)
1. **Define request/response contract:**
   - Accept a JSON array of commands/envelopes (same formats as `POST /commands`), capped at a configurable max batch size (e.g., `MAX_BATCH_SIZE = 500`, keeping the `1 MiB` body limit in `src/api.rs:281`).
   - Return `202 Accepted` with `{ "status": "accepted", "count": N, "results": [{ "command_id": "...", "status": "accepted" | "duplicate" | "rejected", "error": ... }] }`.
2. **Validate before hitting Postgres:**
   - Parse every item using `commands::parse_api_command` (or envelope parser).
   - Reject malformed JSON or empty batches with `400`.
   - Reject batches exceeding the max size with `400`.
   - Handle duplicate `command_id`s *within the same request*: identical payload deduplicates cleanly; different payload returns a conflict error (`409`).
3. **Call `repo.enqueue_commands_batch(&envelopes)` directly:**
   - Check `writer_control.is_paused() || breaker.is_open()` first and return `503` if paused/open (same backpressure rule as `POST /commands`).
   - Bypass the single-task `spawn_intake_batcher` channel so batch callers get 1 DB commit immediately with zero 5 ms wait.
   - Keep `POST /commands` (with the micro-batcher) unchanged for single-command callers.
4. **Verify:**
   - Add unit tests for parsing, empty/oversized rejection, and in-batch duplicate detection.
   - Add an integration test verifying: fresh batch inserts, idempotent replay of the same batch, rejection of payload-hash mismatch, and `503` when paused.
   - Re-run the 20k/10k benchmark sending 100–500 commands per `POST /commands/batch` call and compare `tx_intake_s` and `tx_tps` against `863.70 tx/sec`.

---

### Follow-Up Steps (After `POST /commands/batch` Lands)
2. **Contiguous-run batching in `src/queue.rs`:**
   - Split mixed batches into contiguous `PostTransaction` runs (length `> 1`) vs. single non-`PostTransaction` commands so FIFO ordering stays exact while mixed traffic keeps batch throughput.
   - Only `basic_ack(multiple: true)` up to the last contiguous `Ok` delivery; tighten `complete_batch_delivery` transient handling so metrics, breaker, and `command_attempts` stay consistent.
3. **Quick hygiene & observability:**
   - Lazy reconnect for `api_connection` (`GET /metrics` and `POST /dlq/replay`).
   - `payload::text` in `src/outbox.rs` to drop double JSON serialization.
   - `outbox_pending_count` / `outbox_oldest_age_ms` on `GET /metrics`.
   - Split `src/db.rs` into submodules once the batch changes settle.

Say the word if you want me to create a task branch and start implementing **Step 1 (`POST /commands/batch`)**.
