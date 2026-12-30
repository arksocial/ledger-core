# Feedback on Proposed Intake, Consumer & Relay Optimizations

## Request

> wdyt about this 1. Add POST /commands/batch (highest impact, lowest risk)
> Clients send 50–500 commands in one HTTP request.
> The API calls enqueue_commands_batch directly — 1 DB commit per batch, zero 5 ms micro-batcher wait, and ~99% less HTTP/auth overhead.
> Keep POST /commands (with the micro-batcher) for single-command callers.
> 2. Batch-aware fallback in src/queue.rs
> Right now, if even 1 command in a 500-message batch is not PostTransaction (e.g. a CreateAccount or ReverseTransaction), the consumer drops the whole batch and runs all 500 commands 1-by-1.
> Fix: split/group contiguous PostTransaction runs so those still execute via execute_post_transaction_batch while non-PostTransaction commands execute sequentially in exact order.
> 3. Stop double-serializing in the outbox relay
> Right now, enqueue_commands_batch converts every command into serde_json::Value for jsonb, and publish_without_confirm serializes it back to bytes with serde_json::to_vec.
> Passing/storing raw JSON bytes (or using payload::text) avoids unnecessary heap allocations and JSON re-encoding on every message in the relay.

## Files changed

- `agent-conv/2026-12-30T10-37-37Z-feedback-on-three-optimizations.md` (added conversation record)

## Summary of changes

Provided a technical assessment of the three proposed optimizations (benefits, edge cases, and recommended priority). No source files were modified.

## Verification commands and results

- Read-only analysis against the current code at `7b83ded`.

## Full Final Response

All three are **solid, practical, and directly aligned with the current bottleneck** (`tx_intake_s` is ~90% of E2E time at `7b83ded`). Here is my take on each, plus a couple of edge cases to watch out for:

### 1. `POST /commands/batch` — **Strong yes (highest impact)**
This directly attacks the `20.8s` intake wall while keeping `POST /commands` untouched for single-command callers.
- **Caveats to design up front:**
  - **Atomicity / partial-success semantics:** Decide whether a single invalid command or payload-hash mismatch rejects the whole batch (400/409, all-or-nothing) or returns per-item results (e.g., `207 Multi-Status` / array of `{command_id, status, error}`). For ledger intake, per-item validation before the DB call + explicit response array (or strict all-or-nothing) prevents callers from guessing which commands were persisted.
  - **Body size & batch cap:** Right now `src/api.rs:281` caps request bodies at `1 MiB`, which is plenty for ~500 small commands—just enforce a clear max batch size (e.g., `500`) so one huge request can't blow memory or hold a DB transaction too long.
  - **Idempotency:** Keep the existing `command_id` / payload-hash rules consistent with `POST /commands`, and watch out for duplicate `command_id`s *within* the same HTTP batch request.

### 2. Batch-aware fallback in `src/queue.rs` — **Strong yes (low risk, high value for mixed traffic)**
Splitting a fetched batch into contiguous runs (`PostTransaction` runs vs. single non-`PostTransaction` commands) preserves **exact FIFO ordering** while eliminating the cliff where 1 `CreateAccount` or `ReverseTransaction` forces 499 `PostTransaction`s to fall back to 1-by-1 execution.
- **Caveats:**
  - Keep it simple: iterate through the batch and flush contiguous `PostTransaction` slices of length `> 1` through `execute_post_transaction_batch`, and run singletons/other command types through `process_single_delivery`.
  - Don't forget to preserve `basic_ack(multiple: true)` *only* when all deliveries up to that tag have succeeded (if an earlier delivery in the batch was nacked, don't `multiple: true` ack past it).
  - Also keep writer-leadership errors (`WriterNotLeader` / `WriterFenced`) short-circuiting cleanly so remaining deliveries are requeued.

### 3. Stop double-serializing in the outbox relay — **Good, but lowest priority of the three**
Selecting `payload::text` (instead of decoding `jsonb` into `serde_json::Value` and calling `serde_json::to_vec` in `src/outbox.rs:182`) is a clean, low-risk CPU/allocation win.
- **Caveat:**
  - In our earlier profiling (`2026-12-30T09-18-37Z-drain-phase-profiling.md`), the relay and broker weren't the bottleneck—intake was. So this is great hygiene and easy to do, just expect modest end-to-end gains compared to #1.
  - Also verify `payload::text` preserves exact JSON validity and doesn't break any tests inspecting `OutboxRecord.payload` as `serde_json::Value`.

### Recommended Order
1. **`POST /commands/batch`** (biggest E2E speedup right now)
2. **Contiguous-run batching in `src/queue.rs`** (protects throughput on realistic mixed workloads)
3. **`payload::text` in `src/outbox.rs`** (nice CPU/memory cleanup)
