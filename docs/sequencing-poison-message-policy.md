# Consumer sequencing: poison-message policy proposal

**Status:** proposal for approval; design only, not approved for implementation.

**Companion to:** [Consumer sequencing design](consumer-sequencing-design.md), which lists the poison-message policy as a required decision before implementation.

## Problem

In sequenced mode, the consumer watermark can only advance past sequence `N` when `N` has a durable outcome. If the relay cannot publish `N` — broker outage, unroutable message, malformed payload — `N` can remain pending forever:

- **Waiting forever** → indefinite head-of-line blocking: every later command is blocked behind `N`.
- **Silently skipping** → data loss without an auditable outcome.

## Requirements

- **Bound retries and prevent indefinite head-of-line blocking** (AGENTS.md), while preserving required command ordering.
- **No silent data loss:** every non-executed command gets a durable, auditable outcome.
- **Preserve idempotency and exactly-once accounting effects.**
- **Consistent with existing permanent-failure semantics:** API `202` means *accepted*, not *executed*; failures surface via receipts, DLQ, and metrics.

## Proposed policy (permanent failure with durable audit)

1. **Bounded automatic retry.** The relay retries publishing `N` with the existing bounded retry/backoff (`MAX_RETRIES`, `RETRY_BACKOFF_MS`). While retrying, the consumer buffers later sequences in the bounded reorder buffer and the watermark stays at `N`.
2. **Permanent failure outcome.** After the retry budget is exhausted, the relay records a durable **permanent-failure receipt** for `N` (with the publish error), routes the message to the **DLQ**, and emits alert-ready metrics (permanent publish-failure count, DLQ depth, oldest age). The outbox row is marked so it is not republished in a loop.
3. **Watermark advances.** The consumer advances past `N` with the durable failure outcome committed atomically with the watermark update (the same atomicity rule as every other outcome). Later sequences proceed in order — no head-of-line blocking.
4. **Replay.** DLQ replay follows the existing confirmed replay path and receives a **new sequence** through the router; command-id idempotency ensures the command cannot mutate the ledger twice. Operators reconcile via receipts, DLQ, and metrics — identical to any permanent failure today.
5. **Recovery.** On restart, the relay and consumer reconcile outbox and DLQ state; no sequence is left pending without a durable outcome.

## Why this fits

- **Identical failure semantics to existing permanently failing commands** (`202` accepted → permanent receipt → DLQ → replayable). No new operator endpoint or state machine.
- **No silent loss:** receipt + DLQ + metrics make every non-executed command auditable.
- **No indefinite blocking:** bounded retry, then advance.
- **Ordering preserved:** later commands execute in sequence order; replays get new sequences.

## Trade-offs (explicit, for approval)

- A command accepted by the API may end in the DLQ without having executed — the same as existing permanent failures; callers must rely on receipts and metrics, not just `202`.
- The outcome is **automatic** (no operator confirmation), consistent with existing permanent-failure handling; the audit trail and replay path provide the safety net.

## Approval gates

1. Approve the permanent-failure outcome (receipt + DLQ + metrics) for unpublishable sequences, with watermark advance.
2. Approve replay-via-new-sequence semantics for DLQ replay.
3. Approve reorder-buffer/backpressure behavior during the bounded retry window.

If these semantics are not acceptable, the alternative is to keep strict sequential (non-pipelined) relay confirmation, which does not have this problem.
