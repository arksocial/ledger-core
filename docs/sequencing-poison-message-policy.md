# Consumer sequencing: poison-message policy proposal

**Status:** proposal for approval; design only, not approved for implementation.

**Companion to:** [Consumer sequencing design](consumer-sequencing-design.md), which lists the poison-message policy as a required decision before implementation.

## Problem

In sequenced mode, the consumer watermark can only advance past sequence `N` when `N` has a durable outcome. If the relay cannot publish `N` — broker outage, unroutable message, malformed payload — `N` can remain pending forever:

- **Waiting forever** → indefinite head-of-line blocking: every later command is blocked behind `N`.
- **Silently skipping** → risk of data loss: a command is accepted by the API (`202`) but never executed, with no auditable outcome.

Neither extreme is acceptable for a ledger engine.

## Requirements

- **No silent data loss:** a sequence must never be skipped without a durable, auditable outcome.
- **No indefinite automatic stall:** bounded automatic retry, then explicit operator involvement.
- **Consistent with the existing failsafe model:** pause + confirmed operator resume, already used for reconciliation drift and circuit breaking.
- **Preserve idempotency and exactly-once accounting effects.**

## Proposed policy (hybrid, operator-in-the-loop)

1. **Bounded automatic retry.** The relay retries publishing `N` with the existing bounded retry/backoff (`MAX_RETRIES`, `RETRY_BACKOFF_MS`). While retrying, the consumer buffers later sequences in the bounded reorder buffer and the watermark stays at `N`.
2. **Needs-operator state.** After the retry budget is exhausted, the relay marks the outbox row `status = 'needs_operator'`, records the last error, and exposes alert-ready metrics (`needs_operator` depth and oldest age). The consumer does **not** advance the watermark past `N`; later sequences remain buffered (bounded) or are backpressured.
3. **Operator resolution** through a confirmed endpoint (same confirmation model as `/failsafe/resume`):
   - `POST /sequences/resolve` with `{"sequence": N, "confirm": true, "action": "republish" | "skip"}`:
     - **republish:** the operator fixes the cause (broker health, payload); the relay republishes `N` with the same sequence; on confirmed publish the row becomes `sent` and the consumer executes normally.
     - **skip:** the operator explicitly accepts the loss; the row becomes `skipped` with operator identity and reason; the consumer advances the watermark past `N` and records a durable `skipped` receipt so the skip is auditable. Requires `confirm: true`.
4. **Recovery.** On restart, the relay reconciles `needs_operator` rows and re-alerts; the watermark never auto-advances past an unresolved sequence.
5. **Observability.** `needs_operator` depth and oldest-row age are exposed on `/metrics` as alert-ready metrics.

## Trade-offs (explicit, for approval)

- **Head-of-line blocking until the operator resolves:** an explicit availability trade-off, the same model the engine already uses for failsafe pause. Later commands wait rather than being silently dropped or executed out of order.
- **No automatic data loss:** skips require a confirmed operator action with an auditable receipt.

## Approval gates

1. Approve the `needs_operator` state and the rule that the watermark never auto-advances past an unresolved sequence (no auto-skip).
2. Approve confirmed skip semantics: auditable, operator-identified, `confirm: true`.
3. Approve reorder-buffer/backpressure behavior while stalled.

If these semantics are not acceptable, the alternative is to keep strict sequential (non-pipelined) relay confirmation, which does not have this problem.
