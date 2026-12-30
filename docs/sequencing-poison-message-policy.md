# Consumer sequencing: poison-message policy proposal

**Status:** proposal for approval; design only, not approved for implementation.

**Companion to:** [Consumer sequencing design](consumer-sequencing-design.md), which lists the poison-message policy as a required decision before implementation.

## Problem

In sequenced mode, the consumer watermark can only advance past sequence `N` when `N` has a durable outcome. If the relay cannot publish `N`, `N` can remain pending forever:

- **Waiting forever** → indefinite head-of-line blocking: every later command is blocked behind `N`.
- **Silently skipping** → data loss without an auditable outcome.

Two distinct failure classes must be handled differently:

- **Poison messages** — a specific message that can never be routed or parsed (unroutable, malformed payload).
- **Broker-wide outages** — transient infrastructure unavailability affecting all publishing.

## Requirements

- **Bound retries and prevent indefinite head-of-line blocking** (AGENTS.md), while preserving required command ordering.
- **No silent data loss:** every non-executed command gets a durable, auditable outcome.
- **Preserve idempotency and exactly-once accounting effects.**
- **Consistent with existing failure semantics:** API `202` means *accepted*, not *executed*; failures surface via receipts, DLQ, and metrics.
- **Do not convert transient infrastructure outages into permanent command failures:** broker-wide outages continue through the existing circuit-breaker and failsafe-pause path (intake backpressure with `503`), not the DLQ.

## Proposed policy (permanent failure with durable audit, scoped to poison messages)

1. **Bounded automatic retry.** The relay retries publishing `N` with the existing bounded retry/backoff (`MAX_RETRIES`, `RETRY_BACKOFF_MS`). While retrying, the consumer buffers later sequences in the bounded reorder buffer and the watermark stays at `N`.
2. **Failure classification.**
   - **Poison message** (permanently unroutable or malformed): after the retry budget is exhausted, record a durable **permanent-failure receipt** for `N` (with the error), route the message to the **DLQ**, and emit alert-ready metrics (permanent publish-failure count, DLQ depth, oldest age). The outbox row is marked so it is not republished in a loop.
   - **Broker-wide outage:** handled by the existing **circuit breaker and failsafe pause** — publishing pauses and API intake returns `503` backpressure. Valid commands are **not** DLQ'd because of a transient outage; they remain pending in the outbox and publish when the broker recovers.
3. **Watermark advances (poison case only).** For a poison message, the consumer advances past `N` with the durable failure outcome committed atomically with the watermark update (the same atomicity rule as every other outcome). Later sequences proceed in order — no head-of-line blocking. During a broker-wide outage the watermark simply waits, as today.
4. **Replay.** DLQ replay follows the existing confirmed replay path and receives a **new sequence** through the router; command-id idempotency ensures the command cannot mutate the ledger twice. Operators reconcile via receipts, DLQ, and metrics — identical to any permanent failure today.
5. **Recovery.** On restart, the relay and consumer reconcile outbox and DLQ state; no sequence is left pending without a durable outcome.

## Why this fits

- **Identical failure semantics to existing permanently failing commands** (`202` accepted → permanent receipt → DLQ → replayable) for poison messages. No new operator endpoint or state machine.
- **No silent loss:** receipt + DLQ + metrics make every non-executed command auditable.
- **No indefinite blocking:** bounded retry, then advance for poison messages; broker outages use the existing pause model.
- **Ordering preserved:** later commands execute in sequence order; replays get new sequences.

## Known limitation (explicit)

**Replay ordering.** A replayed command receives a new, later sequence, so it executes *after* commands that originally followed it. Cross-command dependencies (for example, a hold replayed after its release) can therefore behave differently than the original intent. This is an inherent at-least-once trade-off; operators must consider command dependencies when replaying from the DLQ.

## Trade-offs (explicit, for approval)

- A command accepted by the API may end in the DLQ without having executed (poison case) — the same as existing permanent failures; callers must rely on receipts and metrics, not just `202`.
- The poison outcome is **automatic** (no operator confirmation), consistent with existing permanent-failure handling; the audit trail and replay path provide the safety net.
- Broker-wide outages deliberately do **not** produce permanent failures; availability is preserved through pause/backpressure instead.

## Approval gates

1. Approve the permanent-failure outcome (receipt + DLQ + metrics) for poison messages, with watermark advance — scoped so broker-wide outages are not DLQ'd.
2. Approve replay-via-new-sequence semantics and acknowledge the replay-ordering limitation.
3. Approve reorder-buffer/backpressure behavior during the bounded retry window.

If these semantics are not acceptable, the alternative is to keep strict sequential (non-pipelined) relay confirmation, which does not have this problem.

## Follow-up (separate change)

External callers currently have no API to learn a command's outcome (no `GET /commands/{command_id}` receipt/status query). Adding one would make the accepted-versus-executed model usable for bank-system integrations; it is independent of this policy and can be implemented separately.
