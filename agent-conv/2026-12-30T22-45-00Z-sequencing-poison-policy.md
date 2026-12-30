# Consumer sequencing: poison-message policy proposal

- **Recorded at:** 2026-12-30T22:45:00Z (UTC); revised same session after review.
- **User request:** "oke please" — approved proceeding with the next follow-up: the consumer sequencing poison-message policy decision (the design gate blocking safe relay confirmation pipelining). After the draft was reviewed, the user approved revising the proposal.
- **Files changed:**
  - `docs/sequencing-poison-message-policy.md` — new design proposal (no implementation), revised from an operator-in-the-loop draft to a permanent-failure policy.
  - This conversation record.
- **No production code changed.**

## Summary

Drafts the poison-message policy required by `docs/consumer-sequencing-design.md` before sequenced mode can be implemented.

**Revision note:** the first draft proposed an operator-in-the-loop `needs_operator` state (watermark stalls until a human resolves). Review found this permits indefinite head-of-line blocking, which conflicts with AGENTS.md ("prevent poison commands from creating … indefinite head-of-line blocking"). The proposal was revised to a **permanent-failure policy**: bounded relay retry → durable permanent-failure receipt + DLQ routing + alert metrics → watermark advances. This is identical to the engine's existing permanent-failure semantics (`202` accepted ≠ executed; failures surface via receipts, DLQ, metrics), needs no new operator endpoint, and preserves ordering (DLQ replays get a new sequence; command-id idempotency prevents double effects).

## Decision requested

Approval of the revised policy and its three gates: (1) permanent-failure outcome (receipt + DLQ + metrics) for unpublishable sequences with watermark advance, (2) replay-via-new-sequence semantics for DLQ replay, (3) reorder-buffer/backpressure behavior during the bounded retry window. If not acceptable, the alternative is to keep strict sequential (non-pipelined) relay confirmation.

## Verification

- Documentation-only change; no build, test, lint, or benchmark commands were run.
