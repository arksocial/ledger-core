# Consumer sequencing: poison-message policy proposal

- **Recorded at:** 2026-12-30T22:45:00Z (UTC); revised twice same session after review.
- **User request:** "oke please" — approved proceeding with the next follow-up: the consumer sequencing poison-message policy decision (the design gate blocking safe relay confirmation pipelining). After the draft was reviewed, the user approved revising the proposal.
- **Files changed:**
  - `docs/sequencing-poison-message-policy.md` — new design proposal (no implementation), revised from an operator-in-the-loop draft to a permanent-failure policy.
  - This conversation record.
- **No production code changed.**

## Summary

Drafts the poison-message policy required by `docs/consumer-sequencing-design.md` before sequenced mode can be implemented.

**Revision note:** the first draft proposed an operator-in-the-loop `needs_operator` state (watermark stalls until a human resolves). Review found this permits indefinite head-of-line blocking, which conflicts with AGENTS.md ("prevent poison commands from creating … indefinite head-of-line blocking"). The proposal was revised to a **permanent-failure policy**: bounded relay retry → durable permanent-failure receipt + DLQ routing + alert metrics → watermark advances. This is identical to the engine's existing permanent-failure semantics (`202` accepted ≠ executed; failures surface via receipts, DLQ, metrics), needs no new operator endpoint, and preserves ordering (DLQ replays get a new sequence; command-id idempotency prevents double effects).

## Second revision (after further review)

Two refinements were requested and applied:

1. **Scope the permanent-failure outcome to poison messages only.** The problem statement originally lumped broker-wide outages with unroutable/malformed messages. The revised policy classifies failures: poison messages (permanently unroutable/malformed) get the permanent-failure receipt + DLQ outcome; broker-wide outages stay on the existing circuit-breaker + failsafe-pause path (intake `503` backpressure) so valid commands are not DLQ'd because of a transient outage.
2. **Document the replay-ordering limitation explicitly.** A replayed command receives a new, later sequence and therefore executes after commands that originally followed it; cross-command dependencies (e.g., hold replayed after release) can behave differently than original intent. This inherent at-least-once trade-off is now stated openly in the proposal.

## Decision requested

Approval of the revised policy and its three gates: (1) permanent-failure outcome (receipt + DLQ + metrics) for poison messages with watermark advance, scoped so broker-wide outages are not DLQ'd, (2) replay-via-new-sequence semantics with the replay-ordering limitation acknowledged, (3) reorder-buffer/backpressure behavior during the bounded retry window. If not acceptable, the alternative is to keep strict sequential (non-pipelined) relay confirmation.

## Verification

- Documentation-only change; no build, test, lint, or benchmark commands were run.
