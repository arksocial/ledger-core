# Consumer sequencing: poison-message policy proposal

- **Recorded at:** 2026-12-30T22:45:00Z (UTC)
- **User request:** "oke please" — approved proceeding with the next follow-up: the consumer sequencing poison-message policy decision (the design gate blocking safe relay confirmation pipelining).
- **Files changed:**
  - `docs/sequencing-poison-message-policy.md` — new design proposal (no implementation).
  - This conversation record.
- **No production code changed.**

## Summary

Drafts the poison-message policy required by `docs/consumer-sequencing-design.md` before sequenced mode can be implemented. Proposes a hybrid operator-in-the-loop policy: bounded automatic relay retry, then a durable `needs_operator` outbox state with alerting; the consumer watermark never auto-advances past an unresolved sequence (no silent skip, no infinite automatic stall). Resolution is via a confirmed endpoint: republish (same sequence, after the cause is fixed) or an auditable operator-confirmed skip. Explicitly framed as the same availability trade-off as the existing failsafe pause + confirmed resume model.

## Decision requested

Approval of the policy direction and its three gates: (1) `needs_operator` state with no auto-skip, (2) confirmed auditable skip semantics, (3) reorder-buffer/backpressure behavior while stalled. If not acceptable, the alternative is to keep strict sequential relay confirmation.

## Verification

- Documentation-only change; no build, test, lint, or benchmark commands were run.
