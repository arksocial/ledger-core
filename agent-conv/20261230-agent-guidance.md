# Agent guidance update

- **Request:** “oke repull all updates and push this to agents.md”
- **Repository:** `arksocial/ledger-core`
- **Branch:** `main`
- **Files changed:**
  - `AGENTS.md`
  - `agent-conv/20261230-agent-guidance.md` (this record)

## Summary

Refetched the current `AGENTS.md` from the latest `main` branch before editing. The latest main history included the merged architecture/correctness review (PR #14) and the previously recorded independent ledger review suggestions.

Expanded `AGENTS.md` with agent guidance covering:
- Engineering principles and how to distinguish verified facts from assumptions.
- Ledger/accounting invariants and immutable accounting history.
- Global single-writer enforcement, fencing, and concurrency.
- FX valuation lifecycle and other financial operation sequences.
- At-least-once delivery, idempotency, crash windows, retries, and recovery.
- Failure-injection, integration, concurrency, and lifecycle testing.
- Critical review, evidence-based performance work, and operational visibility.
- A structured Understand → Trace → Challenge → Design → Implement → Verify → Report workflow.

The existing conversation-recording requirements were preserved.

## Verification

- Refetched `AGENTS.md` from `main` before editing: successful.
- Updated `AGENTS.md` using the fetched blob SHA: GitHub accepted the update.
- Refetched `AGENTS.md` after the update: successful; the returned content contains the new guidance.
- Commit updating `AGENTS.md`: `5adbf9163ff61e527d1331e10f574079deccb6f5`.
- No application code, schema, or runtime configuration changed.
- No build, test, lint, or benchmark was run; this was a documentation-only change.

## Full final response

Updated and pushed the expanded agent guidance to `main`.

- [AGENTS.md](https://github.com/arksocial/ledger-core/blob/main/AGENTS.md)
- Commit: [5adbf916](https://github.com/arksocial/ledger-core/commit/5adbf9163ff61e527d1331e10f574079deccb6f5)

I refreshed the current file first and preserved its existing conversation-recording rules. The new guidance covers ledger invariants, global single-writer enforcement, FX lifecycle correctness, distributed failure handling, testing/verification discipline, critical review, performance, and the agent workflow.

This was documentation-only. No application tests or benchmarks were run.
