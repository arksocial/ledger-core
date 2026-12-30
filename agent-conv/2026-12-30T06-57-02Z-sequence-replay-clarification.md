# Same-sequence replay clarification

## Request

Review updated draft PR #25 and request clarification of the strict-order same-sequence operator replay policy before implementation.

## Files changed

- `docs/sequencing-policies.md` — defines the separate same-sequence administrative replay protocol, its preconditions, atomic state transitions, publication rules, consumer completion, failure handling, and approval gate.
- `docs/consumer-sequencing-design.md` — links to the protocol, requires resolution checks before execution, and adds replay verification coverage.
- `agent-conv/2026-12-30T06-57-02Z-sequence-replay-clarification.md` — this record.
- No implementation, configuration, migration, or generated files were changed.

## Summary

- Defined same-sequence replay as a separate fenced administrative operation, not the existing DLQ replay or normal enqueue path.
- Required the watermark to remain at sequence `N`, matching command identity, no prior terminal receipt, and valid writer/relay fencing before replay.
- Required an atomic transition to `replay_requested`, controlled publication with the original sequence and payload, and atomic ledger/receipt/watermark completion.
- Required rejection of same-sequence replay after the watermark advances.
- Required pending resolutions to suppress normal relay publication and automatic consumer execution so late original deliveries cannot bypass the strict-order block.
- Kept terminal skip, DLQ replay, skipped-outbox replay, migration, and relay fencing as separate approval gates.

## Verification performed

- `git diff --check` — passed after the documentation revision.
- Reviewed the final replay and consumer-algorithm sections for consistency with the strict-order policy.
- No Rust tests, benchmarks, migrations, or implementation checks were run because this change is documentation only.

## Full final response

PR #25 now defines same-sequence operator replay as an explicit administrative protocol. It requires the consumer watermark to equal the failed sequence, a pending durable resolution, matching command ID and payload hash, no prior terminal outcome, and valid fencing. The operator request atomically enters `replay_requested`; controlled publication retains the original sequence and payload; and the consumer completes the ledger/receipt/resolution and watermark update atomically. Replay is rejected after the watermark advances.

The revision also closes a related crash window: a pending resolution suppresses normal relay publication and automatic consumer execution, so a late original delivery cannot execute past the strict-order block. Existing DLQ replay and skipped-outbox replay remain disabled pending separate approval.

**Implementation remains unapproved.** The remaining decisions are strict-order versus terminal-skip semantics, approval of the same-sequence replay protocol, any separate DLQ/skipped-command replay protocol, legacy migration reconciliation, durable publish-attempt tracking, and relay fencing.
