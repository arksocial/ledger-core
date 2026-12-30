# High-throughput single-writer principles and PR #16 closure

## User request

The user clarified that ledger-core is intended to be a high-performance, high-throughput single-writer ledger engine. They asked to add critical principles to the agent instructions and then cancel PR #16.

The discussion identified that rejecting duplicate account entries was an incorrect proposed fix. A single-writer execution model serializes command execution; it does not require account uniqueness within an atomic journal. The real posting-path concern is the interaction between aggregate account-delta validation and per-entry intermediate balance validation, together with the meaning of per-entry balance snapshots.

## Files changed

- `AGENTS.md` — added a dedicated **High-throughput single-writer design** section.
- No application source code was changed in this task.

## Summary

The agent instructions now explicitly state:

- The intended performance model is a globally fenced, high-throughput single writer.
- Command batching and journal composition are separate concepts with separate atomicity and retry boundaries.
- Multiple entries may legitimately reference the same account; duplicate account references must not be rejected merely to simplify implementation.
- Account-level deltas should be aggregated for validation and balance mutation while preserving original journal lines and audit order.
- The complete atomic journal's resulting account state is authoritative unless an explicit contract requires intra-journal constraints.
- The semantics of per-entry snapshots such as `balance_after` must be defined and kept deterministic; implementation details must not accidentally impose intermediate availability checks.
- Arithmetic remains checked; deterministic lock ordering and minimal repeated database work are required.
- Performance work must measure the complete writer pipeline and report throughput, p50/p95/p99 latency, batch wait, transaction duration, contention, resource use, and recovery behavior.
- Throughput must not weaken fencing, atomicity, idempotency, balanced journals, currency safety, or durable receipts.
- Premature partitioning or multiple writers should be avoided until measurements demonstrate a need.

PR #16 was closed without merging. Its body records why the duplicate-account rejection was incorrect and what a future fix must investigate.

## Verification

- Read the current `AGENTS.md` on `docs/ledger-engine-primitives-boundary` before editing.
- Updated `AGENTS.md` successfully; GitHub returned commit `fbf92378a526057bc91d6fb182ea8d71ce9a0d2e`.
- Closed PR #16 successfully; GitHub reports state `closed`, `merged=false`.
- No Rust tests, formatting, clippy, benchmarks, or integration tests were run because this task changed agent documentation and PR state only.

## Full final response

Updated `AGENTS.md` with explicit high-throughput single-writer principles, including the distinction between command batching and journal composition, support for repeated account references, aggregate final-state validation, preservation of journal detail, balance snapshot semantics, checked arithmetic, deterministic locking, and measurement-driven optimization.

PR #16 is closed without merging: https://github.com/arksocial/ledger-core/pull/16

The duplicate-account rejection was the wrong fix. It treated a journal-shape concern as an invariant, while the real issue needs to be investigated in the posting path: aggregate final-balance validation versus per-entry intermediate validation, and the contract for `balance_after`.

No application code was changed and no tests or benchmarks were claimed as run.
