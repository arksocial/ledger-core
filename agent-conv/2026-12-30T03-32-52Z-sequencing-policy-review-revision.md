# Sequencing policy review revision

## Request

"yes please" — approval to revise draft PR #25 after the read-only architecture review. The work is documentation only; implementation remains unapproved.

## Files changed

- `docs/consumer-sequencing-design.md` — revised sequence allocation, migration, consumer outcome, replay, failure-recovery, and verification requirements.
- `docs/sequencing-policies.md` — revised retry classification, durable resolution, strict-order/terminal-skip options, replay restrictions, cutover reconciliation, and approval gates.
- `agent-conv/2026-12-30T03-32-52Z-sequencing-policy-review-revision.md` — this record.
- No implementation, configuration, migration, or generated files were changed.

## Summary

- Made strict ordering the recommended default: a failed sequence blocks later execution until an operator resolves it.
- Kept terminal skip as a separately approved option and prohibited old-sequence replay after watermark advancement.
- Disabled existing DLQ replay and skipped-outbox replay in sequenced mode until a replay protocol defines ordering and idempotency mapping.
- Required durable sequence outcomes for missing sequences, malformed payloads, and sequence metadata, with a defined consumer resolution path.
- Required legacy reconciliation and an explicit initial consumer watermark; `sent` status alone is not treated as proof of execution.
- Required duplicate-safe sequence allocation, durable publish-attempt tracking, separate relay fencing, and sequence-ordered relay fetching.
- Added failure-injection and migration verification requirements for the corrected protocols.

## Verification performed

- Read-only review of PR #25 and the current enqueue, relay, consumer, receipt, DLQ replay, and writer-leadership paths.
- `git diff --check` — passed after the documentation revision.
- No Rust tests, benchmarks, migrations, or implementation checks were run because this change is documentation only.

## Full final response

The review found that the original proposal was not ready for implementation approval. The main blockers were:

1. **Replay ordering:** `S < next_sequence` duplicate handling conflicted with existing DLQ replay, which preserves the original message headers and payload (`src/admin.rs:103-115`) and can execute a permanent-failure replay (`src/db.rs:482-492`). Skipped-outbox replay also lacked a state transition because `command_outbox.command_id` is a primary key and enqueue uses `ON CONFLICT DO NOTHING` (`migrations/0011_failsafe_commands.sql:2`, `src/db.rs:307-340`).
2. **Missing-sequence resolution:** the consumer algorithm had no specified way to discover a durable skip outcome when sequence `N` was never published (`docs/consumer-sequencing-design.md:59-65` in the reviewed version). Malformed payloads also lacked a durable sequence-level outcome in the current parse-error path (`src/queue.rs:116-121`).
3. **Migration initialization:** the proposal did not define the initial `consumer_state.next_sequence` or reconcile existing sent, pending, and receipt states (`docs/consumer-sequencing-design.md:37-41,86-93` in the reviewed version).
4. **Allocator gaps:** incrementing the allocator before a conflict-prone insert could consume a committed sequence without inserting a row when the current duplicate enqueue path commits (`src/db.rs:303-340`).
5. **Retry and relay ownership:** publish attempts needed durable storage across relay restarts, and relay skip writes needed fencing separate from writer leadership (`src/main.rs:45-59`, `src/db.rs:201-223`, `docs/relay-confirmation-pipeline-design.md:29-41`).
6. **Relay order:** the current pending-outbox query uses `created_at, command_id`, which can differ from sequence order under concurrent intake (`src/db.rs:343-362`).

The revision addresses these by making strict-order blocking the recommended default, requiring explicit approval for terminal skip and replay, requiring durable sequence outcomes and consumer resolution, defining migration reconciliation and initial-watermark rules, making allocator duplicate handling gap-safe, requiring durable publish attempts and relay fencing, and requiring sequence-ordered relay fetching.

**Implementation remains blocked.** The remaining approval decisions are strict-order versus terminal-skip semantics, DLQ/skipped-command replay, legacy migration reconciliation, durable publish-attempt tracking, and relay fencing. No policy in this record is represented as approved production configuration.
