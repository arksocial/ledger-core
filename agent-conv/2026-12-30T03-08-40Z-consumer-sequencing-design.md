# Consumer sequencing design

## Request

The user selected **Design consumer sequencing** after review found that relay-only confirmation pipelining can violate command order during failures.

## Files changed

- `docs/consumer-sequencing-design.md` — design-only protocol for transactional sequence allocation, durable consumer watermark, reorder buffering, failure recovery, migration, and tests.
- `docs/relay-confirmation-pipeline-design.md` — links to the selected consumer-sequencing design and retains the relay-ordering blocker.
- `agent-conv/2026-12-30T03-08-40Z-consumer-sequencing-design.md` — this record.
- No implementation, configuration, migration, or generated files were changed.

## Summary

- Reviewed `CommandEnvelope`, outbox schema, API enqueue path, consumer acknowledgement/retry flow, and regular-post batch execution.
- Identified why a simple next-sequence buffer is insufficient: sequence gaps, independent acknowledgements, crashes, and poison messages can cause reordering or indefinite blocking.
- Recommended a transactional singleton sequence allocator so rolled-back enqueues do not create committed gaps.
- Recommended a durable `next_sequence` watermark protected by the existing writer lease and updated atomically with ledger outcomes and receipts.
- Specified ordered buffering, duplicate handling, bounded memory, legacy-message drain, poison-message policy requirements, and failure-injection tests.

## Verification performed

- Read the current command, outbox, API, queue, repository, and migration implementations.
- Confirmed the current consumer acknowledges deliveries independently and the outbox has no sequence metadata.
- Documentation-only change; no Rust tests, benchmark, migration, or implementation check is claimed.
- `git diff --check` and final diff review are recorded in the delivery commit.

## Full final response

The selected design uses a transactional sequence allocator and a durable consumer watermark. Out-of-order deliveries remain unacknowledged in a bounded buffer until preceding commands have durable outcomes. The watermark advances in the same transaction as the ledger mutation and receipt, making crash recovery and duplicate handling idempotent.

The design explicitly identifies two remaining approval gates: the poison-message/skip policy and legacy-message drain/compatibility policy. A relay lease alone is not sufficient, and no implementation is approved by this document.

Prioritized next step: review [the consumer-sequencing design](../docs/consumer-sequencing-design.md) and decide those policies before any code or migration is changed.
