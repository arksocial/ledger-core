# Sequencing policy addendum

## Request

"oke please" — approval to draft the poison-message and legacy-drain policies required before implementation testing.

## Files changed

- `docs/sequencing-policies.md` — proposed retry, durable skip/failure, replay, queue-drain, compatibility, and rollback policies.
- `docs/consumer-sequencing-design.md` — links to the policy addendum.
- `agent-conv/2026-12-30T03-17-48Z-sequencing-policies.md` — this record.
- No implementation, configuration, migration, or generated files were changed.

## Summary

- Defined transient versus permanent publish failures and bounded retry requirements.
- Required a durable skipped/failed outcome with command ID, payload hash, sequence, error classification, and attempt count before the consumer watermark can advance.
- Required retained outbox payloads for audit and operator replay, with no silent deletion or automatic reprocessing.
- Defined queue drain, unified producer/consumer deployment, unsequenced-producer restrictions, and roll-forward preference for rollback.
- Identified verification and approval gates for retry limits, skip semantics, compatibility, and failure-injection testing.

## Verification performed

- Documentation-only change; no Rust tests, benchmark, migration, or implementation check is claimed.
- `git diff --check` and final diff review are recorded in the delivery commit.

## Full final response

The addendum proposes bounded retries followed by a durable, operator-visible skipped/failed outcome. The consumer watermark advances only after that outcome is committed; if it cannot be persisted, the row remains pending and operations are blocked for intervention. Original command IDs and payloads are retained for idempotent replay.

The compatibility policy requires draining old messages, deploying sequenced producer and consumer components together, rejecting or migrating unsequenced producers, and preferring roll-forward over mixed-version rollback.

**These policies are proposals, not approved implementation settings.** Review [the policy addendum](../docs/sequencing-policies.md) and approve or revise the retry, skip, replay, drain, and rollback policies before implementation testing.
