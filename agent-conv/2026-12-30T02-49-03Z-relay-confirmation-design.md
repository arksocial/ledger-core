# Relay confirmation pipeline design

## Request

"yes please" — approval to prepare the publisher-confirmation pipeline design before implementing the next relay optimization.

## Files changed

- `docs/relay-confirmation-pipeline-design.md` — design-only proposal covering ordering, relay leadership, failure handling, configuration, migration, tests, and rollout.
- `agent-conv/2026-12-30T02-49-03Z-relay-confirmation-design.md` — this record.
- No relay implementation, configuration, migration, or generated files were changed.

## Summary

- Inspected the current sequential publish/confirmation path in `src/outbox.rs:176-207` and batched status flushing in `src/outbox.rs:288-306`.
- Inspected Lapin 2.5.5 confirmation behavior: `basic_publish` returns a `PublisherConfirm` after the frame write, and multiple confirmations can be pending on one channel.
- Identified a critical prerequisite: `pending_outbox` has no claim or relay leadership check (`src/db.rs:343-363`), so multiple relay processes can currently publish the same rows.
- Recommended a separate database-backed relay lease rather than reusing writer leadership, with fenced status updates and a drain-before-rollout procedure.
- Proposed sequential publish-frame calls on one channel, ordered confirmation collection, a contiguous confirmed-prefix flush policy, finite timeouts, and count plus byte bounds.
- Found a critical ordering blocker during implementation review: later commands can execute before an earlier failed command is retried, even with a relay lease and contiguous-prefix status updates. The attempted implementation was reverted and no implementation changes remain in this branch.

## Design decisions and trade-offs

- **Ordering:** one active relay and one AMQP channel are required for the proposed guarantee. Multiple channels or concurrent publishers are excluded.
- **Failure handling:** only the contiguous confirmed prefix is marked sent. The failed, timed-out, and later rows remain pending for ordered recovery.
- **Compatibility:** the initial in-flight default is `1`; `8`, `16`, and `32` require controlled A/B measurement before production enablement.
- **Migration:** the only proposed schema change is a separate `relay_leadership` table. Command and outbox schemas remain unchanged.
- **Delivery:** at-least-once behavior and idempotency remain mandatory; no exactly-once claim is made.

## Verification performed

- Read the current relay, repository, writer-leadership, migration, and Lapin confirmation implementations.
- Confirmed the current relay has no relay leadership or cross-process ordering mechanism.
- Documentation-only change remains in the branch; no Rust tests, benchmark, migration, or implementation check is claimed for the final design.
- An implementation attempt was stopped and reverted after identifying the execution-order blocker. No implementation changes remain in this branch.
- `git diff --check` and final diff review are recorded in the delivery commit.

## Full final response

The original design proposed bounded confirmation pipelining without concurrent publish calls. Review found that a relay lease and ordered confirmation collection do **not** solve execution ordering during failures: later commands can execute before an earlier failed command is retried. The attempted implementation was reverted, and no implementation changes remain in this branch.

**Implementation is blocked.** The required decision is whether to design a consumer-side sequence/reorder protocol or retain sequential confirmations. A relay lease alone is insufficient. Any later implementation must also address timeout, nack, returned-message, publish-error, pause, database-error, crash, migration, compatibility, and benchmark behavior.

Prioritized next step: review [the corrected design](../docs/relay-confirmation-pipeline-design.md) and choose the ordering mechanism before any relay code or migration is changed.
