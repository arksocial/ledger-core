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

## Design decisions and trade-offs

- **Ordering:** one active relay and one AMQP channel are required for the proposed guarantee. Multiple channels or concurrent publishers are excluded.
- **Failure handling:** only the contiguous confirmed prefix is marked sent. The failed, timed-out, and later rows remain pending for ordered recovery.
- **Compatibility:** the initial in-flight default is `1`; `8`, `16`, and `32` require controlled A/B measurement before production enablement.
- **Migration:** the only proposed schema change is a separate `relay_leadership` table. Command and outbox schemas remain unchanged.
- **Delivery:** at-least-once behavior and idempotency remain mandatory; no exactly-once claim is made.

## Verification performed

- Read the current relay, repository, writer-leadership, migration, and Lapin confirmation implementations.
- Confirmed the current relay has no relay leadership or cross-process ordering mechanism.
- Documentation-only change; no Rust tests, benchmark, migration, or implementation check was run for this design.
- `git diff --check` and final diff review are recorded in the delivery commit.

## Full final response

The design proposes bounded confirmation pipelining without concurrent publish calls. It preserves sequential frame writes and settles confirmations in publish order, while flushing only a contiguous confirmed prefix. A separate relay lease is a **prerequisite**, because the current code does not prevent multiple relay processes from publishing the same pending rows.

The design also defines timeout, nack, returned-message, publish-error, pause, database-error, and crash behavior. It keeps mandatory routing, confirmations, receipts, fencing, and idempotency intact. Initial configuration preserves sequential behavior with in-flight `1`; higher values require A/B benchmark evidence.

**Implementation is not approved yet.** The required decisions are:

1. Approve the separate relay lease or choose another explicit global ordering mechanism.
2. Approve the contiguous-prefix failure policy and configuration bounds.
3. Approve implementation and the controlled `1`/`8`/`16`/`32` benchmark plan after review.

Prioritized next step: review [the design](../docs/relay-confirmation-pipeline-design.md) and make those decisions before any relay code or migration is changed.
