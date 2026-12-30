# Outbox relay confirmation pipeline design

Status: **blocked design; implementation is not approved**.

The selected follow-up protocol is documented in [Consumer sequencing design](consumer-sequencing-design.md).

## Implementation blocker discovered during review

A relay lease and ordered confirmation collection are not sufficient for safe pipelining. If confirmation for sequence `N` fails after later messages have been published, those later commands can execute before sequence `N` is retried. Marking only a contiguous confirmed prefix as sent does not prevent that execution-order violation.

Therefore, the flow below is **not approved for implementation**. A safe pipelined design requires a consumer-side sequence/reorder protocol (or another explicit mechanism that prevents later execution until earlier failures are resolved). The alternative is to retain sequential confirmations. No implementation changes from the attempted pipelining work remain in this branch.

## Context and evidence

The merged relay currently publishes each record sequentially and waits for its broker confirmation before calling `mark_outbox_sent` or the batched status update (`src/outbox.rs:176-207`, `src/outbox.rs:288-306`). Phase measurements after status batching show publisher-confirmation wait is the largest remaining per-message relay cost.

Lapin 2.5.5 returns a `PublisherConfirm` after the publish frame write, while multiple confirmations can remain pending on one channel. This makes it possible to overlap broker confirmation waits without concurrently issuing publish calls. It does not, by itself, provide a cross-process ordering guarantee.

The current `pending_outbox` query has no claim or leadership check (`src/db.rs:343-363`). Multiple relay processes can therefore fetch and publish the same pending rows. Writer fencing protects ledger writers, but it is not a relay lease and must not be reused as one: relay availability is intentionally independent of writer leadership.

## Goals

- Overlap broker confirmation waits while preserving outbox order.
- Retain mandatory routing, persistent messages, publisher confirmations, and confirm-before-`sent` behavior.
- Bound memory, in-flight messages, confirmation waits, and database status batches.
- Preserve at-least-once delivery and existing idempotency protections; do not claim exactly-once delivery.
- Keep API intake and ledger-writer behavior independent of relay leadership.

## Critical prerequisite: one active relay publisher

Pipelining is not safe to enable for multi-relay deployment without a new ordering policy. The recommended prerequisite is a **separate database-backed relay lease**:

- Add a `relay_leadership` table with a singleton row, owner UUID, monotonically increasing fence token, expiry, and heartbeat, following the existing writer-leadership pattern in `migrations/0013_writer_leadership.sql` without sharing that row.
- Only the current relay leader fetches and publishes outbox records. Followers do not publish the same queue.
- Renew the lease while publishing and revalidate ownership and expiry before starting a publish batch and before the batched status update.
- The status update must revalidate the relay owner and fence token in the same database transaction. A stale or fenced relay must leave unconfirmed rows pending and re-enter election instead of marking them sent.
- Drain old relays before starting a fenced relay during rollout. Old binaries do not participate in the new election.

A consumer-side sequence/reorder buffer could permit multiple publishers, but it would require a command protocol and consumer changes and is not the recommended first step. Reusing writer leadership is explicitly rejected because relay and writer availability have different failure domains.

**Implementation remains blocked until this prerequisite is approved or an equivalent global ordering mechanism is chosen.**

## Proposed publish and confirmation flow

Use one AMQP channel per active relay and issue publish calls sequentially in the existing `created_at, command_id` order:

```text
fetch a bounded outbox batch
for each record in order:
    stop if pause/breaker requires it
    publish frame on the single channel
    store (sequence, command_id, PublisherConfirm) in an ordered in-flight list
    when the count or byte limit is reached, settle the oldest confirmation
settle remaining confirmations in sequence order
atomically mark only the contiguous confirmed prefix sent
```

Important distinctions:

- Awaiting `basic_publish` covers the frame write, not the broker confirmation. The design overlaps only the confirmation wait; it does not concurrently issue publish calls.
- Confirmation futures are retained in publish order and settled in that same order. A later confirmation must not allow an earlier row to remain unmarked while the later row is marked sent.
- The in-flight list is bounded by both message count and approximate payload bytes. The existing outbox fetch cap of 1,000 remains an outer bound, not a resource target.
- No database ledger transaction or account lock is held while waiting for broker confirmations.

## Failure and recovery semantics

Only a contiguous confirmed prefix is eligible for the batched `sent` update. If a failure occurs at sequence `N`, entries before `N` may be flushed after their confirmations are validated; entry `N` and every later entry remain `pending`, even if a later confirmation arrived. **This status policy alone does not prevent later commands from executing before the failed command is retried.** Consumer-side sequencing is required before this flow can be implemented safely.

| Condition | Required behavior |
|---|---|
| Ack with no returned message | Mark the entry confirmed and eligible for prefix flush. |
| Nack or mandatory returned message | Stop new publishes, flush only the earlier confirmed prefix, leave the failed and later rows pending, and reconnect. |
| Confirmation timeout or ambiguous result | Apply a finite deadline, close the channel to resolve pending confirmations, flush only the earlier confirmed prefix, and leave the timed-out and later rows pending. |
| Publish frame/write error | Stop new publishes, settle earlier confirmations within the deadline, flush only their confirmed prefix, and leave the current and later rows pending. |
| Pause or breaker transition | Stop starting new publishes, drain already published confirmations within a bound, flush the confirmed prefix, then pause. |
| Status-update database failure | The single batch update is atomic; leave its rows pending and recover through the normal reconnect path. |
| Process crash at any point | Unmarked rows remain pending and may be republished. Command ID, payload hash, receipts, and ledger idempotency prevent duplicate accounting effects. |

A timeout must not leave an unbounded confirmation wait. Dropping unprocessed confirmation futures must not be treated as confirmation or as permission to mark rows sent.

## Configuration and resource bounds

Proposed values for review, not yet approved production settings:

- `RELAY_CONFIRM_IN_FLIGHT`: default `1` to preserve the existing sequential behavior initially. Benchmark `8`, `16`, and `32` before selecting a production value; impose a hard upper bound.
- `RELAY_CONFIRM_TIMEOUT_MS`: proposed `5000` ms. Pipelined mode must require a finite timeout; any compatibility mode that disables it must be explicit and reviewed.
- `RELAY_MAX_IN_FLIGHT_BYTES`: proposed initial `16 MiB`, with the final value chosen from measured message-size percentiles. Count and byte limits both apply.
- Existing `OUTBOX_BATCH_SIZE` remains the outer fetch bound, capped at 1,000 rows.

The initial default of `1` is a compatibility measure, not evidence that pipelining is unnecessary. Production enablement requires the A/B results below.

## Migration and rollout

1. Approve the relay lease and failure policy.
2. Add the relay-leadership migration and election/fencing tests with the pipeline disabled.
3. Drain old relays, start the fenced relay, and verify that only one publisher is active.
4. Implement ordered confirmation collection behind `RELAY_CONFIRM_IN_FLIGHT=1` initially.
5. Run controlled A/B benchmarks at `1`, `8`, `16`, and `32` in-flight confirmations using the same 20k/10k workload and phase metrics.
6. Enable a higher value only after reviewing committed throughput, p95/p99 latency, duplicate rates, resource use, and failure recovery.

The command/outbox schema does not need to change for the pipeline itself. The only proposed migration is the separate relay-leadership table. Existing pending and sent rows retain their meanings.

## Verification plan

Extend `src/bin/outbox_relay_e2e_test.rs` and add focused relay tests for:

- Multiple in-flight confirmations preserving publish and receipt order.
- Nack, mandatory return, timeout, publish-frame error, and channel loss.
- Pause and breaker transitions with messages already in flight.
- Crash after publish but before status flush, followed by duplicate publication and exactly one ledger effect per command.
- Relay leader election, heartbeat, lease expiry, stale-leader fencing, and simultaneous startup.
- Rolling upgrade with old and new relay binaries.
- Count and byte bounds, including large messages.
- A/B benchmarks at in-flight values `1`, `8`, `16`, and `32`, reporting committed throughput and p50/p95/p99 latency rather than publish-only rates.

## Operational visibility

Extend the existing opt-in relay metrics with in-flight count, in-flight bytes, oldest unconfirmed age, confirmation timeout/nack/return counts, and status-batch size. Do not log command payloads, tokens, or other secrets.

## Decisions required before implementation

1. Choose between a consumer-side sequence/reorder protocol and retaining sequential confirmations. A relay lease alone is not sufficient.
2. If consumer sequencing is selected, approve its protocol, migration, compatibility, and failure-recovery design before implementation.
3. Approve any subsequent implementation and controlled benchmark plan only after the ordering blocker is resolved.

## Non-goals

- No concurrent publish calls on multiple channels.
- No removal of mandatory routing, publisher confirmations, receipts, fencing, or idempotency.
- No exactly-once delivery claim.
- No consumer batching redesign or PostgreSQL replacement.
