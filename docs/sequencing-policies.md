# Sequencing policies addendum

Status: **proposed design only; not approved for implementation**.

This addendum defines the two policy decisions required by [Consumer sequencing design](consumer-sequencing-design.md).

## Poison-message and publish-failure policy

### Classification

- **Transient failures:** connection loss, timeout, ambiguous confirmation, and retryable broker or database errors. Retry with bounded exponential backoff and a finite attempt limit.
- **Permanent publish failures:** mandatory returned/unroutable messages, invalid payloads, and confirmed nacks that cannot be retried safely. Do not retry forever.
- **Consumer permanent failures:** retain the existing permanent receipt and DLQ behavior. The sequence watermark advances only with the durable permanent outcome.

Proposed initial limits for review are five publish attempts with bounded exponential backoff. These values are configuration proposals, not approved production settings.

### Durable skip/failure outcome

After the attempt limit or a permanent publish failure, the relay must persist a durable skipped/failed outcome containing the command ID, payload hash, sequence, error classification, and attempt count. The outbox row and payload must be retained for audit and operator replay; silently deleting the row is forbidden.

The consumer may advance its watermark past that sequence only after the durable skipped/failed outcome is committed. The skip is an explicit operator-visible outcome, not a successful ledger execution. A best-effort DLQ publication may be attempted, but DLQ publication failure must not cause the retained outbox row or its audit record to be lost.

If the durable outcome cannot be persisted, the row remains pending and the consumer watermark remains blocked. Operator intervention is required; the system must not silently skip the command or advance past it.

### Recovery and observability

- Replay uses the original command ID and payload hash so idempotency is preserved.
- Retry count, last error, skip reason, and skip time are recorded without logging command payloads or credentials.
- Repeated skips and increasing outbox age must emit operational alerts.
- A skipped command requires an explicit operator replay decision; it is not automatically reprocessed.

## Legacy-message drain and compatibility policy

### Cutover

1. Stop old producers and consumers and drain the RabbitMQ queue and pending outbox work before enabling sequenced consumption.
2. Apply the sequence migration and backfill during the controlled window.
3. Deploy the sequenced relay and sequenced consumer together. Do not run old and new consumers concurrently against the same queue.
4. Verify that no unsequenced messages remain before enabling the reorder buffer.

Existing sent rows are not republished. Existing pending rows receive sequences through the migration and are published with sequence metadata.

### Unsequenced producers

Direct RabbitMQ producers and benchmarks that do not emit sequence metadata must be migrated to the API/outbox path or updated to publish the required metadata. They are unsupported in sequenced mode. A legacy drain mode may process unsequenced messages in arrival order only while no sequenced messages are present; it must then be disabled before normal sequenced operation.

### Rollback

Roll forward is preferred. If rollback is necessary, drain sequenced messages and restore a compatible schema and consumer before resuming old producers. Do not resume mixed old and new consumers or discard sequenced messages.

## Verification required before implementation

- Retry exhaustion produces a durable skipped/failed outcome and preserves the original command for replay.
- Failure to persist that outcome leaves the row pending and the watermark blocked.
- Permanent consumer failures retain existing receipt and DLQ behavior.
- Queue drain, legacy producer rejection, rolling upgrade, and rollback drills preserve ordering and idempotency.
- Metrics and alerts cover retry exhaustion, skips, and increasing outbox age.

## Approval gates

1. Approve the retry limits, durable skip semantics, and operator replay behavior.
2. Approve the queue drain, unsequenced-producer, and rollback policies.
3. Approve implementation and failure-injection testing only after these policies are accepted.
