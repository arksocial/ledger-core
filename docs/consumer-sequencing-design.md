# Consumer sequencing design

Status: **design only; implementation is not approved**.

The proposed poison-message and legacy-drain policies are documented in [Sequencing policies addendum](sequencing-policies.md).

## Why this is required

The relay confirmation pipeline cannot preserve command order during failures by itself. If sequence `N` fails after later messages have been published, those later commands can execute before `N` is retried. A relay lease, ordered publisher confirmations, and contiguous outbox status updates do not solve that execution-order problem.

The current consumer parses each delivery and acknowledges or negatively acknowledges it independently (`src/queue.rs:106-247`, `src/queue.rs:286-410`). The outbox has no sequence column (`migrations/0011_failsafe_commands.sql`), and published messages carry no ordering metadata. A safe pipelined relay therefore requires a consumer-side ordering protocol.

## Requirements and invariants

- Preserve API intake → durable outbox → RabbitMQ → single-writer execution → atomic ledger mutation and receipt.
- Preserve command order for successful commands and for retries after confirmation, transient, permanent, timeout, or crash failures.
- Preserve idempotency, payload hashes, immutable posted history, checked arithmetic, deterministic lock ordering, and writer fencing.
- Treat delivery as at-least-once. Duplicate messages may be redelivered, but duplicate ledger effects are forbidden.
- Do not acknowledge a delivery before its durable outcome and the corresponding ordering state are committed.
- Bound reorder-buffer memory and prevent a missing or poison sequence from causing unbounded memory growth or silent data loss.

## Recommended protocol: transactional sequence + durable consumer watermark

### 1. Allocate sequences transactionally

Add a singleton `command_sequence` table containing the last allocated value. In the same PostgreSQL transaction that inserts a new `command_outbox` row:

1. Lock the singleton sequence row.
2. Increment its value and use the new value as `command_outbox.sequence`.
3. Insert the outbox row with that sequence.
4. Commit both changes atomically.

A rolled-back enqueue rolls back the sequence increment too, so committed sequence values do not acquire gaps from ordinary transaction rollback. Concurrent enqueues serialize briefly on the allocator row; this is required for a contiguous committed ordering. A plain PostgreSQL `BIGSERIAL` sequence is not sufficient because it can leave gaps from rolled-back or uncommitted transactions.

Add a unique index on `command_outbox.sequence`. Production must not delete outbox rows; if deletion is ever required, a durable tombstone is required instead so the consumer can distinguish a gap from a missing command.

### 2. Backfill and migrate existing rows

In one migration transaction, lock the outbox and allocator tables, assign existing rows contiguous sequence values ordered by `created_at, command_id`, and initialize the allocator to the maximum assigned value. Preserve command IDs, payload hashes, payloads, statuses, and timestamps.

The migration must be reviewed for lock duration and compatibility with live intake. A maintenance/drain window is required before cutover.

### 3. Publish sequence metadata

Add an AMQP header such as `x-ledger-sequence`, encoded as a decimal string, to every relay-published command. The header is metadata only; command IDs and payload hashes remain the idempotency boundary.

Old consumers can ignore unknown headers, but old and new consumers must not run concurrently against the same queue during cutover. Unsequenced direct-RabbitMQ producers and already queued legacy messages must be drained or explicitly migrated before sequenced consumption begins. Silent mixing of sequenced and unsequenced messages is not allowed.

### 4. Persist the consumer watermark

Add a singleton `consumer_state` row containing `next_sequence`. Protect it with the existing database-backed single-writer lease and fencing; do not create a second independent writer election.

The watermark update must occur in the same database transaction as the corresponding ledger mutation, command receipt, and permanent/success outcome. A transient failure leaves the watermark unchanged and requeues the delivery. A successful or permanent outcome advances it atomically.

This atomicity is essential: if the process crashes after ledger commit but before broker acknowledgement, the durable watermark already reflects the outcome and redelivery can be acknowledged idempotently. If the crash happens before commit, the watermark remains unchanged and redelivery retries.

## Consumer algorithm

For each delivery with sequence `S`:

- **`S < next_sequence`**: this is a duplicate or late delivery. Verify the existing receipt/idempotency state and acknowledge it without applying another ledger effect.
- **`S > next_sequence`**: store the delivery in the reorder buffer without acknowledging it. Do not execute it until all preceding sequences have durable outcomes.
- **`S == next_sequence`**: execute through the existing command path. Commit the ledger outcome, receipt, and watermark advance atomically, then acknowledge the delivery. Continue with any buffered consecutive sequences in order.

The reorder buffer is bounded by both delivery count and approximate bytes. When full, apply broker backpressure or negatively acknowledge and requeue deliveries; never drop a sequence or grow the buffer without limit.

The existing regular-post consumer batch path may process only consecutive sequenced regular-post commands. It must preserve per-command outcomes and advance the watermark atomically with the batch outcome. Mixed command types and incomplete sequences use the sequential path.

## Failure and recovery semantics

| Condition | Required behavior |
|---|---|
| Relay confirmation failure at sequence `N` | Keep the consumer watermark at `N`; buffer later deliveries without executing them. Retry `N` before allowing later execution. |
| Transient command failure | Leave the watermark unchanged and negatively acknowledge/requeue the delivery for bounded retry. |
| Permanent command failure | Commit the permanent receipt and advance the watermark atomically, then route/acknowledge according to the existing DLQ policy. |
| Consumer crash before commit | Watermark and ledger state remain unchanged; redelivery retries the command. |
| Consumer crash after commit before ack | Watermark and ledger state are already committed; redelivery is handled idempotently and acknowledged without another effect. |
| Writer lease loss/takeover | The stale writer cannot commit. The new leader loads the durable watermark and resumes from it. |
| Duplicate or delayed delivery | Use the durable watermark and existing receipts/idempotency; never apply a second ledger effect. |
| Missing sequence or poison message | Apply the durable skip/failure policy below; never wait forever with unbounded buffered messages. |

### Poison-message policy required before implementation

A sequence can remain pending forever if the relay cannot publish it. The design must define a bounded relay retry and durable skipped/failed outcome, or an equivalent operator-approved resolution, before allowing the consumer watermark to advance past it. Silently skipping a sequence would risk data loss; waiting forever would create indefinite head-of-line blocking. This policy is an implementation approval gate.

## Migration and rollout

1. Approve the sequence allocator, durable watermark, buffer bounds, and poison-message policy.
2. Drain old messages, stop old consumers and relays, and perform the migration during a controlled window.
3. Backfill outbox sequences and initialize allocator and consumer state.
4. Deploy the sequenced producer and consumer together; do not run mixed old/new consumers.
5. Keep the pipeline disabled initially and run failure-injection tests before enabling confirmation pipelining.
6. Run controlled A/B benchmarks at in-flight `1`, `8`, `16`, and `32`, measuring committed throughput and p50/p95/p99 latency.

## Verification plan

Add integration and failure-injection coverage for:

- Concurrent enqueue allocation and rollback without committed sequence gaps.
- Out-of-order delivery buffering and duplicate delivery.
- Confirmation failure at `N` with later messages already published; verify no later ledger effect until `N` resolves.
- Transient retry, permanent failure/DLQ, timeout, and poison-message resolution.
- Crash before and after the atomic ledger/watermark commit.
- Writer leader takeover and stale-writer fencing.
- Reorder-buffer count and byte limits.
- Mixed regular-post batches and mixed command types.
- Legacy-message drain and rolling-upgrade compatibility.
- Full-pipeline A/B benchmarks using the existing 20k/10k workload.

## Decisions required before implementation

1. Approve the transactional sequence allocator and durable consumer watermark design, or select a different protocol such as durable batch commit markers after evaluating its crash and recovery requirements.
2. Approve the poison-message/skip policy and the legacy-message drain/compatibility policy.
3. Approve implementation only after these ordering and recovery decisions are resolved.

## Non-goals

- No implementation in this document.
- No exactly-once delivery claim.
- No multiple active ledger writers.
- No removal of idempotency, receipts, mandatory routing, confirmations, or writer fencing.
