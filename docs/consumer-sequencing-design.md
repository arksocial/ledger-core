# Consumer sequencing design

Status: **strict-order implementation is present behind `SEQUENCING_ENABLED` (default `false`)**. Terminal skip and other replay paths remain disabled; rollout still requires the controlled drain and reconciliation procedure below.

The proposed poison-message and legacy-drain policies are documented in [Sequencing policies addendum](sequencing-policies.md).

## Implementation status

- Migration `0014_command_sequencing.sql` adds the transactional allocator, consumer watermark, independent relay lease, durable publish-attempt table, and outbox resolution state.
- `SEQUENCING_ENABLED=false` preserves compatibility mode. Enabling it requires the controlled drain and migration procedure below.
- The relay retains sequential publisher confirmations and adds `x-ledger-sequence`; confirmation pipelining is not enabled.
- The sequenced consumer currently uses sequential execution with a bounded reorder buffer. The existing compatibility batch path is unchanged.
- `POST /sequence/replay` implements the strict-mode same-sequence administrative replay protocol. `/dlq/replay` is rejected in sequenced mode.
- Terminal skip and other replay paths are not implemented or approved.

## Why this is required

The relay confirmation pipeline cannot preserve command order during failures by itself. If sequence `N` fails after later messages have been published, those later commands can execute before `N` is retried. A relay lease, ordered publisher confirmations, and contiguous outbox status updates do not solve that execution-order problem.

The current consumer parses each delivery and acknowledges or negatively acknowledges it independently (`src/queue.rs:106-247`, `src/queue.rs:286-410`). The outbox has no sequence column (`migrations/0011_failsafe_commands.sql`), and published messages carry no ordering metadata. A safe pipelined relay therefore requires a consumer-side ordering protocol.

## Requirements and invariants

- Preserve API intake → durable outbox → RabbitMQ → single-writer execution → atomic PostgreSQL ledger mutation and receipt.
- Preserve command order for normal execution and retries after confirmation, transient, permanent, timeout, or crash failures.
- Preserve idempotency, payload hashes, immutable posted history, checked arithmetic, deterministic lock ordering, and writer fencing.
- Treat delivery as at-least-once. Duplicate messages may be redelivered, but duplicate ledger effects are forbidden.
- Do not acknowledge a delivery before its durable outcome and the corresponding ordering state are committed.
- Bound reorder-buffer memory and prevent a missing or poison sequence from causing unbounded memory growth or silent data loss.
- Do not treat a sequence number alone as proof that a command is a duplicate. The consumer must verify the matching durable outcome and command identity.
- Operator replay after a terminal outcome is a separate ordering decision. It is disabled in sequenced mode until that decision is approved.

## Recommended protocol: transactional sequence + durable consumer watermark

### 1. Allocate sequences transactionally

Add a singleton `command_sequence` table containing the last allocated value. Sequence allocation and outbox insertion must be one PostgreSQL transaction, with duplicate handling that cannot consume a committed sequence without inserting a row:

1. Begin the transaction and lock/check the existing `command_outbox` row for the command ID.
2. If the row exists, compare its payload hash. Return the existing duplicate result or reject a changed payload without advancing the allocator.
3. If the row does not exist, lock the singleton allocator, increment it, and insert the outbox row with the new sequence.
4. If the insert conflicts or the transaction otherwise rolls back, roll back the allocator increment as well and re-check the existing command ID. Never commit an allocator advance without the corresponding new outbox row.
5. Commit the allocator and new outbox row atomically.

A rolled-back enqueue rolls back the sequence increment too, so committed sequence values do not acquire gaps from ordinary transaction rollback or duplicate delivery. Concurrent enqueues serialize briefly on the allocator row; this is required for a contiguous committed ordering and must be included in intake benchmark measurements. A plain PostgreSQL `BIGSERIAL` sequence is not sufficient because it can leave gaps from rolled-back or uncommitted transactions.

Add a unique index on `command_outbox.sequence`. Production must not delete outbox rows; if deletion is ever required, a durable tombstone is required instead so the consumer can distinguish a gap from a missing command.

### 2. Backfill and migrate existing rows

In one migration transaction, lock the outbox and allocator tables, assign existing rows contiguous sequence values ordered by `created_at, command_id`, and initialize the allocator to the maximum assigned value. Preserve command IDs, payload hashes, payloads, statuses, and timestamps.

The migration must also produce a durable resolution record for every assigned sequence. During the controlled drain, reconcile each existing outbox row with `command_receipts` and the ledger state:

- **Resolved success:** a matching succeeded receipt exists; do not execute it again.
- **Resolved permanent failure:** a matching permanent receipt exists; apply the approved terminal-failure policy.
- **Pending execution:** no terminal receipt exists; this row must be published and executed in sequence order.
- **Unknown or inconsistent:** stop cutover for operator reconciliation; do not guess.

Initialize `consumer_state.next_sequence` to the first unresolved sequence. If every existing row is resolved, initialize it to the maximum assigned sequence plus one. Already-resolved rows need durable sequence outcomes so the consumer can advance over them without reexecution. `sent` alone does not prove execution and must not be used as a shortcut.

The migration must be reviewed for lock duration and compatibility with live intake. A maintenance/drain window is required before cutover.

### 3. Publish sequence metadata

Add an AMQP header such as `x-ledger-sequence`, encoded as a decimal string, to every relay-published command. The header is metadata only; command IDs and payload hashes remain the idempotency boundary. The consumer must validate malformed, missing, overflowing, or mismatched sequence metadata through a durable sequence-outcome path rather than acknowledging or executing it blindly.

The relay must fetch pending rows in `sequence, command_id` order, not `created_at, command_id` order. Concurrent intake can make those orders differ; publishing in the wrong order can fill the reorder buffer and strand the missing sequence behind later deliveries.

Old consumers can ignore unknown headers, but old and new consumers must not run concurrently against the same queue during cutover. Unsequenced direct-RabbitMQ producers and already queued legacy messages must be drained or explicitly migrated before sequenced consumption begins. Silent mixing of sequenced and unsequenced messages is not allowed.

### 4. Persist the consumer watermark

Add a singleton `consumer_state` row containing `next_sequence`. Protect it with the existing database-backed single-writer lease and fencing; do not create a second independent writer election.

The watermark update must occur in the same database transaction as the corresponding ledger mutation, command receipt, or durable sequence-level permanent/skip outcome. A transient failure leaves the watermark unchanged and requeues the delivery. A successful or approved permanent outcome advances it atomically.

This atomicity is essential: if the process crashes after ledger commit but before broker acknowledgement, the durable watermark already reflects the outcome and redelivery can be acknowledged idempotently. If the crash happens before commit, the watermark remains unchanged and redelivery retries.

## Consumer algorithm

For each delivery with sequence `S`:

- **`S < next_sequence`:** acknowledge only after verifying a matching durable terminal outcome and command ID/payload hash. If the outcome is missing, inconsistent, or replay is pending, do not execute or acknowledge it as an ordinary duplicate; route it to the approved operator-resolution path.
- **`S > next_sequence`:** verify the command ID/payload hash against the retained outbox row before storing the delivery in the reorder buffer without acknowledging it. Do not execute it until all preceding sequences have durable outcomes. When the buffer is full, publish a confirmed copy to the queue tail and acknowledge the original only after that copy is durable; this applies backpressure without requeueing the future delivery ahead of the missing sequence. The consumer keeps prefetch above the buffer count and drains buffered deliveries that become late after the watermark advances.
- **`S == next_sequence`:** first check the durable resolution for `S`. If a pending resolution exists, do not execute automatically; wait for the explicit same-sequence `replay_requested` state or an approved terminal-skip outcome. If replay is requested, verify the command identity and execute through the existing command path. Otherwise execute normally. An invalid payload receives a terminal outcome only when its raw bytes exactly match the retained outbox payload; an unverified payload becomes pending and leaves the watermark blocked. Commit the ledger outcome, receipt or sequence outcome, and watermark advance atomically before acknowledging or dead-lettering the delivery. Continue with any buffered consecutive sequences in order.

The reorder buffer is bounded by both delivery count and approximate bytes. Confirmed tail republication with bounded backoff is the overflow path; it must never drop a sequence, grow the buffer without limit, or cause an immediate redelivery loop. Duplicate deliveries are acknowledged only after their identity matches the retained outbox row or durable terminal outcome.

The existing regular-post consumer batch path may process only consecutive sequenced regular-post commands. It must preserve per-command outcomes and advance the watermark atomically with the batch outcome. Mixed command types and incomplete sequences use the sequential path.

## Failure and recovery semantics

| Condition | Required behavior |
|---|---|
| Relay confirmation failure at sequence `N` | Keep the consumer watermark at `N`; buffer later deliveries without executing them. Retry `N` before allowing later execution. |
| Retry exhaustion or permanent publish failure | Apply the approved poison-message policy. The strict-order default leaves the watermark blocked pending operator resolution. |
| Transient command failure | Leave the watermark unchanged and negatively acknowledge/requeue the delivery for bounded retry. |
| Permanent command failure | Commit the durable permanent receipt/sequence outcome and advance the watermark atomically, then route/acknowledge according to the approved DLQ policy. DLQ replay remains disabled until its ordering protocol is approved. |
| Invalid payload or sequence header | For a payload, commit `failed_permanent` and advance only when the raw bytes exactly match the retained outbox payload. Otherwise mark the sequence pending and leave the watermark blocked for operator resolution. Missing or malformed sequence headers are rejected without executing or advancing. If the outcome cannot be persisted, leave the delivery unresolved and block the watermark. |
| Missing sequence | The consumer checks the durable outcome for `next_sequence`. If none exists, it remains blocked and alerts; later deliveries stay bounded in the reorder buffer. |
| Consumer crash before commit | Watermark and ledger state remain unchanged; redelivery retries the command. |
| Consumer crash after commit before ack | Watermark and ledger state are already committed; redelivery is handled idempotently and acknowledged without another effect. |
| Writer lease loss/takeover | The stale writer cannot commit. The new leader loads the durable watermark and resumes from it. |
| Duplicate or delayed delivery | Use the durable watermark, matching outcome, receipts, and idempotency; never apply a second ledger effect. |

### Poison-message and replay policy required before implementation

A sequence can remain pending forever if the relay cannot publish it. The design must define a bounded relay retry and durable resolution outcome before allowing the consumer watermark to advance past it. Silently skipping a sequence would risk data loss; waiting forever would create indefinite head-of-line blocking.

The strict-order default is to keep the watermark at the failed sequence until an operator either completes the [same-sequence administrative replay protocol](sequencing-policies.md#same-sequence-operator-replay-strict-mode-only) or approves a terminal skip with any required compensation. A terminal-skip mode may advance the watermark only after a durable, approved terminal outcome is committed; after that point, replaying the skipped command at the old sequence is forbidden. These are separate policies requiring explicit approval, not an automatic skip-and-replay behavior.

Existing DLQ replay and skipped-outbox replay must not reuse an old sequence after the watermark has advanced. The only permitted same-sequence replay is the explicit strict-mode protocol above. Retaining the original command ID and payload hash is necessary for idempotency but is not sufficient to preserve ordering. Any other future replay protocol must define its new ordering position, idempotency mapping, and compensation behavior before replay is enabled.

## Migration and rollout

1. Approve the sequence allocator, durable watermark, buffer bounds, relay ownership, and poison-message/replay policies.
2. Stop intake, old producers, consumers, and relays; drain and reconcile the RabbitMQ queue, outbox, receipts, and ledger state.
3. Apply the sequence migration, backfill durable sequence outcomes, and initialize the allocator and consumer watermark using the reconciliation rules above.
4. Deploy the sequenced producer and consumer together; do not run mixed old/new consumers.
5. Keep the pipeline disabled initially and run failure-injection tests before enabling confirmation pipelining.
6. Run controlled A/B benchmarks at in-flight `1`, `8`, `16`, and `32`, measuring committed throughput and p50/p95/p99 latency, including allocator contention.

## Verification plan

Add integration and failure-injection coverage for:

- Concurrent enqueue allocation, duplicate command IDs, changed payloads, and rollback without committed sequence gaps.
- Out-of-order delivery buffering, duplicate delivery, and late delivery without a matching durable outcome.
- Future-delivery identity mismatches, prefetch-one buffer saturation with confirmed tail republication, and buffered late-delivery draining after writer restart.
- Unverified malformed payloads blocking for operator resolution, exact retained malformed payloads receiving terminal outcomes, and replay retry-budget reset after transient failures.
- Confirmation failure at `N` with later messages already published; verify no later ledger effect until `N` resolves.
- Retry exhaustion across relay restarts, durable publish-attempt state, and relay leader takeover.
- Missing-sequence resolution, malformed payload/header handling, and failure to persist a sequence outcome.
- Transient retry, permanent failure/DLQ, timeout, and poison-message resolution.
- DLQ replay and skipped-command replay rejection until their ordering protocol is approved.
- Same-sequence operator replay preconditions, fencing, crash recovery, duplicate delivery, and rejection after watermark advancement.
- Crash before and after the atomic ledger/watermark commit.
- Writer leader takeover and stale-writer fencing.
- Reorder-buffer count and byte limits, including backpressure without redelivery spin.
- Mixed regular-post batches and mixed command types.
- Migration with resolved, pending, and inconsistent legacy rows; verify the initial watermark and no duplicate or omitted execution.
- Legacy-message drain and rolling-upgrade compatibility.
- Full-pipeline A/B benchmarks using the existing 20k/10k workload.

## Decisions required before implementation

1. Approve the transactional sequence allocator and durable consumer watermark design, or select a different protocol such as durable batch commit markers after evaluating its crash and recovery requirements.
2. Select and approve the strict-order versus terminal-skip policy, including operator replay and DLQ replay behavior.
3. Approve the legacy reconciliation, sequence-outcome backfill, and initial-watermark migration procedure.
4. Approve durable publish-attempt tracking and a separate relay lease or an equivalent fencing mechanism.
5. Approve implementation and failure-injection testing only after these ordering, recovery, and compatibility decisions are resolved.

## Non-goals

- No terminal-skip or relay confirmation-pipelining implementation in this document.
- No exactly-once delivery claim.
- No multiple active ledger writers.
- No removal of idempotency, receipts, mandatory routing, confirmations, or writer fencing.
- No automatic replay of a skipped or dead-lettered command at an old sequence.
