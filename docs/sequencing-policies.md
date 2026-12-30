# Sequencing policies addendum

Status: **strict-order policy and same-sequence replay protocol approved for opt-in implementation**. Terminal skip and other replay paths remain disabled; rollout still requires the controlled drain and reconciliation procedure below.

This addendum defines the policy decisions required by [Consumer sequencing design](consumer-sequencing-design.md).

## Poison-message and publish-failure policy

### Classification

- **Transient failures:** connection loss, timeout, ambiguous confirmation, and retryable broker or database errors. Retry with bounded exponential backoff and a finite attempt limit.
- **Returned, unroutable, or nacked publishes:** reconnect and validate exchange, queue, binding, and broker health before retrying. Classify them as permanent only under an explicit reviewed rule; a temporary topology problem must not become a silent skip.
- **Invalid payloads or sequence metadata:** handle as consumer-side sequence failures with a durable sequence-level outcome. They are not relay publish failures. A malformed payload may receive `failed_permanent` only when its raw bytes exactly match the retained outbox payload; a mismatched or unverifiable payload becomes `pending` and blocks the watermark for operator resolution. Missing or malformed sequence headers are rejected without advancing the watermark.
- **Consumer permanent failures:** retain a durable permanent receipt/sequence outcome. The sequence watermark advances only with that durable outcome. DLQ replay remains disabled until its ordering protocol is approved.

Proposed initial limits for review are five publish attempts with bounded exponential backoff. These values are configuration proposals, not approved production settings. Publish-attempt count, last error, and next retry time must be durable so a relay restart cannot reset the retry budget.

### Durable resolution outcome

After the attempt limit or an approved permanent publish failure, the relay must persist a durable resolution outcome containing the sequence, command ID and payload hash when available, error classification, and attempt count. The outbox row and payload must be retained for audit and operator resolution; silently deleting the row is forbidden. If the payload cannot be parsed, the consumer compares its raw bytes with the retained outbox payload: an exact match may receive a terminal sequence outcome, while a mismatch is recorded as pending without advancing the watermark.

The outcome must be written through a relay-owned, fenced transaction or an equivalent atomic state transition. A second relay must not be able to overwrite or resolve the same sequence concurrently. If the durable outcome cannot be persisted, the row remains pending and the consumer watermark remains blocked.

A pending resolution suppresses normal relay publication and automatic consumer execution for that sequence. Only the explicit same-sequence operator protocol or an approved terminal-skip decision may resolve it; a late original delivery must not bypass the block.

A best-effort DLQ publication may be attempted, but DLQ publication failure must not cause the retained outbox row or its audit record to be lost. A DLQ message is not a substitute for the durable sequence outcome.

### Strict-order default and terminal-skip option

**Strict-order default (recommended):** retry exhaustion creates an operator-visible pending resolution and leaves the consumer watermark at the failed sequence. Later commands remain buffered and are not executed. The operator must either:

1. replay the command at that same sequence before the watermark advances using the protocol below, or
2. approve a terminal skip and any required compensation before the watermark advances.

**Terminal-skip option (separate approval required):** if the business explicitly accepts a terminal skip, the consumer may advance the watermark only after the durable approved terminal outcome is committed. The consumer must lock/validate that outcome and advance the watermark atomically with its resolution state. Later commands may then execute. Replaying the skipped command at the old sequence after advancement is forbidden.

There is no automatic skip-and-replay behavior. If strict ordering is required, terminal skip must not be enabled without a separately approved compensation and replay policy.

### Same-sequence operator replay (strict mode only)

This is a separate administrative protocol. It does not enable the existing DLQ replay path or normal `enqueue_command` replay.

1. **Preconditions:** the consumer watermark equals sequence `N`; the durable resolution for `N` is pending; the original command ID and payload hash match; no succeeded or permanent receipt/terminal outcome exists for `N`; and the required writer and relay fencing are valid. Later sequences remain blocked.
2. **Atomic request:** transition the resolution to `replay_requested` and make the retained outbox row eligible for controlled republishing at sequence `N`. The operation must not allocate a new sequence or change the payload. Repeating the request while it is already `replay_requested` returns the same retained record without another transition.
3. **Controlled publication:** publish with mandatory routing and publisher confirmation using `x-ledger-sequence: N`. A crash after publication but before the state update may cause duplicate delivery; receipt and idempotency handling must prevent duplicate ledger effects.
4. **Consumer completion:** for an operator replay, accept `S == N` only while the resolution is `replay_requested` and the command identity matches. Execute through the normal command path, then commit the ledger outcome, receipt/sequence resolution, and watermark advance atomically. After the watermark advances beyond `N`, same-sequence replay is rejected.
5. **Failure handling:** if the request or publication fails, leave the watermark at `N` and the resolution pending or `replay_requested` for bounded retry or operator intervention. Entering `pending` or requesting a new replay resets the command retry budget so an earlier exhausted attempt cannot block the controlled replay. Do not automatically replay beyond the approved limits.

### Replay restrictions

- Retaining the original command ID and payload hash is necessary for idempotency but is not sufficient for ordering.
- The same-sequence protocol above is the only permitted replay while the watermark remains at `N`. Existing DLQ replay and skipped-outbox replay remain disabled until a separate protocol defines a new ordering position and its idempotency mapping.
- A replay must never reuse an old sequence after the consumer watermark has advanced.
- Any future replay protocol must define whether it creates a new sequence, how it relates to the original command ID, and how compensation or out-of-order business effects are handled.
- Duplicate delivery handling must verify the matching durable outcome and command identity; `S < next_sequence` alone is not sufficient to acknowledge a message.

### Recovery and observability

- Retry count, last error, resolution reason, resolution time, and operator decision are recorded without logging command payloads or credentials.
- Repeated retries, pending resolutions, terminal skips, and increasing outbox age must emit operational alerts.
- A skipped command requires an explicit operator decision; it is not automatically reprocessed.
- Metrics must cover publish attempts, retry exhaustion, pending resolutions, terminal skips, watermark blockage, and reorder-buffer occupancy.

## Legacy-message drain and compatibility policy

### Cutover and reconciliation

1. Stop intake, old producers, consumers, and relays; drain the RabbitMQ queue and pending outbox work.
2. Reconcile every existing outbox row with its receipt and ledger state. Classify it as resolved success, resolved permanent failure, pending execution, or unknown/inconsistent. Unknown rows block cutover for operator review.
3. Apply the sequence migration and backfill during the controlled window. Assign contiguous sequences and create a durable resolution outcome for every assigned sequence.
4. Initialize `consumer_state.next_sequence` to the first unresolved sequence, or to the maximum assigned sequence plus one when all existing rows are resolved.
5. Deploy the sequenced relay and sequenced consumer together. Do not run old and new consumers concurrently against the same queue.
6. Verify that no unsequenced messages remain before enabling the reorder buffer.

Existing sent rows are not blindly republished. A `sent` status alone does not prove execution; the reconciliation must establish whether the command actually completed. Existing pending rows selected for execution receive sequences through the migration and are published with sequence metadata.

### Unsequenced producers

Direct RabbitMQ producers and benchmarks that do not emit sequence metadata must be migrated to the API/outbox path or updated to publish the required metadata. They are unsupported in sequenced mode. A legacy drain mode may process unsequenced messages in arrival order only while no sequenced messages are present; it must then be disabled before normal sequenced operation.

### Rollback

Roll forward is preferred. If rollback is necessary, drain sequenced messages and restore a compatible schema and consumer before resuming old producers. Do not resume mixed old and new consumers or discard sequenced messages. Rollback must preserve the durable sequence outcomes and watermark; it must not reintroduce unsequenced execution.

## Verification required before implementation

- Duplicate command IDs and changed payloads do not consume committed sequence values.
- Retry exhaustion survives relay restart and produces a durable resolution outcome while preserving the original command for operator review.
- Failure to persist that outcome leaves the row pending and the watermark blocked.
- Missing sequences are resolved through the durable outcome path; malformed payloads and sequence headers cannot silently advance the watermark.
- Strict-order mode prevents later execution until operator resolution; terminal-skip mode requires explicit approval and forbids old-sequence replay.
- Same-sequence operator replay enforces watermark, identity, fencing, crash, and duplicate-delivery checks; it is rejected after the watermark advances.
- Existing DLQ replay and skipped-command replay are rejected until their ordering protocol is approved.
- Permanent consumer failures retain durable receipts and the approved DLQ behavior.
- Migration correctly handles resolved, pending, and inconsistent legacy rows and initializes the watermark without duplicate or omitted execution.
- Queue drain, legacy producer rejection, rolling upgrade, relay takeover, and rollback drills preserve ordering and idempotency.
- Metrics and alerts cover retry exhaustion, pending resolutions, skips, watermark blockage, and increasing outbox age.

## Approval gates

1. Approve the retry limits, durable publish-attempt tracking, and relay fencing.
2. Select and approve strict-order blocking versus terminal-skip semantics, including operator resolution and compensation.
3. Approve the same-sequence operator replay protocol and either approve a separate DLQ/skipped-command replay protocol or keep those paths disabled.
4. Approve the queue drain, legacy reconciliation, initial-watermark migration, unsequenced-producer, and rollback policies.
5. Approve implementation and failure-injection testing only after these policies are accepted.
