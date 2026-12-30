# Sequencing review fixes

## Request

The user approved fixing the read-only PR #25 review findings. Update the existing PR #25 branch in place, add regression coverage, verify the changes, and do not merge the PR.

## Files changed

- `src/queue.rs`
- `src/db.rs`
- `src/bin/sequencing_e2e_test.rs`
- `migrations/0015_validate_command_sequencing_receipts.sql` (new)
- `docs/consumer-sequencing-design.md`
- `docs/sequencing-policies.md`
- `README.md`
- `agent-conv/2026-12-30T07-35-37Z-sequencing-review-fixes.md` (this record)

`migrations/0014_command_sequencing.sql` was restored to its committed content. The new consistency check is in `0015` so an already-applied `0014` is not edited and its checksum is preserved.

## Summary of changes

- Future deliveries are checked against the retained outbox command ID and payload hash before buffering. True duplicates are acknowledged only after identity verification; mismatched payloads are rejected instead of occupying a sequence slot (`src/queue.rs:790-907`).
- Malformed payloads now use `resolve_invalid_sequence`: only a byte-for-byte match with the retained outbox payload can receive `failed_permanent` and advance the watermark. An unverified payload becomes `pending` and blocks for operator resolution (`src/queue.rs:199-210`, `src/db.rs:959-1038`).
- The sequenced consumer keeps prefetch above the bounded buffer count, uses confirmed tail republication with bounded backoff when the buffer is full, and drains buffered deliveries that become late after watermark advancement (`src/queue.rs:578-643`, `src/queue.rs:655-688`, `src/queue.rs:709-719`, `src/queue.rs:872-876`).
- Operator replay and pending transitions reset the command retry budget, and `replay_requested` can return to `pending` after another transient failure (`src/db.rs:1040-1076`, `src/db.rs:1127-1150`).
- Receipt consistency is enforced during migration and watermark reconciliation by checking command type and payload hash. The new `0015` migration rejects mismatched legacy rows instead of allowing them to be skipped (`migrations/0015_validate_command_sequencing_receipts.sql:1-15`, `src/db.rs:851-904`).
- Added real PostgreSQL/RabbitMQ regression coverage for migration mismatch rejection, future identity mismatch, prefetch-one/buffer-full ordering, unverified and retained malformed payloads, replay retry reset, and late-buffer draining (`src/bin/sequencing_e2e_test.rs:813-1045`).
- Updated sequencing documentation and README to describe the verified behavior.

## Verification commands and results

- `rustfmt --edition 2021 src/bin/sequencing_e2e_test.rs` — formatted only the test file; no whole-repository formatting.
- `git diff --check` — passed.
- `CARGO_HTTP_CAINFO=/tmp/sandbox-proxy/sandbox-proxy-ca-bundle.crt make clippy` — passed, including `cargo clippy --all-targets -- -D warnings`.
- `CARGO_HTTP_CAINFO=/tmp/sandbox-proxy/sandbox-proxy-ca-bundle.crt cargo test --all-targets --quiet` — 21 passed, 0 failed.
- `CARGO_HTTP_CAINFO=/tmp/sandbox-proxy/sandbox-proxy-ca-bundle.crt cargo run --bin sequencing_e2e_test` — passed all checks: `legacy_backfill`, `legacy_mismatched_receipt_rejected`, `concurrent_sequence_allocation`, `relay_fencing_and_attempts`, `out_of_order_and_duplicate`, `future_identity_is_verified`, `relay_sequenced_pipeline`, `pending_resolution_and_same_sequence_replay`, `invalid_payload_requires_verified_identity`, `missing_sequence_header_blocked`, `retained_invalid_payload_terminal`, `receipt_reconciles_pending_sequence`, `retry_exhaustion_blocks_sequence`, `replay_retry_budget_reset`, `late_buffered_delivery_drained`, and `sequencing_e2e_test`.
- Fresh isolated database outbox run with `DATABASE_URL=<isolated-test-database-url> CARGO_HTTP_CAINFO=/tmp/sandbox-proxy/sandbox-proxy-ca-bundle.crt cargo run --bin outbox_relay_e2e_test` — passed `crash_before_batch_flush`, `batched_status_flush`, `duplicate_delivery_idempotency`, and `outbox_relay_e2e_test`.
- Fresh isolated database runs of `balance_e2e_test`, `reversal_e2e_test`, `trial_balance_e2e_test`, `failsafe_e2e_test`, `idempotency_e2e_test`, `atomic_journal_e2e_test`, `consumer_batch_e2e_test`, and `writer_fencing_e2e_test` — all passed.
- `CARGO_HTTP_CAINFO=/tmp/sandbox-proxy/sandbox-proxy-ca-bundle.crt cargo run --bin observability_e2e_test` — passed all checks.
- The default local `ledger` database outbox attempt failed before execution with `migration 14 was previously applied but has been modified`; its migration checksum was stale. No migration-table repair was performed. The fresh-database outbox run above passed instead.
- Not run: the 20k/10k load benchmark or a new FX compatibility-engine run. No load test was approved or performed.

## Full final response

Implemented the PR #25 review fixes in place on `vibe/sequencing-policies-3d6ba3`; PR #25 remains draft and unmerged.

The fixes address all six review findings:

1. **Malformed-payload identity:** `src/queue.rs:199-210` now calls `resolve_invalid_sequence`, and `src/db.rs:959-1038` only advances for an exact retained-payload match. Other malformed deliveries become pending and cannot silently skip a valid command.
2. **Future identity validation:** `src/queue.rs:790-907` validates command ID/payload hash before buffering and handles duplicates through the same identity checks.
3. **Buffer/prefetch deadlock:** `src/queue.rs:578-643` and `src/queue.rs:655-688` add confirmed tail republication, bounded backoff, prefetch/buffer coordination, and late-buffer draining. The real out-of-order test now uses prefetch `1` and buffer limit `1` and passes.
4. **Replay retry exhaustion:** `src/db.rs:1040-1076` and `src/db.rs:1127-1150` reset retry state and permit `replay_requested → pending`, with `replay_retry_budget_reset=ok` coverage.
5. **Legacy/receipt consistency:** `migrations/0015_validate_command_sequencing_receipts.sql:1-15` rejects mismatched command type/hash rows, and `src/db.rs:851-904` prevents reconciliation from trusting mismatched receipts.
6. **Late buffered deliveries:** `src/queue.rs:614-643` drains them through the normal late-outcome path; `late_buffered_delivery_drained=ok` verifies they are not requeued after writer restart.

Verification passed: `make clippy`, `cargo test --all-targets --quiet` (21 tests), the complete `sequencing_e2e_test`, fresh-database `outbox_relay_e2e_test`, eight direct integration binaries, and `observability_e2e_test`. The default local database had a stale `0014` checksum, so the outbox test was run against a fresh isolated database rather than modifying migration history. No benchmark or FX compatibility-engine run was performed. The next step is another review of PR #25; merging still requires explicit user approval.
