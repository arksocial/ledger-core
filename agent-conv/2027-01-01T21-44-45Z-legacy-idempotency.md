# Legacy idempotency fail-closed

- **Recorded at:** 2027-01-01T21:44:45Z (UTC).
- **Repository/branch:** `arksocial/ledger-core`, `vibe/legacy-idempotency-6ba228`.
- **User request:** Continue the Phase 0 implementation, review, fix, and merge flow without further policy questions.

## Changes

- `src/db.rs` — changes idempotency hash enforcement so rows without a stored payload hash fail closed with a validation error requiring manual review instead of being accepted as replays.
- `src/bin/idempotency_e2e_test.rs` — adds a legacy transaction fixture and verifies that both identical and conflicting replay attempts fail closed when the payload hash is missing.
- `README.md` and `PROJECT_NOTES.md` — update idempotency documentation to describe fail-closed legacy behavior.
- `agent-conv/2027-01-01T21-44-45Z-legacy-idempotency.md` — records this task.

## Scope

This changes only legacy rows with missing payload hashes. Normal hashed replay behavior is unchanged. Reversal policy, FX conversion policy, clearing-account ownership, and the generalized asset/journal model are not changed.

## Verification

- `git diff --check` — passed.
- `cargo check --all-targets` — passed.
- `cargo test --all-targets --quiet` — passed, 28 tests passed and 0 failed.
- `cargo clippy --all-targets -- -D warnings` — passed.
- File-level rustfmt reported pre-existing formatting differences in `src/bin/idempotency_e2e_test.rs`; unrelated formatting was left unchanged.
- PostgreSQL and RabbitMQ end-to-end tests were not run locally because ports `5432` and `5672` were closed. The new legacy-idempotency assertions remain to be executed in the supported environment.

## Final response

Made legacy idempotency fail closed when payload hashes are missing and added regression coverage plus documentation updates. Rust compilation, unit tests, Clippy, and diff checks passed locally; unrelated pre-existing formatting was preserved, and the database end-to-end test still needs the supported environment. Delivery is through `vibe/legacy-idempotency-6ba228` as a separate draft pull request; no merge is authorized by this record.
