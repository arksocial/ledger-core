# Observability review fixes

## Request

Address the PR #6 review findings before refreshing the branch from the latest main.

## Files changed

- `src/admin.rs` — mandatory replay publishing and returned-message handling
- `src/api.rs` — isolated admin channels, serialized replay, and a 30-second replay timeout
- `src/main.rs` — shared connection and topology initialization before API startup
- `src/queue.rs` — expose topology setup within the crate
- `src/bin/observability_e2e_test.rs` — unroutable replay regression coverage
- `README.md` and `PROJECT_NOTES.md` — updated safety behavior
- `agent-conv/2026-12-28T23-23-24Z-observability-review-fixes.md` — this record

## Summary

- Replaced the shared admin channel with per-request channels over an `Arc<Connection>`.
- Serialized replay requests with an async mutex to preserve replay ordering.
- Required mandatory publishes and treated returned messages as failures while requeueing the original DLQ message.
- Initialized queue topology before starting the API.
- Added a timeout covering lock acquisition, channel creation, confirmation, and replay.

## Verification

- `cargo check --all-targets` — passed.
- `cargo test --all-targets --quiet` — passed.
- `cargo clippy --all-targets` — passed with existing dead-code warnings.
- `cargo run --bin balance_e2e_test` — passed.
- `cargo run --bin reversal_e2e_test` — passed.
- `cargo run --bin fx_e2e_test` — passed.
- `cargo run --bin observability_e2e_test` — passed, including unroutable replay preservation.
- Isolated API smoke test — immediate metrics succeeded, two concurrent replay requests returned HTTP 200, and unconfirmed replay returned HTTP 400.
- `git diff --check` — passed.

## Final response summary

The PR #6 review findings are addressed in commit `6e91bdd` and verified. Fetched main `e730057f5f2fe388f6ea91dff45b65cd2bf59f75` was already contained in the branch, so no merge was needed. Pushed the fixes to draft PR #6 at https://github.com/arksocial/ledger-core/pull/6; GitHub reports it as mergeable.
