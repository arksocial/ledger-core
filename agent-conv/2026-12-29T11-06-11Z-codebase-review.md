# Codebase Review and Suggestions

## Request

> nice, can you read all the codes and see what you thing of the current states of the project and your suggestion

## Files changed

- `agent-conv/2026-12-29T11-06-11Z-codebase-review.md` (added conversation record)

## Summary of changes

Read and reviewed all core source files in `src/` (`main.rs`, `config.rs`, `error.rs`, `domain.rs`, `commands.rs`, `resilience.rs`, `metrics.rs`, `outbox.rs`, `reconciliation.rs`, `admin.rs`, `queue.rs`, `api.rs`, `reports.rs`, `db.rs`), `Cargo.toml`, `README.md`, and `docs/feature-roadmap.md`. No source files were modified.

## Verification commands and results

- `find . -maxdepth 4 -not -path '*/.git*' | sort` — listed all repository files.
- Read-only review via file views.

## Final response summary

Provided a structured review covering what is strong about the current state (double-entry invariants, durability/outbox/receipts, failsafes, observability, clean modular structure, low dependencies), specific subtle bugs and risks spotted in the code (e.g., `revalue_fx_transaction_tx` debiting `clearing_delta = -2 * delta`, `api.rs` hand-rolled HTTP/1.1 parser & missing `api_connection` reconnect, `outbox.rs` creating no backoff/alert on permanent publish errors and single-row `mark_outbox_sent`, `queue.rs` `retry_backoff` blocking the consumer loop, `db.rs` large file & duplication between `post_transaction_tx`/`post_fx_transaction_tx`/`reverse_transaction_tx`, `POST /commands` returning 400 on payload-hash conflict instead of 409, `reports.rs` `available_balance = ledger_balance - held_balance` unchecked subtraction), and prioritized suggestions for next steps.
