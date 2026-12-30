# Ledger primitive correctness fix

- **Request:** "yes please fix the code" — implement the low-level ledger-engine direction without introducing bank-specific accounting workflows.
- **Base:** `docs/ledger-engine-primitives-boundary` (includes the previously recorded product-boundary guidance).
- **Working branch:** `fix/reject-duplicate-account-entries`
- **Files changed:** `src/domain.rs`; this task record.
- **Finding:** `PostTransactionCmd::validate` previously allowed repeated entries for the same account. The posting path validates the aggregate net delta, then applies entries in request order to calculate `balance_after`. Thus a net-zero pair such as -100/+100 on an account with a zero balance could pass aggregate validation but fail during ordered application, and more generally the intermediate `balance_after` semantics depended on entry order.
- **Change:** Reject duplicate account codes within one transaction during command validation. This makes the per-account running-balance semantics unambiguous without silently aggregating or rewriting the bank-supplied journal. Uses a pre-sized `HashSet`; no dependency or schema change.
- **Test added:** A unit test verifies that duplicate account entries are rejected even when their net delta is zero.
- **Verification:** GitHub branch/file readback confirmed the commit and test are present. GitHub compare reports one commit ahead of the base and only `src/domain.rs` changed before this record. Rust tests, formatting, clippy, and integration tests were **not run**; the connected GitHub workflow did not provide a local Rust execution environment in this task.
- **Remaining work:** Review the separate FX revaluation lifecycle issue before changing it. Repeated revaluation currently needs a persisted latest valuation basis, and reversal treatment needs an explicit accounting contract; do not guess those policies as part of this small correctness fix.

## Full final response

Implemented the first code-level correctness fix on `fix/reject-duplicate-account-entries`.

`PostTransactionCmd::validate` now rejects duplicate account codes in a single journal. This prevents request-order-dependent running balances when the same account appears in multiple entries. Added a regression test for a duplicate account with offsetting amounts.

No database migration or dependency was added. `main` was not modified. Tests, formatting, clippy, and integration checks were not run, so this change still needs CI verification.

The broader low-level product boundary remains: ledger-core owns financial invariants and posting primitives; banks own product/accounting workflows. FX revaluation and reversal lifecycle changes are intentionally not bundled here because their accounting semantics need a separate design and tests.
