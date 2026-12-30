# Ledger-core product boundary: primitives, not banking workflows

- **Request:** The user agreed to codify the architectural direction that ledger-core should provide low-level financial primitives and correctness guarantees, while banks compose their own business workflows and accounting policies. The user explicitly prefers a jurisdiction-neutral engine rather than a product tied to one country's accounting framework.
- **Files changed:** `AGENTS.md`; `agent-conv/2026-12-30T00-00-00Z-ledger-primitives-boundary.md`.
- **Summary:** Added product-boundary engineering principles to `AGENTS.md`. Ledger-core is defined as a reusable low-level financial ledger engine, not a complete core-banking product. The engine owns accounts, transactions, entries, balances, holds, reversals, idempotency, durable posting, concurrency control, and audit history. Banks own product logic, accounting treatment, jurisdictional requirements, regulatory reporting, approval flows, and operational schedules. FX, valuation, allocation, and accounting dimensions may be exposed as composable primitives, without imposing a complete lifecycle or jurisdiction-specific policy. Customer-defined orchestration must not bypass ledger invariants, and arbitrary scripts/plugins must not execute inside the critical posting transaction. No Rust code, schema, or runtime behavior was changed.
- **Verification:** Confirmed the repository default branch was `main` at `e8bd390305221828b5c0c16a364f8fe68e2ff8f6`. Created branch `docs/ledger-engine-primitives-boundary` from `main`; `main` was not modified. Read the existing `AGENTS.md` and preserved its prior content while adding the new section. Documentation-only change; no tests or builds were run.
- **Full final response:**

Agreed. I prefer this direction for ledger-core: a low-level, reusable financial ledger engine that provides composable primitives and strong financial guarantees, while banks compose their own business workflows.

The engine owns:
- Accounts, transactions, entries and balances.
- Holds, releases and reversals.
- Idempotency and durable command processing.
- Concurrency control and writer fencing.
- Atomic posting, currency/amount validation and immutable audit history.

Banks and integrators own:
- Product-specific deposit, loan and payment workflows.
- Interest and fee calculations.
- Treasury and settlement processes.
- Accounting treatment and valuation schedules.
- Regulatory reporting, approvals and operational procedures.

Capabilities such as FX conversion, valuation adjustments, allocation and accounting dimensions should be exposed as low-level, strongly typed primitives. They should not silently impose one bank's accounting policy or one jurisdiction's rules. The engine can provide reusable helpers, but banks remain responsible for selecting and validating their own accounting treatment.

Customization belongs at the orchestration and policy boundary. It must never bypass balanced posting, atomicity, currency validation, idempotency, immutability, writer fencing or other core correctness guarantees. I would also avoid arbitrary customer scripts or plugins inside the critical posting transaction.

The design principle is: **ledger-core provides financial correctness primitives; banks provide the financial business logic.**

This is a documentation and engineering-guidance change only. No implementation of FX or accounting-policy behavior is implied by this decision.
