# Operations, scoped RBAC, and operator audit design

**Status:** Proposal for review. This document does not implement authentication, authorization, roles, approvals, or an operator audit log.

## 1. Purpose

Define the operational control plane for scoped ledger/book use: verified actors, least-privilege permissions, sensitive-action approvals, and append-only auditability. The design must preserve the current loopback-only API, durable command path, writer fencing, reconciliation safeguards, and compatibility behavior.

This document complements [ledger-book-isolation.md](ledger-book-isolation.md) and [time-policy-provenance.md](time-policy-provenance.md). It does not choose tenant mappings, accounting-policy exceptions, or production identity-provider integration.

## 2. Confirmed current controls

- The optional HTTP API binds only to a loopback address and currently requires one static bearer token for every route.
- Command intake uses the durable PostgreSQL outbox and RabbitMQ path; command UUIDs and payload hashes provide delivery idempotency.
- Writer leadership and fencing are database-backed. Reconciliation can pause writes, and `/failsafe/resume` requires an authenticated confirmed operator action after a clean check.
- DLQ replay requires confirmation, is bounded, and remains at-least-once with idempotent commands.
- Domain events and provenance review tables provide operational history, but there is no general append-only operator-action audit log or scoped role model.
- Metrics and health responses are operational telemetry; they are not an authorization or audit system.

## 3. Verified actor and scope model

Authentication must establish a verified actor identity before any role or scope is evaluated. A caller-supplied actor ID, tenant ID, book ID, or legal-entity string in JSON metadata is not proof of identity or authorization.

The proposed security context contains:

- stable actor ID and actor type;
- authenticated identity/reference and, where applicable, an identity-provider subject;
- assigned roles and role assignments with scope, validity interval, and version; and
- the requested ledger/book/tenant scope, resolved and authorized by the server.

Tenant and legal-entity references remain distinct from accounting book scope. A legal-entity string must not be used as a substitute for tenant authorization. Scope resolution must fail closed when the actor lacks a valid assignment for the requested scope.

The existing static token is a compatibility credential, not a scoped identity model. Mapping it to a role or default legacy book requires an explicit reviewed migration; it must not silently grant new privileged permissions.

## 4. Proposed permission model

Roles are logical building blocks, not a claim that the current system has them. A proposed baseline permission set is:

| Permission | Intended use |
| --- | --- |
| `ledger.read` | Read accounts, journals, statements, reports, and authorized operational state within scope |
| `command.intake` | Submit versioned commands for an authorized book/scope |
| `ledger.write` | Execute ordinary approved journal and account operations within scope |
| `ledger.review` | Review provenance, drift, idempotency exceptions, and reconciliation findings |
| `operator.reconcile` | Pause/resume writer and perform confirmed reconciliation recovery within authorized scope |
| `operator.replay` | Perform confirmed bounded DLQ replay without changing command identity |
| `policy.admin` | Administer asset mappings and versioned accounting policy profiles |
| `period.close` | Open/close accounting periods under the approved period policy |
| `approval.review` | Approve or reject sensitive operations with a bound subject and evidence hash |
| `audit.read` | Read operator audit records without receiving secrets or command payloads |
| `rbac.admin` | Administer role assignments and scope mappings |

The exact role names, permission combinations, and whether any role is global versus scope-local are approval decisions. Implementation must use a server-side permission matrix rather than trusting role names supplied by callers.

### 4.1 Sensitive operations

The following require explicit permission and, where the approved policy requires it, a separate valid approval:

- reversal or adjustment treatment for frozen/closed accounts;
- adjustment into a closed accounting period;
- asset precision/mapping changes after use;
- FX clearing-account or valuation-policy changes;
- policy publication or period closing;
- writer resume after reconciliation drift;
- DLQ replay and other recovery actions; and
- role/scope administration.

This list does not permit those operations by itself. The accounting and authorization policies that govern them remain explicit blockers.

### 4.2 Approval binding

An approval must bind:

- actor and approver identities;
- operation and target aggregate/scope;
- command payload or canonical evidence hash;
- policy version and reason;
- decision, timestamp, expiry/revocation state; and
- any required maker/checker separation.

Approvals are checked in the same database transaction as the protected mutation. Self-approval, stale approvals, approvals for a different payload, and cross-scope approvals must be rejected unless a separately approved policy explicitly permits them.

## 5. Append-only operator audit

Maintain a separate append-only operator audit record for administrative and security-sensitive actions. It is not a replacement for domain events, command receipts, or provenance records.

Each audit record should include:

- audit event ID and recorded timestamp;
- verified actor and authenticated identity reference;
- action and result;
- target scope, aggregate type/ID, and relevant command/correlation ID;
- reason, confirmation reference, approval reference, and policy version where applicable;
- before/after state hashes or a safe state reference; and
- correlation to the durable outbox/receipt or recovery action where applicable.

Audit records must not contain bearer tokens, database/AMQP credentials, private keys, full command payloads, or other secrets. Sensitive values are represented by hashes or safe references.

### 5.1 Actions covered

At minimum, cover writer pause/resume, confirmed DLQ replay, reconciliation review/resolution, policy/asset administration, period opening/closing, provenance review decisions, approval grants/revocations, and RBAC/scope changes.

### 5.2 Atomicity and delivery

For database-backed actions, write the audit record in the same transaction as the action whenever possible. If an action also requires broker confirmation or another external side effect, use a durable audit/outbox intent and completion records so a crash cannot leave an undocumented successful action. At-least-once delivery must not create duplicate audit effects; use stable audit event IDs and idempotent completion handling.

Audit history is append-only. Corrections are new linked records, not updates or deletes. Retention and legal-hold policy are operational decisions outside this document.

## 6. API and migration compatibility

- Preserve loopback-only binding and authenticated admin actions. Do not expose new administrative listeners or public tunnels.
- Existing routes remain compatible during expansion. Scoped authorization is added through a versioned authentication/authorization contract, not by changing the meaning of an existing token.
- Legacy commands retain their payload hashes and default-scope behavior. New scope/actor/policy fields require explicit versioning and omission or versioned hashing for legacy values.
- Backfill role assignments and audit mappings only from reviewed evidence. Do not invent actors, approvals, tenant mappings, or historical operator actions.
- Existing domain events remain available to consumers. Operator audit events use a separate event type/stream and safe payload schema.
- Contract legacy authentication or review paths only after scoped authorization and audit verification pass.

## 7. Verification matrix

Implementation must record actual results for:

- authentication failure, missing identity, invalid scope, and cross-scope denial tests;
- permission-matrix tests for every read, command, admin, approval, policy, period, replay, and audit action;
- maker/checker, self-approval, stale approval, wrong-payload, and cross-scope approval tests;
- writer fencing/reconciliation and confirmed replay tests under the new authorization layer;
- audit atomicity, crash recovery, duplicate delivery, append-only behavior, and secret-redaction tests;
- legacy token/command/API compatibility and reviewed role/scope backfill tests;
- loopback-only listener checks and relevant PostgreSQL/RabbitMQ/hosted CI tests.

No RBAC, approval, or operator-audit behavior is claimed implemented by this document.

## 8. Open decisions and approval gates

1. Final role names, permission matrix, and global versus scope-local assignments.
2. Default legacy token-to-actor/role/book mapping and migration evidence.
3. Maker/checker and self-approval rules for each sensitive operation.
4. Tenant/identity-provider integration and legal-entity/tenant semantics.
5. Audit retention, legal hold, and safe before/after state representation.
6. Authorization rules for policy administration, period closing, FX clearing, and frozen/closed-account adjustments.

Expand-only design and compatibility tests may proceed; privileged scoped operations and policy-dependent approvals may not be enabled until these decisions are recorded.
