# Recovery Runbook

## Scope

The recovery drill is intentionally local-only. It refuses non-loopback database URLs and requires an explicit confirmation phrase. It creates a new database; it never drops or overwrites an existing database.

## Prerequisites

- PostgreSQL client tools: `pg_dump`, `pg_restore`, and `psql`.
- A local source database and a second local database URL for the restore target on the same loopback PostgreSQL server.
- A unique, simple database name for the new restore target; the restore URL path must match `RESTORE_DATABASE_NAME`.

Set the connection variables in your local environment without committing them:

```bash
export DATABASE_URL='postgres://user:password@localhost:5432/ledger'
export RESTORE_DATABASE_URL='postgres://user:password@localhost:5432/ledger_recovery'
export RESTORE_DATABASE_NAME='ledger_recovery'
export RECOVERY_DRILL_CONFIRM='I_UNDERSTAND_THIS_RESTORES_A_LOCAL_DATABASE'
```

The restore database must not already exist, and the source and target database names must differ. The script creates it with `CREATE DATABASE`, restores the custom-format dump, verifies connectivity, and runs `scripts/verify_recovery.sql` to check unbalanced entry groups, transactions without entries, currency mismatches, and account balance drift.

## Run

```bash
make recovery-drill
```

Expected result:

```text
recovery_drill=ok
```

The temporary dump is removed automatically. The new restore database is deliberately retained for inspection. Drop it only after reviewing the drill and confirming it is the intended local database.

## Operational recovery

- Keep PostgreSQL backups and point-in-time recovery configuration outside the application repository.
- Restore RabbitMQ topology through the engine startup path; durable queues and the DLQ are declared before consumption.
- Replay DLQ messages only with confirmation, bounded limits, and idempotent commands.
- If reconciliation pauses the writer, inspect drift and use the authenticated loopback `/failsafe/resume` endpoint only after the cause is resolved.
- Never expose PostgreSQL, RabbitMQ, management, or API listeners on non-loopback interfaces for this sandbox workflow.
