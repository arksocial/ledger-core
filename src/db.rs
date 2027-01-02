use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::Duration;

use sqlx::{PgPool, Postgres, Row, Transaction};
use uuid::Uuid;

use crate::commands::{
    command_hash, command_type, CommandEnvelope, CommandExecution, CommandOutcome, ParsedCommand,
};
use crate::domain::{
    fx_derived_valuation_basis, fx_revaluation_delta, CreateAccountCmd, EntryInput, FxEntry,
    HoldFundsCmd, LedgerCommand, PostFxTransactionCmd, PostTransactionCmd, PostedTransaction,
    ReleaseHoldCmd, RevalueFxTransactionCmd, ReverseTransactionCmd, SetAccountStatusCmd,
    SetFxRateCmd,
};
use crate::error::LedgerError;

#[derive(Clone)]
pub struct LedgerRepository {
    pool: PgPool,
    writer: Option<WriterIdentity>,
}

#[derive(Clone)]
struct WriterIdentity {
    owner_id: Uuid,
    lease: Duration,
}

#[derive(Debug, Clone)]
pub struct OutboxRecord {
    pub command_id: Uuid,
    pub payload: String,
}

#[derive(Debug, Clone)]
pub struct DomainEventRecord {
    pub event_id: Uuid,
    pub event_type: String,
    pub aggregate_type: String,
    pub aggregate_id: Uuid,
    pub payload: String,
}

#[derive(Clone)]
struct AccountState {
    id: Uuid,
    currency: String,
    balance: i64,
    allow_negative: bool,
    held_balance: i64,
    status: String,
    dirty_bumps: i64,
}

type TransactionCacheEntry = (Uuid, Option<Uuid>);
type TransactionCacheCheckpoint = (String, Option<TransactionCacheEntry>);

struct BatchReadCache {
    accounts: HashMap<String, AccountState>,
    transactions: HashMap<String, TransactionCacheEntry>,
}

struct BatchCacheCheckpoint {
    accounts: Vec<(String, Option<AccountState>)>,
    transaction: Option<TransactionCacheCheckpoint>,
}

impl BatchReadCache {
    fn checkpoint(&self, command: &LedgerCommand) -> BatchCacheCheckpoint {
        let mut accounts = Vec::new();
        let mut transaction = None;
        if let LedgerCommand::PostTransaction(cmd) = command {
            let codes: BTreeSet<String> = cmd
                .entries
                .iter()
                .map(|entry| entry.account_code.clone())
                .collect();
            for code in codes {
                let state = self.accounts.get(&code).cloned();
                accounts.push((code, state));
            }
            transaction = Some((
                cmd.idempotency_key.clone(),
                self.transactions.get(&cmd.idempotency_key).copied(),
            ));
        }
        BatchCacheCheckpoint {
            accounts,
            transaction,
        }
    }

    fn restore(&mut self, checkpoint: BatchCacheCheckpoint) {
        for (code, state) in checkpoint.accounts {
            if let Some(state) = state {
                self.accounts.insert(code, state);
            } else {
                self.accounts.remove(&code);
            }
        }
        if let Some((key, transaction)) = checkpoint.transaction {
            if let Some(transaction) = transaction {
                self.transactions.insert(key, transaction);
            } else {
                self.transactions.remove(&key);
            }
        }
    }
}

impl AccountState {
    fn validate_entry_status(&self, account_code: &str, delta: i64) -> Result<(), LedgerError> {
        if self.status == "closed" {
            return Err(LedgerError::AccountClosed(account_code.to_string()));
        }
        if self.status == "frozen" && delta < 0 {
            return Err(LedgerError::AccountFrozen(account_code.to_string()));
        }
        Ok(())
    }

    fn validate_final_balance(
        &self,
        account_code: &str,
        current_balance: i64,
        delta: i64,
    ) -> Result<i64, LedgerError> {
        let next = current_balance
            .checked_add(delta)
            .ok_or(LedgerError::Overflow)?;
        if self.held_balance > 0 && next < self.held_balance {
            return Err(LedgerError::InsufficientFunds {
                account_code: account_code.to_string(),
                balance: current_balance - self.held_balance,
                delta,
            });
        }
        if !self.allow_negative && next < 0 {
            return Err(LedgerError::InsufficientFunds {
                account_code: account_code.to_string(),
                balance: current_balance,
                delta,
            });
        }
        Ok(next)
    }

    fn next_balance(
        &self,
        account_code: &str,
        current_balance: i64,
        delta: i64,
    ) -> Result<i64, LedgerError> {
        self.validate_entry_status(account_code, delta)?;
        self.validate_final_balance(account_code, current_balance, delta)
    }
}

const FX_PROVENANCE: &str = "post_fx_transaction";
const REVERSAL_PROVENANCE: &str = "reverse_transaction";

async fn fx_provenance_tx(
    tx: &mut Transaction<'_, Postgres>,
    transaction_id: Uuid,
) -> Result<bool, LedgerError> {
    Ok(sqlx::query_scalar(
        r#"
        SELECT EXISTS (
            SELECT 1
            FROM transactions t
            WHERE t.id = $1
              AND (
                  t.fx_provenance_verified
                  OR EXISTS (
                      SELECT 1
                      FROM command_receipts cr
                      WHERE cr.command_type = 'post_fx_transaction'
                        AND cr.status = 'succeeded'
                        AND jsonb_typeof(cr.result #> '{posted,transaction_id}') = 'string'
                        AND cr.result #>> '{posted,transaction_id}' = t.id::text
                        AND jsonb_typeof(cr.result #> '{posted,idempotency_key}') = 'string'
                        AND cr.result #>> '{posted,idempotency_key}' = t.idempotency_key
                        AND jsonb_typeof(cr.result #> '{posted,replayed}') = 'boolean'
                        AND cr.result #>> '{posted,replayed}' = 'false'
                  )
              )
        )
        "#,
    )
    .bind(transaction_id)
    .fetch_one(&mut **tx)
    .await?)
}

async fn require_fx_provenance_tx(
    tx: &mut Transaction<'_, Postgres>,
    transaction_id: Uuid,
) -> Result<(), LedgerError> {
    if fx_provenance_tx(tx, transaction_id).await? {
        return Ok(());
    }
    Err(LedgerError::FxProvenanceRequired(transaction_id))
}

fn require_reversal_provenance_tx(
    original_transaction_id: Uuid,
    reversal_transaction_id: Uuid,
) -> Result<(), LedgerError> {
    Err(LedgerError::ReversalProvenanceRequired {
        original_transaction_id,
        reversal_transaction_id,
    })
}

async fn record_provenance_review_tx(
    tx: &mut Transaction<'_, Postgres>,
    error: &LedgerError,
) -> Result<(), LedgerError> {
    match error {
        LedgerError::FxProvenanceRequired(transaction_id) => {
            sqlx::query(
                "INSERT INTO fx_transaction_provenance_review (transaction_id, reason) VALUES ($1, 'original_fx_provenance_unverified') ON CONFLICT DO NOTHING",
            )
            .bind(transaction_id)
            .execute(&mut **tx)
            .await?;
        }
        LedgerError::FxCorrectionProvenanceRequired(correction_id) => {
            sqlx::query(
                "INSERT INTO fx_revaluation_correction_review (correction_transaction_id, reason) VALUES ($1, 'correction_provenance_unverified') ON CONFLICT DO NOTHING",
            )
            .bind(correction_id)
            .execute(&mut **tx)
            .await?;
        }
        LedgerError::ReversalProvenanceRequired {
            original_transaction_id,
            reversal_transaction_id,
        } => {
            sqlx::query(
                "INSERT INTO transaction_reversal_review (original_transaction_id, reversal_transaction_id, reason) VALUES ($1, $2, 'legacy_reversal_provenance_unverified') ON CONFLICT DO NOTHING",
            )
            .bind(original_transaction_id)
            .bind(reversal_transaction_id)
            .execute(&mut **tx)
            .await?;
        }
        _ => {}
    }
    Ok(())
}

#[derive(Debug, Clone, Copy)]
struct FxReversalContext {
    original_transaction_id: Uuid,
    correction_transaction_id: Option<Uuid>,
}

async fn fx_reversal_context_tx(
    tx: &mut Transaction<'_, Postgres>,
    transaction_id: Uuid,
) -> Result<Option<FxReversalContext>, LedgerError> {
    let mut current = transaction_id;
    let mut seen = HashSet::new();
    loop {
        if !seen.insert(current) {
            return Err(LedgerError::Validation(
                "cycle detected in transaction reversal chain".into(),
            ));
        }
        let reversal = sqlx::query(
            "SELECT original_transaction_id, provenance_verified FROM transaction_reversals WHERE reversal_transaction_id = $1",
        )
        .bind(current)
        .fetch_optional(&mut **tx)
        .await?;
        if let Some(row) = reversal {
            let original: Uuid = row.get("original_transaction_id");
            let verified: bool = row.get("provenance_verified");
            if !verified {
                require_reversal_provenance_tx(original, current)?;
                return Ok(None);
            }
            current = original;
            continue;
        }
        let metadata = sqlx::query_scalar::<_, serde_json::Value>(
            "SELECT metadata FROM transactions WHERE id = $1",
        )
        .bind(current)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or_else(|| LedgerError::Validation("transaction not found".into()))?;
        let correction = sqlx::query(
            "SELECT original_transaction_id, provenance_verified FROM fx_revaluation_corrections WHERE correction_transaction_id = $1",
        )
        .bind(current)
        .fetch_optional(&mut **tx)
        .await?;
        if let Some(row) = correction {
            let original_transaction_id: Uuid = row.get("original_transaction_id");
            let verified: bool = row.get("provenance_verified");
            if !verified {
                return Err(LedgerError::FxCorrectionProvenanceRequired(current));
            }
            return Ok(Some(FxReversalContext {
                original_transaction_id,
                correction_transaction_id: Some(current),
            }));
        }
        if metadata.get("fx").is_some() {
            require_fx_provenance_tx(tx, current).await?;
            return Ok(Some(FxReversalContext {
                original_transaction_id: current,
                correction_transaction_id: None,
            }));
        }
        return Ok(None);
    }
}

async fn fx_valuation_basis_tx(
    tx: &mut Transaction<'_, Postgres>,
    original_transaction_id: Uuid,
    from_amount: i64,
    original_rate: &str,
    toggle_correction: Option<Uuid>,
) -> Result<String, LedgerError> {
    let rows = sqlx::query(
        r#"
        WITH RECURSIVE correction_rows AS (
            SELECT correction_transaction_id AS id, old_rate, new_rate, delta, created_at
            FROM fx_revaluation_corrections
            WHERE original_transaction_id = $1
              AND provenance_verified
        ),
        reversal_walk AS (
            SELECT cr.id AS correction_id, cr.id AS current_id, 0 AS reversal_count,
                   ARRAY[cr.id] AS seen
            FROM correction_rows cr
            UNION ALL
            SELECT rw.correction_id, tr.reversal_transaction_id, rw.reversal_count + 1,
                   rw.seen || tr.reversal_transaction_id
            FROM reversal_walk rw
            JOIN transaction_reversals tr ON tr.original_transaction_id = rw.current_id
            WHERE NOT (tr.reversal_transaction_id = ANY(rw.seen))
        ),
        terminal_reversals AS (
            SELECT rw.correction_id, rw.reversal_count
            FROM reversal_walk rw
            WHERE NOT EXISTS (
                SELECT 1
                FROM transaction_reversals tr
                WHERE tr.original_transaction_id = rw.current_id
            )
        )
        SELECT cr.id, cr.old_rate, cr.new_rate, cr.delta, tr.reversal_count
        FROM correction_rows cr
        LEFT JOIN terminal_reversals tr ON tr.correction_id = cr.id
        ORDER BY cr.created_at, cr.id
        "#,
    )
    .bind(original_transaction_id)
    .fetch_all(&mut **tx)
    .await?;
    let mut transitions = Vec::with_capacity(rows.len());
    let mut toggled = false;
    for row in rows {
        let correction_id: Uuid = row.get("id");
        let old_rate: String = row.get("old_rate");
        let new_rate: String = row.get("new_rate");
        let delta: i64 = row.get("delta");
        if fx_revaluation_delta(from_amount, &old_rate, &new_rate)? != delta {
            return Err(LedgerError::Validation(
                "FX revaluation correction delta does not match its registry record".into(),
            ));
        }
        let reversal_count: Option<i32> = row.get("reversal_count");
        let reversal_count = reversal_count.ok_or_else(|| {
            LedgerError::Validation("cycle detected in transaction reversal chain".into())
        })?;
        let mut active = reversal_count % 2 == 0;
        if toggle_correction == Some(correction_id) {
            active = !active;
            toggled = true;
        }
        if active {
            transitions.push((old_rate, new_rate));
        }
    }
    if toggle_correction.is_some() && !toggled {
        return Err(LedgerError::Validation(
            "FX revaluation correction not found".into(),
        ));
    }
    fx_derived_valuation_basis(original_rate, &transitions)
}

async fn reversal_replay_tx(
    tx: &mut Transaction<'_, Postgres>,
    transaction_id: Uuid,
    idempotency_key: &str,
    payload_hash: Uuid,
    entry_count: usize,
) -> Result<Option<PostedTransaction>, LedgerError> {
    if let Some(row) = sqlx::query(
        r#"
        SELECT tr.reversal_transaction_id, tr.provenance_verified, t.idempotency_key AS reversal_idempotency_key, t.payload_hash
        FROM transaction_reversals tr
        JOIN transactions t ON t.id = tr.reversal_transaction_id
        WHERE tr.original_transaction_id = $1
        "#,
    )
    .bind(transaction_id)
    .fetch_optional(&mut **tx)
    .await?
    {
        let reversal_id: Uuid = row.get("reversal_transaction_id");
        let verified: bool = row.get("provenance_verified");
        if !verified {
            require_reversal_provenance_tx(transaction_id, reversal_id)?;
            return Ok(None);
        }
        let existing_key: String = row.get("reversal_idempotency_key");
        if existing_key == idempotency_key {
            let existing_hash: Option<Uuid> = row.get("payload_hash");
            ensure_idempotency_hash(existing_hash, payload_hash, idempotency_key)?;
        }
        let existing_id: Uuid = row.get("reversal_transaction_id");
        return Ok(Some(PostedTransaction {
            transaction_id: existing_id,
            idempotency_key: idempotency_key.to_string(),
            entry_count,
            replayed: true,
        }));
    }

    if let Some(row) = sqlx::query(
        "SELECT id, payload_hash FROM transactions WHERE idempotency_key = $1",
    )
    .bind(idempotency_key)
    .fetch_optional(&mut **tx)
    .await?
    {
        let existing_hash: Option<Uuid> = row.get("payload_hash");
        ensure_idempotency_hash(existing_hash, payload_hash, idempotency_key)?;
        let existing_id: Uuid = row.get("id");
        return Ok(Some(PostedTransaction {
            transaction_id: existing_id,
            idempotency_key: idempotency_key.to_string(),
            entry_count,
            replayed: true,
        }));
    }

    Ok(None)
}

async fn finish_transaction<T>(
    tx: Transaction<'_, Postgres>,
    result: Result<T, LedgerError>,
) -> Result<T, LedgerError> {
    match result {
        Ok(value) => {
            tx.commit().await?;
            Ok(value)
        }
        Err(err) => {
            let _ = tx.rollback().await;
            Err(err)
        }
    }
}

fn idempotency_hash<T: serde::Serialize>(
    command_type: &str,
    command: &T,
) -> Result<Uuid, LedgerError> {
    let payload = serde_json::to_vec(command)?;
    let mut bytes = Vec::with_capacity(command_type.len() + payload.len() + 1);
    bytes.extend_from_slice(command_type.as_bytes());
    bytes.push(b':');
    bytes.extend_from_slice(&payload);
    Ok(Uuid::new_v5(&Uuid::NAMESPACE_OID, &bytes))
}

async fn lock_named_tx(
    tx: &mut Transaction<'_, Postgres>,
    domain: &str,
    value: &str,
) -> Result<(), LedgerError> {
    let key = format!("{domain}:{value}");
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(key)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

async fn lock_keys_tx(
    tx: &mut Transaction<'_, Postgres>,
    domain: &str,
    keys: &[String],
) -> Result<(), LedgerError> {
    let mut keys = keys.to_vec();
    keys.sort();
    keys.dedup();
    for key in keys {
        lock_named_tx(tx, domain, &key).await?;
    }
    Ok(())
}

fn ensure_idempotency_hash(
    existing_hash: Option<Uuid>,
    payload_hash: Uuid,
    idempotency_key: &str,
) -> Result<(), LedgerError> {
    match existing_hash {
        Some(existing_hash) if existing_hash == payload_hash => Ok(()),
        Some(_) => Err(LedgerError::Validation(format!(
            "idempotency key {idempotency_key} is already associated with a different payload"
        ))),
        None => Err(LedgerError::Validation(format!(
            "idempotency key {idempotency_key} has no payload hash and requires manual review"
        ))),
    }
}

impl LedgerRepository {
    pub fn new(pool: PgPool) -> Self {
        Self::new_fenced(pool, Duration::from_secs(30))
    }

    pub fn new_unfenced(pool: PgPool) -> Self {
        Self { pool, writer: None }
    }

    pub fn new_fenced(pool: PgPool, lease: Duration) -> Self {
        Self {
            pool,
            writer: Some(WriterIdentity {
                owner_id: Uuid::now_v7(),
                lease,
            }),
        }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub async fn writer_paused(&self) -> Result<bool, LedgerError> {
        Ok(sqlx::query_scalar("SELECT paused FROM writer_failsafe WHERE singleton = 1")
            .fetch_one(&self.pool)
            .await?)
    }

    pub async fn pause_writer(&self, reason: &str) -> Result<(), LedgerError> {
        let mut tx = self.pool.begin().await?;
        let result = sqlx::query(
            "UPDATE writer_failsafe SET paused = TRUE, reason = $1, updated_at = NOW() WHERE singleton = 1",
        )
        .bind(reason)
        .execute(&mut *tx)
        .await
        .map(|_| ())
        .map_err(LedgerError::from);
        finish_transaction(tx, result).await
    }

    pub async fn resume_writer(&self, reason: &str) -> Result<(), LedgerError> {
        let mut tx = self.pool.begin().await?;
        let result = sqlx::query(
            "UPDATE writer_failsafe SET paused = FALSE, reason = $1, updated_at = NOW() WHERE singleton = 1",
        )
        .bind(reason)
        .execute(&mut *tx)
        .await
        .map(|_| ())
        .map_err(LedgerError::from);
        finish_transaction(tx, result).await
    }

    async fn record_provenance_review(&self, error: &LedgerError) -> Result<(), LedgerError> {
        if !matches!(
            error,
            LedgerError::FxProvenanceRequired(_)
                | LedgerError::FxCorrectionProvenanceRequired(_)
                | LedgerError::ReversalProvenanceRequired { .. }
        ) {
            return Ok(());
        }
        let mut tx = self.pool.begin().await?;
        let result = record_provenance_review_tx(&mut tx, error).await;
        finish_transaction(tx, result).await
    }

    pub fn is_fenced(&self) -> bool {
        self.writer.is_some()
    }

    pub fn writer_owner_id(&self) -> Option<Uuid> {
        self.writer.as_ref().map(|writer| writer.owner_id)
    }

    pub async fn run_migrations(&self) -> Result<(), sqlx::migrate::MigrateError> {
        sqlx::migrate!("./migrations").run(&self.pool).await
    }

    pub async fn acquire_writer_leadership(&self) -> Result<(), LedgerError> {
        let writer = self.writer.as_ref().ok_or_else(|| {
            LedgerError::Validation("repository is not configured for writer fencing".into())
        })?;
        let mut tx = self.pool.begin().await?;
        let result = self.ensure_writer_leadership(&mut tx, writer, true).await;
        finish_transaction(tx, result).await
    }

    pub async fn release_writer_leadership(&self) -> Result<(), LedgerError> {
        let Some(writer) = self.writer.as_ref() else {
            return Ok(());
        };
        let mut tx = self.pool.begin().await?;
        let result = sqlx::query(
            r#"
            UPDATE writer_leadership
            SET owner_id = NULL, expires_at = NOW(), heartbeat_at = NOW()
            WHERE singleton = 1 AND owner_id = $1
            "#,
        )
        .bind(writer.owner_id)
        .execute(&mut *tx)
        .await
        .map(|_| ())
        .map_err(LedgerError::from);
        finish_transaction(tx, result).await
    }

    async fn begin_write_tx(&self) -> Result<Transaction<'_, Postgres>, LedgerError> {
        let mut tx = self.pool.begin().await?;
        if let Some(writer) = self.writer.clone() {
            if let Err(err) = self.ensure_writer_leadership(&mut tx, &writer, false).await {
                let _ = tx.rollback().await;
                return Err(err);
            }
            if let Err(err) = self.ensure_writer_active(&mut tx, false).await {
                let _ = tx.rollback().await;
                return Err(err);
            }
        }
        Ok(tx)
    }

    async fn commit_write_transaction(
        &self,
        mut tx: Transaction<'_, Postgres>,
    ) -> Result<(), LedgerError> {
        if let Some(writer) = self.writer.clone() {
            if let Err(err) = self.ensure_writer_leadership(&mut tx, &writer, false).await {
                let _ = tx.rollback().await;
                return Err(err);
            }
            if let Err(err) = self.ensure_writer_active(&mut tx, true).await {
                let _ = tx.rollback().await;
                return Err(err);
            }
        }
        tx.commit().await?;
        Ok(())
    }

    async fn finish_write_transaction<T>(
        &self,
        tx: Transaction<'_, Postgres>,
        result: Result<T, LedgerError>,
    ) -> Result<T, LedgerError> {
        match result {
            Ok(value) => {
                self.commit_write_transaction(tx).await?;
                Ok(value)
            }
            Err(err) => {
                let _ = tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn ensure_writer_active(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        lock: bool,
    ) -> Result<(), LedgerError> {
        let paused: bool = if lock {
            sqlx::query_scalar("SELECT paused FROM writer_failsafe WHERE singleton = 1 FOR UPDATE")
                .fetch_one(&mut **tx)
                .await?
        } else {
            sqlx::query_scalar("SELECT paused FROM writer_failsafe WHERE singleton = 1")
                .fetch_one(&mut **tx)
                .await?
        };
        if paused {
            return Err(LedgerError::Transient(
                "writer is paused by reconciliation".into(),
            ));
        }
        Ok(())
    }

    async fn ensure_writer_leadership(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        writer: &WriterIdentity,
        allow_acquire: bool,
    ) -> Result<(), LedgerError> {
        let row = sqlx::query(
            r#"
            SELECT owner_id, fence_token, (expires_at > clock_timestamp()) AS unexpired
            FROM writer_leadership
            WHERE singleton = 1
            FOR UPDATE
            "#,
        )
        .fetch_one(&mut **tx)
        .await?;
        let current_owner: Option<Uuid> = row.get("owner_id");
        let current_token: i64 = row.get("fence_token");
        let unexpired: bool = row.get("unexpired");
        let same_owner = current_owner == Some(writer.owner_id);

        if unexpired && !same_owner {
            return Err(LedgerError::WriterNotLeader);
        }
        if !unexpired && !allow_acquire {
            return Err(if same_owner {
                LedgerError::WriterFenced
            } else {
                LedgerError::WriterNotLeader
            });
        }

        let next_token = if same_owner && unexpired {
            current_token
        } else {
            current_token
                .checked_add(1)
                .ok_or(LedgerError::Overflow)?
        };
        let updated = sqlx::query(
            r#"
            UPDATE writer_leadership
            SET owner_id = $1,
                fence_token = $2,
                expires_at = clock_timestamp() + make_interval(secs => $3),
                heartbeat_at = clock_timestamp()
            WHERE singleton = 1
            "#,
        )
        .bind(writer.owner_id)
        .bind(next_token)
        .bind(writer.lease.as_secs_f64())
        .execute(&mut **tx)
        .await?;
        if updated.rows_affected() != 1 {
            return Err(LedgerError::WriterFenced);
        }
        Ok(())
    }

    pub async fn enqueue_command(&self, envelope: &CommandEnvelope) -> Result<bool, LedgerError> {
        let payload_hash = command_hash(&envelope.command)?;
        let payload = serde_json::to_value(envelope)?;
        let mut tx = self.pool.begin().await?;
        let inserted = sqlx::query(
            r#"
            INSERT INTO command_outbox (command_id, command_type, payload, payload_hash)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (command_id) DO NOTHING
            RETURNING command_id
            "#,
        )
        .bind(envelope.command_id)
        .bind(command_type(&envelope.command))
        .bind(&payload)
        .bind(payload_hash)
        .fetch_optional(&mut *tx)
        .await?;

        if inserted.is_some() {
            tx.commit().await?;
            return Ok(true);
        }

        let existing =
            sqlx::query("SELECT payload_hash FROM command_outbox WHERE command_id = $1 FOR UPDATE")
                .bind(envelope.command_id)
                .fetch_one(&mut *tx)
                .await?;
        let existing_hash: Uuid = existing.get("payload_hash");
        if existing_hash != payload_hash {
            let _ = tx.rollback().await;
            return Err(LedgerError::Validation(
                "command ID is already associated with a different payload".into(),
            ));
        }
        tx.commit().await?;
        Ok(false)
    }

    pub async fn enqueue_commands_batch(
        &self,
        envelopes: &[CommandEnvelope],
    ) -> Result<Vec<Result<bool, LedgerError>>, LedgerError> {
        if envelopes.is_empty() {
            return Ok(Vec::new());
        }
        if envelopes.len() == 1 {
            return Ok(vec![self.enqueue_command(&envelopes[0]).await]);
        }

        let mut command_ids = Vec::with_capacity(envelopes.len());
        let mut command_types = Vec::with_capacity(envelopes.len());
        let mut payloads = Vec::with_capacity(envelopes.len());
        let mut payload_hashes = Vec::with_capacity(envelopes.len());
        let mut seen_in_batch: HashMap<Uuid, Uuid> = HashMap::with_capacity(envelopes.len());
        let mut per_item: Vec<Option<Result<bool, LedgerError>>> =
            (0..envelopes.len()).map(|_| None).collect();
        let mut insert_indices = Vec::with_capacity(envelopes.len());

        for (idx, envelope) in envelopes.iter().enumerate() {
            let payload_hash = command_hash(&envelope.command)?;
            if let Some(first_hash) = seen_in_batch.get(&envelope.command_id) {
                if *first_hash != payload_hash {
                    per_item[idx] = Some(Err(LedgerError::Validation(
                        "command ID is already associated with a different payload".into(),
                    )));
                } else {
                    per_item[idx] = Some(Ok(false));
                }
                continue;
            }
            seen_in_batch.insert(envelope.command_id, payload_hash);
            let payload = serde_json::to_value(envelope)?;
            command_ids.push(envelope.command_id);
            command_types.push(command_type(&envelope.command));
            payloads.push(payload);
            payload_hashes.push(payload_hash);
            insert_indices.push((idx, envelope.command_id, payload_hash));
        }

        if !command_ids.is_empty() {
            let mut tx = self.pool.begin().await?;
            let inserted_rows = sqlx::query(
                r#"
                INSERT INTO command_outbox (command_id, command_type, payload, payload_hash)
                SELECT * FROM UNNEST($1::uuid[], $2::text[], $3::jsonb[], $4::uuid[])
                ON CONFLICT (command_id) DO NOTHING
                RETURNING command_id
                "#,
            )
            .bind(&command_ids)
            .bind(&command_types)
            .bind(&payloads)
            .bind(&payload_hashes)
            .fetch_all(&mut *tx)
            .await?;

            let mut inserted: HashSet<Uuid> = HashSet::with_capacity(inserted_rows.len());
            for row in inserted_rows {
                inserted.insert(row.get("command_id"));
            }

            let mut conflict_ids = Vec::new();
            for &(idx, command_id, _) in &insert_indices {
                if inserted.contains(&command_id) {
                    per_item[idx] = Some(Ok(true));
                } else {
                    conflict_ids.push(command_id);
                }
            }

            if !conflict_ids.is_empty() {
                let existing_rows = sqlx::query(
                    "SELECT command_id, payload_hash FROM command_outbox WHERE command_id = ANY($1)",
                )
                .bind(&conflict_ids)
                .fetch_all(&mut *tx)
                .await?;
                let mut existing_hashes: HashMap<Uuid, Uuid> =
                    HashMap::with_capacity(existing_rows.len());
                for row in existing_rows {
                    let cid: Uuid = row.get("command_id");
                    let hash: Uuid = row.get("payload_hash");
                    existing_hashes.insert(cid, hash);
                }
                for &(idx, command_id, payload_hash) in &insert_indices {
                    if per_item[idx].is_some() {
                        continue;
                    }
                    match existing_hashes.get(&command_id) {
                        Some(existing_hash) if *existing_hash == payload_hash => {
                            per_item[idx] = Some(Ok(false));
                        }
                        Some(_) => {
                            per_item[idx] = Some(Err(LedgerError::Validation(
                                "command ID is already associated with a different payload".into(),
                            )));
                        }
                        None => {
                            per_item[idx] = Some(Ok(false));
                        }
                    }
                }
            }

            tx.commit().await?;
        }

        Ok(per_item
            .into_iter()
            .map(|item| item.unwrap_or(Ok(false)))
            .collect())
    }

    pub async fn pending_outbox(&self, limit: usize) -> Result<Vec<OutboxRecord>, LedgerError> {
        let rows = sqlx::query(
            r#"
            SELECT command_id, payload::text AS payload
            FROM command_outbox
            WHERE status = 'pending'
            ORDER BY created_at, command_id
            LIMIT $1
            "#,
        )
        .bind(limit.min(1_000) as i64)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|row| OutboxRecord {
                command_id: row.get("command_id"),
                payload: row.get("payload"),
            })
            .collect())
    }

    pub async fn mark_outbox_sent(&self, command_id: Uuid) -> Result<(), LedgerError> {
        sqlx::query(
            "UPDATE command_outbox SET status = 'sent', sent_at = NOW() WHERE command_id = $1",
        )
        .bind(command_id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn mark_outbox_sent_batch(&self, command_ids: &[Uuid]) -> Result<(), LedgerError> {
        if command_ids.is_empty() {
            return Ok(());
        }
        sqlx::query(
            "UPDATE command_outbox SET status = 'sent', sent_at = NOW() WHERE command_id = ANY($1)",
        )
        .bind(command_ids)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn pending_domain_events(
        &self,
        limit: usize,
    ) -> Result<Vec<DomainEventRecord>, LedgerError> {
        let rows = sqlx::query(
            r#"
            SELECT event_id, event_type, aggregate_type, aggregate_id, payload::text AS payload
            FROM domain_events
            WHERE status = 'pending'
            ORDER BY created_at, event_id
            LIMIT $1
            "#,
        )
        .bind(limit.min(1_000) as i64)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows
            .into_iter()
            .map(|row| DomainEventRecord {
                event_id: row.get("event_id"),
                event_type: row.get("event_type"),
                aggregate_type: row.get("aggregate_type"),
                aggregate_id: row.get("aggregate_id"),
                payload: row.get("payload"),
            })
            .collect())
    }

    pub async fn mark_domain_events_sent_batch(
        &self,
        event_ids: &[Uuid],
    ) -> Result<(), LedgerError> {
        if event_ids.is_empty() {
            return Ok(());
        }
        sqlx::query(
            "UPDATE domain_events SET status = 'sent', sent_at = NOW() WHERE event_id = ANY($1) AND status = 'pending'",
        )
        .bind(event_ids)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn command_attempt_count(&self, command_id: Uuid) -> Result<u32, LedgerError> {
        let row = sqlx::query("SELECT attempt_count FROM command_attempts WHERE command_id = $1")
            .bind(command_id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row
            .map(|row| {
                let count: i32 = row.get("attempt_count");
                count.max(0) as u32
            })
            .unwrap_or(0))
    }

    pub async fn record_command_attempt(
        &self,
        command_id: Uuid,
        error: &LedgerError,
    ) -> Result<u32, LedgerError> {
        let mut tx = self.begin_write_tx().await?;
        let result = sqlx::query(
            r#"
            INSERT INTO command_attempts (command_id, attempt_count, last_error)
            VALUES ($1, 1, $2)
            ON CONFLICT (command_id) DO UPDATE SET
                attempt_count = command_attempts.attempt_count + 1,
                last_error = EXCLUDED.last_error,
                updated_at = NOW()
            RETURNING attempt_count
            "#,
        )
        .bind(command_id)
        .bind(error.to_string())
        .fetch_one(&mut *tx)
        .await
        .map(|row| {
            let count: i32 = row.get("attempt_count");
            count.max(0) as u32
        })
        .map_err(LedgerError::from);
        self.finish_write_transaction(tx, result).await
    }

    pub async fn clear_command_attempt(&self, command_id: Uuid) -> Result<(), LedgerError> {
        let mut tx = self.begin_write_tx().await?;
        let result = sqlx::query("DELETE FROM command_attempts WHERE command_id = $1")
            .bind(command_id)
            .execute(&mut *tx)
            .await
            .map(|_| ())
            .map_err(LedgerError::from);
        self.finish_write_transaction(tx, result).await
    }

    pub async fn execute_command(
        &self,
        parsed: &ParsedCommand,
    ) -> Result<CommandExecution, LedgerError> {
        let envelope = &parsed.envelope;
        let mut tx = self.begin_write_tx().await?;
        let existing = sqlx::query(
            r#"
            SELECT status, payload_hash, result, error
            FROM command_receipts
            WHERE command_id = $1
            FOR UPDATE
            "#,
        )
        .bind(envelope.command_id)
        .fetch_optional(&mut *tx)
        .await?;

        if let Some(row) = existing {
            let existing_hash: Uuid = row.get("payload_hash");
            if existing_hash != parsed.payload_hash {
                let _ = tx.rollback().await;
                return Err(LedgerError::Validation(
                    "command ID is already associated with a different payload".into(),
                ));
            }
            let status: String = row.get("status");
            match status.as_str() {
                "succeeded" => {
                    let result: serde_json::Value = row.get("result");
                    let outcome: CommandOutcome = serde_json::from_value(result)?;
                    return self
                        .finish_write_transaction(
                            tx,
                            Ok(CommandExecution {
                                outcome,
                                replayed: true,
                            }),
                        )
                        .await;
                }
                "failed_permanent" if !parsed.replay => {
                    let error: String = row.get("error");
                    let _ = tx.rollback().await;
                    return Err(LedgerError::Validation(error));
                }
                "failed_permanent" => {
                    sqlx::query("DELETE FROM command_receipts WHERE command_id = $1")
                        .bind(envelope.command_id)
                        .execute(&mut *tx)
                        .await?;
                }
                _ => {
                    let _ = tx.rollback().await;
                    return Err(LedgerError::Transient(
                        "command receipt is still processing".into(),
                    ));
                }
            }
        }

        sqlx::query(
            r#"
            INSERT INTO command_receipts (command_id, command_type, payload_hash, status)
            VALUES ($1, $2, $3, 'processing')
            "#,
        )
        .bind(envelope.command_id)
        .bind(command_type(&envelope.command))
        .bind(parsed.payload_hash)
        .execute(&mut *tx)
        .await?;
        sqlx::query("SAVEPOINT ledger_command")
            .execute(&mut *tx)
            .await?;

        let result = self.execute_command_tx(&mut tx, &envelope.command).await;
        match result {
            Ok(outcome) => {
                let replayed =
                    matches!(&outcome, CommandOutcome::Posted(posted) if posted.replayed);
                let result_value = serde_json::to_value(&outcome)?;
                sqlx::query(
                    r#"
                    UPDATE command_receipts
                    SET status = 'succeeded', result = $1, error = NULL, updated_at = NOW()
                    WHERE command_id = $2
                    "#,
                )
                .bind(result_value)
                .bind(envelope.command_id)
                .execute(&mut *tx)
                .await?;
                sqlx::query("DELETE FROM command_attempts WHERE command_id = $1")
                    .bind(envelope.command_id)
                    .execute(&mut *tx)
                    .await?;
                sqlx::query("RELEASE SAVEPOINT ledger_command")
                    .execute(&mut *tx)
                    .await?;
                self.finish_write_transaction(tx, Ok(CommandExecution { outcome, replayed })).await
            }
            Err(err) => {
                sqlx::query("ROLLBACK TO SAVEPOINT ledger_command")
                    .execute(&mut *tx)
                    .await?;
                record_provenance_review_tx(&mut tx, &err).await?;
                if err.is_permanent() {
                    sqlx::query(
                        r#"
                        UPDATE command_receipts
                        SET status = 'failed_permanent', error = $1, updated_at = NOW()
                        WHERE command_id = $2
                        "#,
                    )
                    .bind(err.to_string())
                    .bind(envelope.command_id)
                    .execute(&mut *tx)
                    .await?;
                    sqlx::query("DELETE FROM command_attempts WHERE command_id = $1")
                        .bind(envelope.command_id)
                        .execute(&mut *tx)
                        .await?;
                    sqlx::query("RELEASE SAVEPOINT ledger_command")
                        .execute(&mut *tx)
                        .await?;
                    self.commit_write_transaction(tx).await?;
                    Err(err)
                } else {
                    let _ = tx.rollback().await;
                    Err(err)
                }
            }
        }
    }

    pub async fn execute_post_transaction_batch(
        &self,
        parsed_commands: &[ParsedCommand],
    ) -> Result<Vec<Result<CommandExecution, LedgerError>>, LedgerError> {
        if parsed_commands.is_empty() {
            return Ok(Vec::new());
        }
        let mut tx = self.begin_write_tx().await?;
        let result = self
            .execute_post_transaction_batch_tx(&mut tx, parsed_commands)
            .await;
        self.finish_write_transaction(tx, result).await
    }

    async fn execute_post_transaction_batch_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        parsed_commands: &[ParsedCommand],
    ) -> Result<Vec<Result<CommandExecution, LedgerError>>, LedgerError> {
        let mut account_codes = BTreeSet::new();
        let mut idempotency_keys = Vec::with_capacity(parsed_commands.len());
        for parsed in parsed_commands {
            let LedgerCommand::PostTransaction(cmd) = &parsed.envelope.command else {
                return Err(LedgerError::Validation(
                    "consumer batches only support regular post transactions".into(),
                ));
            };
            idempotency_keys.push(cmd.idempotency_key.clone());
            account_codes.extend(cmd.entries.iter().map(|entry| entry.account_code.clone()));
        }
        lock_keys_tx(tx, "transaction", &idempotency_keys).await?;

        let codes: Vec<String> = account_codes.into_iter().collect();
        let account_rows = if codes.is_empty() {
            Vec::new()
        } else {
            sqlx::query(
                r#"
                SELECT id, code, currency, balance, allow_negative, held_balance, status
                FROM accounts
                WHERE code = ANY($1)
                ORDER BY code
                FOR UPDATE
                "#,
            )
            .bind(&codes)
            .fetch_all(&mut **tx)
            .await?
        };
        let mut accounts = HashMap::with_capacity(account_rows.len());
        for row in account_rows {
            let code: String = row.get("code");
            let currency: String = row.get("currency");
            accounts.insert(
                code,
                AccountState {
                    id: row.get("id"),
                    currency: currency.trim().to_string(),
                    balance: row.get("balance"),
                    allow_negative: row.get("allow_negative"),
                    held_balance: row.get("held_balance"),
                    status: row.get("status"),
                    dirty_bumps: 0,
                },
            );
        }

        let transaction_rows = if idempotency_keys.is_empty() {
            Vec::new()
        } else {
            sqlx::query(
                "SELECT idempotency_key, id, payload_hash FROM transactions WHERE idempotency_key = ANY($1)",
            )
            .bind(&idempotency_keys)
            .fetch_all(&mut **tx)
            .await?
        };
        let mut transactions = HashMap::with_capacity(transaction_rows.len());
        for row in transaction_rows {
            let key: String = row.get("idempotency_key");
            let id: Uuid = row.get("id");
            let payload_hash: Option<Uuid> = row.get("payload_hash");
            transactions.insert(key, (id, payload_hash));
        }
        let command_ids: Vec<Uuid> = parsed_commands
            .iter()
            .map(|parsed| parsed.envelope.command_id)
            .collect();
        let mut unique_command_ids = HashSet::with_capacity(command_ids.len());
        let has_dup_command_id = command_ids.iter().any(|id| !unique_command_ids.insert(*id));
        let receipt_rows = if command_ids.is_empty() {
            Vec::new()
        } else {
            sqlx::query("SELECT command_id FROM command_receipts WHERE command_id = ANY($1)")
                .bind(&command_ids)
                .fetch_all(&mut **tx)
                .await?
        };
        let can_bulk_fast_path =
            !has_dup_command_id && receipt_rows.is_empty() && transactions.is_empty();

        if can_bulk_fast_path {
            let mut bulk_accounts = accounts.clone();
            let mut seen_idem_keys = HashSet::with_capacity(parsed_commands.len());
            let mut tx_ids = Vec::with_capacity(parsed_commands.len());
            let mut tx_keys = Vec::with_capacity(parsed_commands.len());
            let mut tx_descs = Vec::with_capacity(parsed_commands.len());
            let mut tx_metas = Vec::with_capacity(parsed_commands.len());
            let mut tx_payload_hashes = Vec::with_capacity(parsed_commands.len());
            let mut ent_tx_ids = Vec::with_capacity(parsed_commands.len() * 2);
            let mut ent_acct_ids = Vec::with_capacity(parsed_commands.len() * 2);
            let mut ent_currencies = Vec::with_capacity(parsed_commands.len() * 2);
            let mut ent_amounts = Vec::with_capacity(parsed_commands.len() * 2);
            let mut ent_balances_after = Vec::with_capacity(parsed_commands.len() * 2);
            let mut rcpt_cmd_ids = Vec::with_capacity(parsed_commands.len());
            let mut rcpt_cmd_types = Vec::with_capacity(parsed_commands.len());
            let mut rcpt_payload_hashes = Vec::with_capacity(parsed_commands.len());
            let mut rcpt_results = Vec::with_capacity(parsed_commands.len());
            let mut results = Vec::with_capacity(parsed_commands.len());
            let mut all_valid = true;

            for parsed in parsed_commands {
                let LedgerCommand::PostTransaction(cmd) = &parsed.envelope.command else {
                    all_valid = false;
                    break;
                };
                if !seen_idem_keys.insert(cmd.idempotency_key.as_str()) {
                    all_valid = false;
                    break;
                }
                if cmd.validate().is_err() {
                    all_valid = false;
                    break;
                }
                let mut touched: HashMap<&str, (i64, i64)> = HashMap::new();
                let mut net_deltas: HashMap<&str, i64> = HashMap::new();
                let currency = cmd.currency.to_ascii_uppercase();
                let mut item_valid = true;
                for entry in &cmd.entries {
                    let Some(state) = bulk_accounts.get_mut(entry.account_code.as_str()) else {
                        item_valid = false;
                        break;
                    };
                    if state.currency != currency {
                        item_valid = false;
                        break;
                    }
                    if state
                        .validate_entry_status(entry.account_code.as_str(), entry.amount)
                        .is_err()
                    {
                        item_valid = false;
                        break;
                    }
                    let Some(next_balance) = state.balance.checked_add(entry.amount) else {
                        item_valid = false;
                        break;
                    };
                    let Some(next_delta) = net_deltas
                        .entry(entry.account_code.as_str())
                        .or_insert(0)
                        .checked_add(entry.amount)
                    else {
                        item_valid = false;
                        break;
                    };
                    net_deltas.insert(entry.account_code.as_str(), next_delta);
                    touched
                        .entry(entry.account_code.as_str())
                        .or_insert((state.balance, state.dirty_bumps));
                    state.balance = next_balance;
                    state.dirty_bumps += 1;
                }
                if item_valid {
                    for (code, delta) in &net_deltas {
                        let Some(&(start_balance, _)) = touched.get(*code) else {
                            item_valid = false;
                            break;
                        };
                        let Some(state) = bulk_accounts.get(*code) else {
                            item_valid = false;
                            break;
                        };
                        if state
                            .validate_final_balance(code, start_balance, *delta)
                            .is_err()
                        {
                            item_valid = false;
                            break;
                        }
                    }
                }
                if !item_valid {
                    all_valid = false;
                    break;
                }
                let tx_id = Uuid::now_v7();
                let tx_payload_hash = idempotency_hash("post_transaction", cmd)?;
                tx_ids.push(tx_id);
                tx_keys.push(cmd.idempotency_key.clone());
                tx_descs.push(cmd.description.clone());
                tx_metas.push(cmd.metadata.clone());
                tx_payload_hashes.push(tx_payload_hash);

                // Recompute balance_after in entry order from saved starting balances.
                let mut running: HashMap<&str, i64> = touched
                    .iter()
                    .map(|(&code, &(start_bal, _))| (code, start_bal))
                    .collect();
                for entry in &cmd.entries {
                    let state = bulk_accounts.get(entry.account_code.as_str()).unwrap();
                    let cur = running.get_mut(entry.account_code.as_str()).unwrap();
                    *cur += entry.amount;
                    ent_tx_ids.push(tx_id);
                    ent_acct_ids.push(state.id);
                    ent_currencies.push(currency.clone());
                    ent_amounts.push(entry.amount);
                    ent_balances_after.push(*cur);
                }

                let outcome = CommandOutcome::Posted(PostedTransaction {
                    transaction_id: tx_id,
                    idempotency_key: cmd.idempotency_key.clone(),
                    entry_count: cmd.entries.len(),
                    replayed: false,
                });
                let result_value = serde_json::to_value(&outcome)?;
                rcpt_cmd_ids.push(parsed.envelope.command_id);
                rcpt_cmd_types.push(command_type(&parsed.envelope.command));
                rcpt_payload_hashes.push(parsed.payload_hash);
                rcpt_results.push(result_value);
                results.push(Ok(CommandExecution {
                    outcome,
                    replayed: false,
                }));
            }

            if all_valid && !tx_ids.is_empty() {
                sqlx::query(
                    r#"
                    INSERT INTO transactions (id, idempotency_key, description, metadata, payload_hash)
                    SELECT * FROM UNNEST($1::uuid[], $2::text[], $3::text[], $4::jsonb[], $5::uuid[])
                    "#,
                )
                .bind(&tx_ids)
                .bind(&tx_keys)
                .bind(&tx_descs)
                .bind(&tx_metas)
                .bind(&tx_payload_hashes)
                .execute(&mut **tx)
                .await?;

                sqlx::query(
                    r#"
                    INSERT INTO entries (transaction_id, account_id, currency, amount, balance_after)
                    SELECT * FROM UNNEST($1::uuid[], $2::uuid[], $3::text[], $4::bigint[], $5::bigint[])
                    "#,
                )
                .bind(&ent_tx_ids)
                .bind(&ent_acct_ids)
                .bind(&ent_currencies)
                .bind(&ent_amounts)
                .bind(&ent_balances_after)
                .execute(&mut **tx)
                .await?;

                let mut upd_ids: Vec<Uuid> = Vec::new();
                let mut upd_bals: Vec<i64> = Vec::new();
                let mut upd_bumps: Vec<i64> = Vec::new();
                for state in bulk_accounts.values() {
                    if state.dirty_bumps > 0 {
                        upd_ids.push(state.id);
                        upd_bals.push(state.balance);
                        upd_bumps.push(state.dirty_bumps);
                    }
                }
                if !upd_ids.is_empty() {
                    sqlx::query(
                        r#"
                        UPDATE accounts AS a
                        SET balance = v.balance,
                            version = a.version + v.bumps
                        FROM UNNEST($1::uuid[], $2::bigint[], $3::bigint[]) AS v(id, balance, bumps)
                        WHERE a.id = v.id
                        "#,
                    )
                    .bind(&upd_ids)
                    .bind(&upd_bals)
                    .bind(&upd_bumps)
                    .execute(&mut **tx)
                    .await?;
                }

                sqlx::query(
                    r#"
                    INSERT INTO command_receipts (command_id, command_type, payload_hash, status, result)
                    SELECT id, ctype, phash, 'succeeded', res
                    FROM UNNEST($1::uuid[], $2::text[], $3::uuid[], $4::jsonb[]) AS v(id, ctype, phash, res)
                    "#,
                )
                .bind(&rcpt_cmd_ids)
                .bind(&rcpt_cmd_types)
                .bind(&rcpt_payload_hashes)
                .bind(&rcpt_results)
                .execute(&mut **tx)
                .await?;

                sqlx::query("DELETE FROM command_attempts WHERE command_id = ANY($1)")
                    .bind(&rcpt_cmd_ids)
                    .execute(&mut **tx)
                    .await?;

                return Ok(results);
            }
        }

        let mut cache = BatchReadCache {
            accounts,
            transactions,
        };

        let mut results = Vec::with_capacity(parsed_commands.len());
        for parsed in parsed_commands {
            match self.execute_command_in_tx(tx, parsed, &mut cache).await {
                Ok(execution) => results.push(Ok(execution)),
                Err(err) if err.is_permanent() => results.push(Err(err)),
                Err(err) => return Err(err),
            }
        }
        Ok(results)
    }

    async fn execute_command_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        parsed: &ParsedCommand,
        cache: &mut BatchReadCache,
    ) -> Result<CommandExecution, LedgerError> {
        let envelope = &parsed.envelope;
        let cache_checkpoint = cache.checkpoint(&envelope.command);
        let existing = sqlx::query(
            r#"
            SELECT status, payload_hash, result, error
            FROM command_receipts
            WHERE command_id = $1
            FOR UPDATE
            "#,
        )
        .bind(envelope.command_id)
        .fetch_optional(&mut **tx)
        .await?;

        if let Some(row) = existing {
            let existing_hash: Uuid = row.get("payload_hash");
            if existing_hash != parsed.payload_hash {
                return Err(LedgerError::Validation(
                    "command ID is already associated with a different payload".into(),
                ));
            }
            let status: String = row.get("status");
            match status.as_str() {
                "succeeded" => {
                    let result: serde_json::Value = row.get("result");
                    let outcome: CommandOutcome = serde_json::from_value(result)?;
                    return Ok(CommandExecution {
                        outcome,
                        replayed: true,
                    });
                }
                "failed_permanent" if !parsed.replay => {
                    let error: String = row.get("error");
                    return Err(LedgerError::Validation(error));
                }
                "failed_permanent" => {
                    sqlx::query("DELETE FROM command_receipts WHERE command_id = $1")
                        .bind(envelope.command_id)
                        .execute(&mut **tx)
                        .await?;
                }
                _ => {
                    return Err(LedgerError::Transient(
                        "command receipt is still processing".into(),
                    ));
                }
            }
        }

        sqlx::query(
            r#"
            INSERT INTO command_receipts (command_id, command_type, payload_hash, status)
            VALUES ($1, $2, $3, 'processing')
            "#,
        )
        .bind(envelope.command_id)
        .bind(command_type(&envelope.command))
        .bind(parsed.payload_hash)
        .execute(&mut **tx)
        .await?;
        sqlx::query("SAVEPOINT ledger_command")
            .execute(&mut **tx)
            .await?;

        let result = match &envelope.command {
            LedgerCommand::PostTransaction(cmd) => self
                .post_transaction_tx_with_context(tx, cmd, cache)
                .await
                .map(CommandOutcome::Posted),
            _ => self.execute_command_tx(tx, &envelope.command).await,
        };
        match result {
            Ok(outcome) => {
                let replayed =
                    matches!(&outcome, CommandOutcome::Posted(posted) if posted.replayed);
                let finalized = async {
                    let result_value = serde_json::to_value(&outcome)?;
                    sqlx::query(
                        r#"
                        UPDATE command_receipts
                        SET status = 'succeeded', result = $1, error = NULL, updated_at = NOW()
                        WHERE command_id = $2
                        "#,
                    )
                    .bind(result_value)
                    .bind(envelope.command_id)
                    .execute(&mut **tx)
                    .await?;
                    sqlx::query("DELETE FROM command_attempts WHERE command_id = $1")
                        .bind(envelope.command_id)
                        .execute(&mut **tx)
                        .await?;
                    sqlx::query("RELEASE SAVEPOINT ledger_command")
                        .execute(&mut **tx)
                        .await?;
                    Ok::<(), LedgerError>(())
                }
                .await;
                match finalized {
                    Ok(()) => Ok(CommandExecution { outcome, replayed }),
                    Err(err) => {
                        cache.restore(cache_checkpoint);
                        self.handle_command_error_in_tx(tx, envelope.command_id, err)
                            .await
                    }
                }
            }
            Err(err) => {
                cache.restore(cache_checkpoint);
                self.handle_command_error_in_tx(tx, envelope.command_id, err)
                    .await
            }
        }
    }

    async fn handle_command_error_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        command_id: Uuid,
        err: LedgerError,
    ) -> Result<CommandExecution, LedgerError> {
        sqlx::query("ROLLBACK TO SAVEPOINT ledger_command")
            .execute(&mut **tx)
            .await?;
        record_provenance_review_tx(tx, &err).await?;
        if err.is_permanent() {
            sqlx::query(
                r#"
                UPDATE command_receipts
                SET status = 'failed_permanent', error = $1, updated_at = NOW()
                WHERE command_id = $2
                "#,
            )
            .bind(err.to_string())
            .bind(command_id)
            .execute(&mut **tx)
            .await?;
            sqlx::query("DELETE FROM command_attempts WHERE command_id = $1")
                .bind(command_id)
                .execute(&mut **tx)
                .await?;
            sqlx::query("RELEASE SAVEPOINT ledger_command")
                .execute(&mut **tx)
                .await?;
        }
        Err(err)
    }

    async fn execute_command_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        command: &LedgerCommand,
    ) -> Result<CommandOutcome, LedgerError> {
        match command {
            LedgerCommand::CreateAccount(cmd) => self
                .create_account_tx(tx, cmd)
                .await
                .map(CommandOutcome::Id),
            LedgerCommand::PostTransaction(cmd) => self
                .post_transaction_tx(tx, cmd)
                .await
                .map(CommandOutcome::Posted),
            LedgerCommand::PostFxTransaction(cmd) => self
                .post_fx_transaction_tx(tx, cmd)
                .await
                .map(CommandOutcome::Posted),
            LedgerCommand::SetFxRate(cmd) => {
                self.set_fx_rate_tx(tx, cmd).await.map(CommandOutcome::Id)
            }
            LedgerCommand::RevalueFxTransaction(cmd) => self
                .revalue_fx_transaction_tx(tx, cmd)
                .await
                .map(CommandOutcome::Posted),
            LedgerCommand::ReverseTransaction(cmd) => self
                .reverse_transaction_tx(tx, cmd)
                .await
                .map(CommandOutcome::Posted),
            LedgerCommand::HoldFunds(cmd) => {
                self.hold_funds_tx(tx, cmd).await.map(CommandOutcome::Id)
            }
            LedgerCommand::ReleaseHold(cmd) => self
                .release_hold_tx(tx, cmd)
                .await
                .map(|_| CommandOutcome::Unit),
            LedgerCommand::SetAccountStatus(cmd) => self
                .set_account_status_tx(tx, cmd)
                .await
                .map(|_| CommandOutcome::Unit),
        }
    }

    pub async fn create_account(&self, cmd: &CreateAccountCmd) -> Result<Uuid, LedgerError> {
        let mut tx = self.begin_write_tx().await?;
        let result = self.create_account_tx(&mut tx, cmd).await;
        self.finish_write_transaction(tx, result).await
    }

    async fn create_account_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cmd: &CreateAccountCmd,
    ) -> Result<Uuid, LedgerError> {
        cmd.validate()?;
        let currency = cmd.currency.to_ascii_uppercase();
        let id = Uuid::now_v7();

        let inserted = sqlx::query(
            r#"
            INSERT INTO accounts (id, code, currency, balance, allow_negative, version)
            VALUES ($1, $2, $3, 0, $4, 0)
            ON CONFLICT (code) DO NOTHING
            RETURNING id
            "#,
        )
        .bind(id)
        .bind(&cmd.code)
        .bind(&currency)
        .bind(cmd.allow_negative)
        .fetch_optional(&mut **tx)
        .await?;

        if let Some(row) = inserted {
            return Ok(row.get("id"));
        }

        let row = sqlx::query(
            r#"
            SELECT id, currency, allow_negative
            FROM accounts
            WHERE code = $1
            FOR UPDATE
            "#,
        )
        .bind(&cmd.code)
        .fetch_one(&mut **tx)
        .await?;
        let existing_currency: String = row.get("currency");
        let existing_allow_negative: bool = row.get("allow_negative");
        if existing_currency.trim() != currency || existing_allow_negative != cmd.allow_negative {
            return Err(LedgerError::Validation(format!(
                "account {} already exists with a different configuration",
                cmd.code
            )));
        }

        Ok(row.get("id"))
    }

    pub async fn set_fx_rate(&self, cmd: &SetFxRateCmd) -> Result<Uuid, LedgerError> {
        let mut tx = self.begin_write_tx().await?;
        let result = self.set_fx_rate_tx(&mut tx, cmd).await;
        self.finish_write_transaction(tx, result).await
    }

    async fn set_fx_rate_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cmd: &SetFxRateCmd,
    ) -> Result<Uuid, LedgerError> {
        cmd.validate()?;
        let base = cmd.base_currency.to_ascii_uppercase();
        let quote = cmd.quote_currency.to_ascii_uppercase();
        let id = Uuid::now_v7();
        let inserted = sqlx::query(
            r#"
            INSERT INTO fx_rates (id, base_currency, quote_currency, rate, source, effective_at)
            VALUES ($1, $2, $3, CAST($4 AS NUMERIC), $5, COALESCE($6, NOW()))
            ON CONFLICT (base_currency, quote_currency, effective_at)
            DO NOTHING
            RETURNING id
            "#,
        )
        .bind(id)
        .bind(&base)
        .bind(&quote)
        .bind(&cmd.rate)
        .bind(&cmd.source)
        .bind(cmd.effective_at)
        .fetch_optional(&mut **tx)
        .await?;
        if let Some(row) = inserted {
            return Ok(row.get("id"));
        }
        let row = sqlx::query(
            r#"
            SELECT id
            FROM fx_rates
            WHERE base_currency = $1
              AND quote_currency = $2
              AND effective_at = COALESCE($3, NOW())
              AND rate = CAST($4 AS NUMERIC)
              AND source = $5
            "#,
        )
        .bind(&base)
        .bind(&quote)
        .bind(cmd.effective_at)
        .bind(&cmd.rate)
        .bind(&cmd.source)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or_else(|| {
            LedgerError::Validation(
                "FX rate observation already exists with a different payload".into(),
            )
        })?;
        Ok(row.get("id"))
    }

    pub async fn hold_funds(&self, cmd: &HoldFundsCmd) -> Result<Uuid, LedgerError> {
        let mut tx = self.begin_write_tx().await?;
        let result = self.hold_funds_tx(&mut tx, cmd).await;
        self.finish_write_transaction(tx, result).await
    }

    async fn hold_funds_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cmd: &HoldFundsCmd,
    ) -> Result<Uuid, LedgerError> {
        cmd.validate()?;
        let payload_hash = idempotency_hash("hold_funds", cmd)?;
        lock_named_tx(tx, "hold", &cmd.idempotency_key).await?;

        if let Some(row) = sqlx::query(
            "SELECT id, payload_hash FROM fund_holds WHERE idempotency_key = $1",
        )
        .bind(&cmd.idempotency_key)
        .fetch_optional(&mut **tx)
        .await?
        {
            let existing_hash: Option<Uuid> = row.get("payload_hash");
            ensure_idempotency_hash(existing_hash, payload_hash, &cmd.idempotency_key)?;
            let hold_id = row.get("id");
            return Ok(hold_id);
        }

        let row = sqlx::query(
            r#"
            SELECT id, balance, held_balance, status
            FROM accounts
            WHERE code = $1
            FOR UPDATE
            "#,
        )
        .bind(&cmd.account_code)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or_else(|| LedgerError::AccountNotFound(cmd.account_code.clone()))?;

        let account_id: Uuid = row.get("id");
        let balance: i64 = row.get("balance");
        let held_balance: i64 = row.get("held_balance");
        let status: String = row.get("status");
        if status == "closed" {
            return Err(LedgerError::AccountClosed(cmd.account_code.clone()));
        }
        if status != "active" {
            return Err(LedgerError::AccountFrozen(cmd.account_code.clone()));
        }

        let available = balance
            .checked_sub(held_balance)
            .ok_or(LedgerError::Overflow)?;
        if cmd.amount > available {
            return Err(LedgerError::InsufficientFunds {
                account_code: cmd.account_code.clone(),
                balance: available,
                delta: -cmd.amount,
            });
        }
        let new_held = held_balance
            .checked_add(cmd.amount)
            .ok_or(LedgerError::Overflow)?;
        let hold_id = Uuid::now_v7();
        sqlx::query(
            r#"
            INSERT INTO fund_holds (id, account_id, idempotency_key, amount, payload_hash)
            VALUES ($1, $2, $3, $4, $5)
            "#,
        )
        .bind(hold_id)
        .bind(account_id)
        .bind(&cmd.idempotency_key)
        .bind(cmd.amount)
        .bind(payload_hash)
        .execute(&mut **tx)
        .await?;
        sqlx::query("UPDATE accounts SET held_balance = $1, version = version + 1 WHERE id = $2")
            .bind(new_held)
            .bind(account_id)
            .execute(&mut **tx)
            .await?;
        Ok(hold_id)
    }

    pub async fn release_hold(&self, cmd: &ReleaseHoldCmd) -> Result<(), LedgerError> {
        let mut tx = self.begin_write_tx().await?;
        let result = self.release_hold_tx(&mut tx, cmd).await;
        self.finish_write_transaction(tx, result).await
    }

    async fn release_hold_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cmd: &ReleaseHoldCmd,
    ) -> Result<(), LedgerError> {
        cmd.validate()?;
        let row = sqlx::query(
            "SELECT account_id, amount, status FROM fund_holds WHERE id = $1 FOR UPDATE",
        )
        .bind(cmd.hold_id)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or_else(|| LedgerError::Validation("hold not found".into()))?;

        let account_id: Uuid = row.get("account_id");
        let amount: i64 = row.get("amount");
        let hold_status: String = row.get("status");
        if hold_status == "released" {
            return Ok(());
        }

        let account = sqlx::query("SELECT held_balance FROM accounts WHERE id = $1 FOR UPDATE")
            .bind(account_id)
            .fetch_optional(&mut **tx)
            .await?
            .ok_or_else(|| LedgerError::AccountNotFound(account_id.to_string()))?;
        let held_balance: i64 = account.get("held_balance");
        let new_held = held_balance
            .checked_sub(amount)
            .ok_or(LedgerError::Overflow)?;
        if new_held < 0 {
            return Err(LedgerError::Validation(
                "hold amount exceeds held balance".into(),
            ));
        }

        sqlx::query("UPDATE fund_holds SET status = 'released', released_at = NOW() WHERE id = $1")
            .bind(cmd.hold_id)
            .execute(&mut **tx)
            .await?;
        sqlx::query("UPDATE accounts SET held_balance = $1, version = version + 1 WHERE id = $2")
            .bind(new_held)
            .bind(account_id)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    pub async fn set_account_status(&self, cmd: &SetAccountStatusCmd) -> Result<(), LedgerError> {
        let mut tx = self.begin_write_tx().await?;
        let result = self.set_account_status_tx(&mut tx, cmd).await;
        self.finish_write_transaction(tx, result).await
    }

    async fn set_account_status_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cmd: &SetAccountStatusCmd,
    ) -> Result<(), LedgerError> {
        cmd.validate()?;
        let row = sqlx::query(
            "SELECT balance, held_balance, status FROM accounts WHERE code = $1 FOR UPDATE",
        )
        .bind(&cmd.account_code)
        .fetch_optional(&mut **tx)
        .await?
        .ok_or_else(|| LedgerError::AccountNotFound(cmd.account_code.clone()))?;

        let balance: i64 = row.get("balance");
        let held_balance: i64 = row.get("held_balance");
        let current: String = row.get("status");
        if current == cmd.status {
            return Ok(());
        }
        if current == "closed" {
            return Err(LedgerError::AccountClosed(cmd.account_code.clone()));
        }
        let valid_transition = matches!(
            (current.as_str(), cmd.status.as_str()),
            ("active", "frozen")
                | ("frozen", "active")
                | ("active", "closed")
                | ("frozen", "closed")
        );
        if !valid_transition {
            return Err(LedgerError::Validation(format!(
                "invalid account status transition from {current} to {}",
                cmd.status
            )));
        }
        if cmd.status == "closed" && (balance != 0 || held_balance != 0) {
            return Err(LedgerError::Validation(
                "account must have zero balance and no holds before closing".into(),
            ));
        }

        sqlx::query("UPDATE accounts SET status = $1, version = version + 1 WHERE code = $2")
            .bind(&cmd.status)
            .bind(&cmd.account_code)
            .execute(&mut **tx)
            .await?;
        Ok(())
    }

    /// Executes a double-entry transaction atomically.
    /// Even though the single-writer engine serializes commands, we still lock
    /// accounts in deterministic sorted order (`BTreeMap`) so any future
    /// horizontal sharding or direct DB tooling stays deadlock-free.
    pub async fn post_transaction(
        &self,
        cmd: &PostTransactionCmd,
    ) -> Result<PostedTransaction, LedgerError> {
        let mut tx = self.begin_write_tx().await?;
        let result = self.post_transaction_tx(&mut tx, cmd).await;
        self.finish_write_transaction(tx, result).await
    }

    async fn post_transaction_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cmd: &PostTransactionCmd,
    ) -> Result<PostedTransaction, LedgerError> {
        self.post_transaction_tx_inner(tx, cmd, None).await
    }

    async fn post_transaction_tx_with_context(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cmd: &PostTransactionCmd,
        cache: &mut BatchReadCache,
    ) -> Result<PostedTransaction, LedgerError> {
        self.post_transaction_tx_inner(tx, cmd, Some(cache)).await
    }

    async fn post_transaction_tx_inner(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cmd: &PostTransactionCmd,
        mut cache: Option<&mut BatchReadCache>,
    ) -> Result<PostedTransaction, LedgerError> {
        cmd.validate()?;
        let currency = cmd.currency.to_ascii_uppercase();
        let payload_hash = idempotency_hash("post_transaction", cmd)?;
        if cache.is_none() {
            lock_named_tx(tx, "transaction", &cmd.idempotency_key).await?;
        }

        // 1. Idempotency check: if we already processed this key, return the existing tx.
        let existing = if let Some(cache) = cache.as_deref_mut() {
            cache.transactions.get(&cmd.idempotency_key).copied()
        } else {
            let row = sqlx::query(
                "SELECT id, payload_hash FROM transactions WHERE idempotency_key = $1",
            )
            .bind(&cmd.idempotency_key)
            .fetch_optional(&mut **tx)
            .await?;
            row.map(|row| {
                let id: Uuid = row.get("id");
                let payload_hash: Option<Uuid> = row.get("payload_hash");
                (id, payload_hash)
            })
        };
        if let Some((existing_id, existing_hash)) = existing {
            ensure_idempotency_hash(existing_hash, payload_hash, &cmd.idempotency_key)?;
            return Ok(PostedTransaction {
                transaction_id: existing_id,
                idempotency_key: cmd.idempotency_key.clone(),
                entry_count: cmd.entries.len(),
                replayed: true,
            });
        }

        // 2. Aggregate net delta per account in sorted order to avoid deadlocks.
        let mut net_deltas: BTreeMap<&str, i64> = BTreeMap::new();
        for entry in &cmd.entries {
            let acc = net_deltas.entry(entry.account_code.as_str()).or_insert(0);
            *acc = acc.checked_add(entry.amount).ok_or(LedgerError::Overflow)?;
        }

        let mut account_states: BTreeMap<String, AccountState> = BTreeMap::new();
        if let Some(cache) = cache.as_deref_mut() {
            for code in net_deltas.keys() {
                let state = cache
                    .accounts
                    .get(*code)
                    .cloned()
                    .ok_or_else(|| LedgerError::AccountNotFound((*code).to_string()))?;
                if state.currency != currency {
                    return Err(LedgerError::CurrencyMismatch {
                        account_code: (*code).to_string(),
                        expected: currency.clone(),
                        actual: state.currency.clone(),
                    });
                }
                account_states.insert((*code).to_string(), state);
            }
        } else {
            let codes: Vec<String> = net_deltas.keys().map(|code| code.to_string()).collect();
            let rows = sqlx::query(
                r#"
                SELECT id, code, currency, balance, allow_negative, held_balance, status
                FROM accounts
                WHERE code = ANY($1)
                ORDER BY code
                FOR UPDATE
                "#,
            )
            .bind(&codes)
            .fetch_all(&mut **tx)
            .await?;
            let mut states: HashMap<String, AccountState> = HashMap::with_capacity(rows.len());
            for row in rows {
                let code: String = row.get("code");
                let acct_currency: String = row.get("currency");
                states.insert(
                    code,
                    AccountState {
                        id: row.get("id"),
                        currency: acct_currency.trim().to_string(),
                        balance: row.get("balance"),
                        allow_negative: row.get("allow_negative"),
                        held_balance: row.get("held_balance"),
                        status: row.get("status"),
                        dirty_bumps: 0,
                    },
                );
            }
            for code in net_deltas.keys() {
                let state = states
                    .remove(*code)
                    .ok_or_else(|| LedgerError::AccountNotFound((*code).to_string()))?;
                if state.currency != currency {
                    return Err(LedgerError::CurrencyMismatch {
                        account_code: (*code).to_string(),
                        expected: currency.clone(),
                        actual: state.currency.clone(),
                    });
                }
                account_states.insert((*code).to_string(), state);
            }
        }

        for entry in &cmd.entries {
            let state = account_states
                .get(&entry.account_code)
                .ok_or_else(|| LedgerError::AccountNotFound(entry.account_code.clone()))?;
            state.validate_entry_status(&entry.account_code, entry.amount)?;
        }
        for (code, delta) in &net_deltas {
            let state = account_states
                .get(*code)
                .ok_or_else(|| LedgerError::AccountNotFound((*code).to_string()))?;
            state.validate_final_balance(code, state.balance, *delta)?;
        }

        // 3. Insert immutable transaction header.
        let tx_id = Uuid::now_v7();
        sqlx::query(
            r#"
            INSERT INTO transactions (id, idempotency_key, description, metadata, payload_hash)
            VALUES ($1, $2, $3, $4, $5)
            "#,
        )
        .bind(tx_id)
        .bind(&cmd.idempotency_key)
        .bind(&cmd.description)
        .bind(&cmd.metadata)
        .bind(payload_hash)
        .execute(&mut **tx)
        .await?;

        // 4. Insert immutable entry legs and track running balance_after.
        let mut snapshot_balances: BTreeMap<String, i64> = account_states
            .iter()
            .map(|(code, state)| (code.clone(), state.balance))
            .collect();
        let mut entry_tx_ids = Vec::with_capacity(cmd.entries.len());
        let mut entry_account_ids = Vec::with_capacity(cmd.entries.len());
        let mut entry_amounts = Vec::with_capacity(cmd.entries.len());
        let mut entry_balances_after = Vec::with_capacity(cmd.entries.len());
        for entry in &cmd.entries {
            let state = account_states
                .get(&entry.account_code)
                .ok_or_else(|| LedgerError::AccountNotFound(entry.account_code.clone()))?;
            let running = snapshot_balances
                .get_mut(&entry.account_code)
                .ok_or_else(|| LedgerError::AccountNotFound(entry.account_code.clone()))?;
            *running = running
                .checked_add(entry.amount)
                .ok_or(LedgerError::Overflow)?;
            entry_tx_ids.push(tx_id);
            entry_account_ids.push(state.id);
            entry_amounts.push(entry.amount);
            entry_balances_after.push(*running);
        }
        let entry_currencies = vec![currency.clone(); cmd.entries.len()];
        sqlx::query(
            r#"
            INSERT INTO entries (transaction_id, account_id, currency, amount, balance_after)
            SELECT * FROM UNNEST($1::uuid[], $2::uuid[], $3::text[], $4::bigint[], $5::bigint[])
            "#,
        )
        .bind(&entry_tx_ids)
        .bind(&entry_account_ids)
        .bind(&entry_currencies)
        .bind(&entry_amounts)
        .bind(&entry_balances_after)
        .execute(&mut **tx)
        .await?;

        // 5. Persist final account balances and bump optimistic version.
        let mut upd_ids = Vec::with_capacity(account_states.len());
        let mut upd_balances = Vec::with_capacity(account_states.len());
        for (code, state) in &account_states {
            let final_balance = snapshot_balances
                .get(code)
                .copied()
                .ok_or_else(|| LedgerError::AccountNotFound(code.clone()))?;
            upd_ids.push(state.id);
            upd_balances.push(final_balance);
        }
        if !upd_ids.is_empty() {
            sqlx::query(
                r#"
                UPDATE accounts AS a
                SET balance = v.balance, version = a.version + 1
                FROM UNNEST($1::uuid[], $2::bigint[]) AS v(id, balance)
                WHERE a.id = v.id
                "#,
            )
            .bind(&upd_ids)
            .bind(&upd_balances)
            .execute(&mut **tx)
            .await?;
        }

        if let Some(cache) = cache {
            for (code, state) in &account_states {
                let final_balance = snapshot_balances
                    .get(code)
                    .copied()
                    .ok_or_else(|| LedgerError::AccountNotFound(code.clone()))?;
                let mut updated = state.clone();
                updated.balance = final_balance;
                updated.dirty_bumps = updated
                    .dirty_bumps
                    .checked_add(1)
                    .ok_or(LedgerError::Overflow)?;
                cache.accounts.insert(code.clone(), updated);
            }
            cache
                .transactions
                .insert(cmd.idempotency_key.clone(), (tx_id, Some(payload_hash)));
        }

        Ok(PostedTransaction {
            transaction_id: tx_id,
            idempotency_key: cmd.idempotency_key.clone(),
            entry_count: cmd.entries.len(),
            replayed: false,
        })
    }

    /// Executes a cross-currency (FX) transaction atomically using per-currency
    /// FX clearing accounts (`{clearing_prefix}:{CURRENCY}`), ensuring every
    /// currency balances to zero independently.
    pub async fn post_fx_transaction(
        &self,
        cmd: &PostFxTransactionCmd,
    ) -> Result<PostedTransaction, LedgerError> {
        let mut tx = self.begin_write_tx().await?;
        let result = self.post_fx_transaction_tx(&mut tx, cmd).await;
        self.finish_write_transaction(tx, result).await
    }

    async fn post_fx_transaction_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cmd: &PostFxTransactionCmd,
    ) -> Result<PostedTransaction, LedgerError> {
        let fx_entries = cmd.expand_to_entries()?;
        let from_currency = cmd.from_currency.to_ascii_uppercase();
        let to_currency = cmd.to_currency.to_ascii_uppercase();
        let from_clearing_code = format!("{}:{}", cmd.clearing_prefix, from_currency);
        let to_clearing_code = format!("{}:{}", cmd.clearing_prefix, to_currency);
        let payload_hash = idempotency_hash("post_fx_transaction", cmd)?;
        lock_named_tx(tx, "transaction", &cmd.idempotency_key).await?;

        // 1. Idempotency check.
        if let Some(row) = sqlx::query(
            "SELECT id, payload_hash FROM transactions WHERE idempotency_key = $1",
        )
        .bind(&cmd.idempotency_key)
        .fetch_optional(&mut **tx)
        .await?
        {
            let existing_hash: Option<Uuid> = row.get("payload_hash");
            ensure_idempotency_hash(existing_hash, payload_hash, &cmd.idempotency_key)?;
            let existing_id: Uuid = row.get("id");
            return Ok(PostedTransaction {
                transaction_id: existing_id,
                idempotency_key: cmd.idempotency_key.clone(),
                entry_count: fx_entries.len(),
                replayed: true,
            });
        }

        // 2. Auto-provision clearing accounts (allow_negative = true) if missing.
        for entry in &fx_entries {
            if entry.is_clearing {
                sqlx::query(
                    r#"
                    INSERT INTO accounts (id, code, currency, balance, allow_negative, version)
                    VALUES ($1, $2, $3, 0, TRUE, 0)
                    ON CONFLICT (code) DO NOTHING
                    "#,
                )
                .bind(Uuid::now_v7())
                .bind(&entry.account_code)
                .bind(&entry.currency)
                .execute(&mut **tx)
                .await?;
            }
        }

        // 3. Aggregate net delta per account in deterministic sorted order.
        let mut net_deltas: BTreeMap<&str, (&str, i64)> = BTreeMap::new();
        for entry in &fx_entries {
            let slot = net_deltas
                .entry(entry.account_code.as_str())
                .or_insert((entry.currency.as_str(), 0));
            slot.1 = slot
                .1
                .checked_add(entry.amount)
                .ok_or(LedgerError::Overflow)?;
        }

        let mut account_states: BTreeMap<String, AccountState> = BTreeMap::new();
        for (code, (expected_currency, delta)) in &net_deltas {
            let row = sqlx::query(
                r#"
                SELECT id, currency, balance, allow_negative, held_balance, status
                FROM accounts
                WHERE code = $1
                FOR UPDATE
                "#,
            )
            .bind(*code)
            .fetch_optional(&mut **tx)
            .await?
            .ok_or_else(|| LedgerError::AccountNotFound((*code).to_string()))?;

            let id: Uuid = row.get("id");
            let acct_currency: String = row.get("currency");
            let balance: i64 = row.get("balance");
            let allow_negative: bool = row.get("allow_negative");
            let held_balance: i64 = row.get("held_balance");
            let status: String = row.get("status");

            if acct_currency.trim() != *expected_currency {
                return Err(LedgerError::CurrencyMismatch {
                    account_code: (*code).to_string(),
                    expected: (*expected_currency).to_string(),
                    actual: acct_currency.trim().to_string(),
                });
            }

            let state = AccountState {
                id,
                currency: acct_currency.trim().to_string(),
                balance,
                allow_negative,
                held_balance,
                status,
                dirty_bumps: 0,
            };
            state.next_balance(code, balance, *delta)?;
            account_states.insert((*code).to_string(), state);
        }

        // 4. Insert immutable transaction header with FX rate audit metadata.
        let mut metadata = if cmd.metadata.is_object() {
            cmd.metadata.clone()
        } else {
            serde_json::json!({})
        };
        if let Some(obj) = metadata.as_object_mut() {
            obj.insert(
                "fx".to_string(),
                serde_json::json!({
                    "provenance": FX_PROVENANCE,
                    "from_currency": from_currency,
                    "to_currency": to_currency,
                    "from_amount": cmd.from_amount,
                    "to_amount": cmd.to_amount,
                    "exchange_rate": cmd.exchange_rate,
                    "fee_amount": cmd.fee_amount,
                    "from_account_code": cmd.from_account_code,
                    "to_account_code": cmd.to_account_code,
                    "from_clearing_code": from_clearing_code,
                    "to_clearing_code": to_clearing_code,
                    "fee_account_code": cmd.fee_account_code,
                    "clearing_prefix": cmd.clearing_prefix,
                }),
            );
        }

        let tx_id = Uuid::now_v7();
        let has_fx_provenance_column: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = 'transactions'::regclass AND attname = 'fx_provenance_verified' AND NOT attisdropped)",
        )
        .fetch_one(&mut **tx)
        .await?;
        if has_fx_provenance_column {
            sqlx::query(
                r#"
                INSERT INTO transactions (id, idempotency_key, description, metadata, payload_hash, fx_provenance_verified)
                VALUES ($1, $2, $3, $4, $5, TRUE)
                "#,
            )
            .bind(tx_id)
            .bind(&cmd.idempotency_key)
            .bind(&cmd.description)
            .bind(&metadata)
            .bind(payload_hash)
            .execute(&mut **tx)
            .await?;
        } else {
            sqlx::query(
                r#"
                INSERT INTO transactions (id, idempotency_key, description, metadata, payload_hash)
                VALUES ($1, $2, $3, $4, $5)
                "#,
            )
            .bind(tx_id)
            .bind(&cmd.idempotency_key)
            .bind(&cmd.description)
            .bind(&metadata)
            .bind(payload_hash)
            .execute(&mut **tx)
            .await?;
        }

        // 5. Insert immutable multi-currency entry legs.
        for entry in &fx_entries {
            let state = account_states
                .get_mut(&entry.account_code)
                .ok_or_else(|| LedgerError::AccountNotFound(entry.account_code.clone()))?;
            let next_balance =
                state.next_balance(&entry.account_code, state.balance, entry.amount)?;
            state.balance = next_balance;

            sqlx::query(
                r#"
                INSERT INTO entries (transaction_id, account_id, currency, amount, balance_after)
                VALUES ($1, $2, $3, $4, $5)
                "#,
            )
            .bind(tx_id)
            .bind(state.id)
            .bind(&entry.currency)
            .bind(entry.amount)
            .bind(next_balance)
            .execute(&mut **tx)
            .await?;
        }

        // 6. Persist final account balances and bump optimistic version.
        for state in account_states.values() {
            sqlx::query(
                r#"
                UPDATE accounts
                SET balance = $1, version = version + 1
                WHERE id = $2
                "#,
            )
            .bind(state.balance)
            .bind(state.id)
            .execute(&mut **tx)
            .await?;
        }

        Ok(PostedTransaction {
            transaction_id: tx_id,
            idempotency_key: cmd.idempotency_key.clone(),
            entry_count: fx_entries.len(),
            replayed: false,
        })
    }

    pub async fn revalue_fx_transaction(
        &self,
        cmd: &RevalueFxTransactionCmd,
    ) -> Result<PostedTransaction, LedgerError> {
        let mut tx = self.begin_write_tx().await?;
        let result = self.revalue_fx_transaction_tx(&mut tx, cmd).await;
        let result = self.finish_write_transaction(tx, result).await;
        if let Err(error) = &result {
            self.record_provenance_review(error).await?;
        }
        result
    }

    async fn revalue_fx_transaction_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cmd: &RevalueFxTransactionCmd,
    ) -> Result<PostedTransaction, LedgerError> {
        cmd.validate()?;

        let command_hash = idempotency_hash("revalue_fx_transaction", cmd)?;
        lock_named_tx(tx, "transaction", &cmd.idempotency_key).await?;
        let existing = sqlx::query(
            "SELECT id, metadata FROM transactions WHERE idempotency_key = $1",
        )
        .bind(&cmd.idempotency_key)
        .fetch_optional(&mut **tx)
        .await?;
        let mut legacy_replay = false;
        if let Some(row) = existing {
            let existing_id: Uuid = row.get("id");
            let existing_metadata: serde_json::Value = row.get("metadata");
            match existing_metadata
                .pointer("/revaluation/command_hash")
                .and_then(|v| v.as_str())
            {
                Some(recorded) if recorded == command_hash.to_string() => {
                    let entry_count: i64 = sqlx::query_scalar(
                        "SELECT COUNT(*) FROM entries WHERE transaction_id = $1",
                    )
                    .bind(existing_id)
                    .fetch_one(&mut **tx)
                    .await?;
                    return Ok(PostedTransaction {
                        transaction_id: existing_id,
                        idempotency_key: cmd.idempotency_key.clone(),
                        entry_count: entry_count.max(0) as usize,
                        replayed: true,
                    });
                }
                Some(_) => {
                    return Err(LedgerError::Validation(format!(
                        "idempotency key {} is already associated with a different payload",
                        cmd.idempotency_key
                    )));
                }
                None => legacy_replay = true,
            }
        }

        let row = sqlx::query("SELECT metadata FROM transactions WHERE id = $1 FOR UPDATE")
            .bind(cmd.transaction_id)
            .fetch_optional(&mut **tx)
            .await?
            .ok_or_else(|| LedgerError::Validation("transaction not found".into()))?;
        let metadata: serde_json::Value = row.get("metadata");
        let fx = metadata.get("fx").ok_or_else(|| {
            LedgerError::Validation("transaction is not an FX transaction".into())
        })?;
        require_fx_provenance_tx(tx, cmd.transaction_id).await?;

        let from_amount = fx
            .get("from_amount")
            .and_then(|v| v.as_i64())
            .ok_or_else(|| LedgerError::Validation("FX metadata is missing from_amount".into()))?;
        let to_amount = fx
            .get("to_amount")
            .and_then(|v| v.as_i64())
            .ok_or_else(|| LedgerError::Validation("FX metadata is missing to_amount".into()))?;
        let original_rate = fx
            .get("exchange_rate")
            .and_then(|v| v.as_str())
            .ok_or_else(|| LedgerError::Validation("FX metadata is missing exchange_rate".into()))?
            .to_string();
        let old_rate = if legacy_replay {
            original_rate.clone()
        } else {
            fx_valuation_basis_tx(tx, cmd.transaction_id, from_amount, &original_rate, None).await?
        };
        let to_currency = fx
            .get("to_currency")
            .and_then(|v| v.as_str())
            .ok_or_else(|| LedgerError::Validation("FX metadata is missing to_currency".into()))?
            .to_ascii_uppercase();

        let mut to_account_code = fx
            .get("to_account_code")
            .and_then(|v| v.as_str())
            .map(str::to_string);
        let mut to_clearing_code = fx
            .get("to_clearing_code")
            .and_then(|v| v.as_str())
            .map(str::to_string);

        if to_account_code.is_none() || to_clearing_code.is_none() {
            let rows = sqlx::query(
                r#"
                SELECT a.code, e.currency AS entry_currency, e.amount
                FROM entries e
                JOIN accounts a ON a.id = e.account_id
                WHERE e.transaction_id = $1
                "#,
            )
            .bind(cmd.transaction_id)
            .fetch_all(&mut **tx)
            .await?;

            for row in rows {
                let code: String = row.get("code");
                let entry_currency: String = row.get("entry_currency");
                let amount: i64 = row.get("amount");
                if entry_currency.trim().to_ascii_uppercase() != to_currency {
                    continue;
                }
                if code.starts_with("fx:clearing:") {
                    to_clearing_code = Some(code);
                } else if amount == to_amount {
                    to_account_code = Some(code);
                }
            }
        }

        let to_account_code = to_account_code.ok_or_else(|| {
            LedgerError::Validation("could not determine FX destination account".into())
        })?;
        let to_clearing_code = to_clearing_code.ok_or_else(|| {
            LedgerError::Validation("could not determine FX clearing account".into())
        })?;

        if to_account_code == cmd.pnl_account_code
            || to_clearing_code == cmd.pnl_account_code
            || to_account_code == to_clearing_code
        {
            return Err(LedgerError::Validation(
                "revaluation accounts must be distinct".into(),
            ));
        }

        let delta = fx_revaluation_delta(from_amount, &old_rate, &cmd.new_rate)?;
        let clearing_delta = delta
            .checked_mul(2)
            .ok_or(LedgerError::Overflow)?
            .checked_neg()
            .ok_or(LedgerError::Overflow)?;

        let mut correction_metadata = if cmd.metadata.is_object() {
            cmd.metadata.clone()
        } else {
            serde_json::json!({})
        };
        if let Some(obj) = correction_metadata.as_object_mut() {
            let mut revaluation = serde_json::json!({
                "original_transaction_id": cmd.transaction_id,
                "old_rate": old_rate,
                "new_rate": cmd.new_rate,
                "delta": delta,
            });
            if !legacy_replay {
                revaluation["command_hash"] =
                    serde_json::Value::String(command_hash.to_string());
            }
            obj.insert("revaluation".to_string(), revaluation);
        }

        let description = if cmd.description.is_empty() {
            format!("FX revaluation of {}", cmd.transaction_id)
        } else {
            cmd.description.clone()
        };

        let correction = PostTransactionCmd {
            idempotency_key: cmd.idempotency_key.clone(),
            currency: to_currency,
            description,
            metadata: correction_metadata,
            expires_at: None,
            entries: vec![
                EntryInput {
                    account_code: to_account_code,
                    amount: delta,
                },
                EntryInput {
                    account_code: cmd.pnl_account_code.clone(),
                    amount: delta,
                },
                EntryInput {
                    account_code: to_clearing_code,
                    amount: clearing_delta,
                },
            ],
        };

        let posted = self.post_transaction_tx(tx, &correction).await?;
        if !legacy_replay && !posted.replayed {
            sqlx::query(
                r#"
                INSERT INTO fx_revaluation_corrections (
                    correction_transaction_id,
                    original_transaction_id,
                    old_rate,
                    new_rate,
                    delta,
                    provenance_verified
                ) VALUES ($1, $2, $3, $4, $5, TRUE)
                "#,
            )
            .bind(posted.transaction_id)
            .bind(cmd.transaction_id)
            .bind(&old_rate)
            .bind(&cmd.new_rate)
            .bind(delta)
            .execute(&mut **tx)
            .await?;
        }
        Ok(posted)
    }

    pub async fn reverse_transaction(
        &self,
        cmd: &ReverseTransactionCmd,
    ) -> Result<PostedTransaction, LedgerError> {
        let mut tx = self.begin_write_tx().await?;
        let result = self.reverse_transaction_tx(&mut tx, cmd).await;
        let result = self.finish_write_transaction(tx, result).await;
        if let Err(error) = &result {
            self.record_provenance_review(error).await?;
        }
        result
    }

    async fn reverse_transaction_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cmd: &ReverseTransactionCmd,
    ) -> Result<PostedTransaction, LedgerError> {
        cmd.validate()?;
        let payload_hash = idempotency_hash("reverse_transaction", cmd)?;
        lock_named_tx(tx, "transaction", &cmd.idempotency_key).await?;
        lock_named_tx(tx, "reversal", &cmd.transaction_id.to_string()).await?;

        let rows = sqlx::query(
            r#"
            SELECT a.code, e.currency AS entry_currency, e.amount
            FROM entries e
            JOIN accounts a ON a.id = e.account_id
            WHERE e.transaction_id = $1
            ORDER BY e.id
            "#,
        )
        .bind(cmd.transaction_id)
        .fetch_all(&mut **tx)
        .await?;

        if rows.is_empty() {
            return Err(LedgerError::Validation(
                "transaction not found or has no entries".into(),
            ));
        }

        let mut reversal_entries = Vec::with_capacity(rows.len());
        for row in rows {
            let account_code: String = row.get("code");
            let currency: String = row.get("entry_currency");
            let amount: i64 = row.get("amount");
            reversal_entries.push(FxEntry {
                account_code,
                currency: currency.trim().to_ascii_uppercase(),
                amount: amount.checked_neg().ok_or(LedgerError::Overflow)?,
                is_clearing: false,
            });
        }

        if let Some(existing) = reversal_replay_tx(
            tx,
            cmd.transaction_id,
            &cmd.idempotency_key,
            payload_hash,
            reversal_entries.len(),
        )
        .await?
        {
            return Ok(existing);
        }

        if let Some(context) = fx_reversal_context_tx(tx, cmd.transaction_id).await? {
            let row = sqlx::query("SELECT metadata FROM transactions WHERE id = $1 FOR UPDATE")
                .bind(context.original_transaction_id)
                .fetch_optional(&mut **tx)
                .await?
                .ok_or_else(|| LedgerError::Validation("transaction not found".into()))?;
            if let Some(existing) = reversal_replay_tx(
                tx,
                cmd.transaction_id,
                &cmd.idempotency_key,
                payload_hash,
                reversal_entries.len(),
            )
            .await?
            {
                return Ok(existing);
            }
            let metadata: serde_json::Value = row.get("metadata");
            let fx = metadata.get("fx").ok_or_else(|| {
                LedgerError::Validation("transaction is not an FX transaction".into())
            })?;
            let from_amount = fx
                .get("from_amount")
                .and_then(|value| value.as_i64())
                .ok_or_else(|| {
                    LedgerError::Validation("FX metadata is missing from_amount".into())
                })?;
            let original_rate = fx
                .get("exchange_rate")
                .and_then(|value| value.as_str())
                .ok_or_else(|| {
                    LedgerError::Validation("FX metadata is missing exchange_rate".into())
                })?
                .to_string();
            fx_valuation_basis_tx(
                tx,
                context.original_transaction_id,
                from_amount,
                &original_rate,
                context.correction_transaction_id,
            )
            .await?;
        }

        let mut net_deltas: BTreeMap<&str, (&str, i64)> = BTreeMap::new();
        for entry in &reversal_entries {
            let slot = net_deltas
                .entry(entry.account_code.as_str())
                .or_insert((entry.currency.as_str(), 0));
            slot.1 = slot
                .1
                .checked_add(entry.amount)
                .ok_or(LedgerError::Overflow)?;
        }

        let mut account_states: BTreeMap<String, AccountState> = BTreeMap::new();
        for (code, (expected_currency, delta)) in &net_deltas {
            let row = sqlx::query(
                r#"
                SELECT id, currency, balance, allow_negative, held_balance, status
                FROM accounts
                WHERE code = $1
                FOR UPDATE
                "#,
            )
            .bind(*code)
            .fetch_optional(&mut **tx)
            .await?
            .ok_or_else(|| LedgerError::AccountNotFound((*code).to_string()))?;

            let id: Uuid = row.get("id");
            let acct_currency: String = row.get("currency");
            let balance: i64 = row.get("balance");
            let allow_negative: bool = row.get("allow_negative");
            let held_balance: i64 = row.get("held_balance");
            let status: String = row.get("status");

            if acct_currency.trim() != *expected_currency {
                return Err(LedgerError::CurrencyMismatch {
                    account_code: (*code).to_string(),
                    expected: (*expected_currency).to_string(),
                    actual: acct_currency.trim().to_string(),
                });
            }

            let state = AccountState {
                id,
                currency: acct_currency.trim().to_string(),
                balance,
                allow_negative,
                held_balance,
                status,
                dirty_bumps: 0,
            };
            state.next_balance(code, balance, *delta)?;
            account_states.insert((*code).to_string(), state);
        }

        let tx_id = Uuid::now_v7();
        let mut metadata = if cmd.metadata.is_object() {
            cmd.metadata.clone()
        } else {
            serde_json::json!({})
        };
        if let Some(obj) = metadata.as_object_mut() {
            obj.insert(
                "reversal".to_string(),
                serde_json::json!({
                    "provenance": REVERSAL_PROVENANCE,
                    "original_transaction_id": cmd.transaction_id,
                    "original_entry_count": reversal_entries.len(),
                }),
            );
        }

        let description = if cmd.description.is_empty() {
            format!("Reversal of {}", cmd.transaction_id)
        } else {
            cmd.description.clone()
        };

        sqlx::query(
            r#"
            INSERT INTO transactions (id, idempotency_key, description, metadata, payload_hash)
            VALUES ($1, $2, $3, $4, $5)
            "#,
        )
        .bind(tx_id)
        .bind(&cmd.idempotency_key)
        .bind(&description)
        .bind(&metadata)
        .bind(payload_hash)
        .execute(&mut **tx)
        .await?;

        sqlx::query(
            "INSERT INTO transaction_reversals (original_transaction_id, reversal_transaction_id, provenance_verified) VALUES ($1, $2, TRUE)",
        )
        .bind(cmd.transaction_id)
        .bind(tx_id)
        .execute(&mut **tx)
        .await?;

        for entry in &reversal_entries {
            let state = account_states
                .get_mut(&entry.account_code)
                .ok_or_else(|| LedgerError::AccountNotFound(entry.account_code.clone()))?;
            let next_balance =
                state.next_balance(&entry.account_code, state.balance, entry.amount)?;
            state.balance = next_balance;

            sqlx::query(
                r#"
                INSERT INTO entries (transaction_id, account_id, currency, amount, balance_after)
                VALUES ($1, $2, $3, $4, $5)
                "#,
            )
            .bind(tx_id)
            .bind(state.id)
            .bind(&entry.currency)
            .bind(entry.amount)
            .bind(next_balance)
            .execute(&mut **tx)
            .await?;
        }

        for state in account_states.values() {
            sqlx::query(
                r#"
                UPDATE accounts
                SET balance = $1, version = version + 1
                WHERE id = $2
                "#,
            )
            .bind(state.balance)
            .bind(state.id)
            .execute(&mut **tx)
            .await?;
        }

        Ok(PostedTransaction {
            transaction_id: tx_id,
            idempotency_key: cmd.idempotency_key.clone(),
            entry_count: reversal_entries.len(),
            replayed: false,
        })
    }

    /// Processes a batch of single-currency transactions in **one** Postgres
    /// `BEGIN`/`COMMIT` using in-memory balance coalescing (netting):
    /// 1. Bulk-check idempotency keys (`ANY($1)`).
    /// 2. Bulk-lock all distinct touched accounts (`ANY($1) ORDER BY code FOR UPDATE`).
    /// 3. Validate & net every command sequentially in memory — invalid commands
    ///    are isolated to their own slot without rolling back valid ones.
    /// 4. Flush transactions, entries, and final netted account balances in 3
    ///    bulk `UNNEST` queries.
    pub async fn post_transactions_batch(
        &self,
        cmds: &[PostTransactionCmd],
    ) -> Result<Vec<Result<PostedTransaction, LedgerError>>, LedgerError> {
        if cmds.is_empty() {
            return Ok(Vec::new());
        }
        let mut tx = self.begin_write_tx().await?;
        let result = self.post_transactions_batch_tx(&mut tx, cmds).await;
        self.finish_write_transaction(tx, result).await
    }

    async fn post_transactions_batch_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        cmds: &[PostTransactionCmd],
    ) -> Result<Vec<Result<PostedTransaction, LedgerError>>, LedgerError> {
        if cmds.is_empty() {
            return Ok(Vec::new());
        }

        let mut idem_keys: Vec<String> = Vec::with_capacity(cmds.len());
        let mut account_codes_set: HashSet<String> = HashSet::new();
        for cmd in cmds {
            idem_keys.push(cmd.idempotency_key.clone());
            for entry in &cmd.entries {
                account_codes_set.insert(entry.account_code.clone());
            }
        }
        lock_keys_tx(tx, "transaction", &idem_keys).await?;
        let account_codes: Vec<String> = account_codes_set.into_iter().collect();

        // 1. Bulk idempotency check.
        let existing_rows = sqlx::query(
            "SELECT idempotency_key, id, payload_hash FROM transactions WHERE idempotency_key = ANY($1)",
        )
        .bind(&idem_keys)
        .fetch_all(&mut **tx)
        .await?;

        let mut existing_keys: HashMap<String, (Uuid, Option<Uuid>)> =
            HashMap::with_capacity(existing_rows.len());
        for row in existing_rows {
            let key: String = row.get("idempotency_key");
            let id: Uuid = row.get("id");
            let payload_hash: Option<Uuid> = row.get("payload_hash");
            existing_keys.insert(key, (id, payload_hash));
        }

        // 2. Bulk lock all distinct accounts in sorted order.
        let acct_rows = sqlx::query(
            r#"
            SELECT id, code, currency, balance, allow_negative, held_balance, status
            FROM accounts
            WHERE code = ANY($1)
            ORDER BY code
            FOR UPDATE
            "#,
        )
        .bind(&account_codes)
        .fetch_all(&mut **tx)
        .await?;

        let mut accounts: HashMap<String, AccountState> = HashMap::with_capacity(acct_rows.len());
        for row in acct_rows {
            let code: String = row.get("code");
            let currency: String = row.get("currency");
            accounts.insert(
                code,
                AccountState {
                    id: row.get("id"),
                    currency: currency.trim().to_string(),
                    balance: row.get("balance"),
                    allow_negative: row.get("allow_negative"),
                    held_balance: row.get("held_balance"),
                    status: row.get("status"),
                    dirty_bumps: 0,
                },
            );
        }

        // 3. Validate & net sequentially in memory.
        let mut results: Vec<Result<PostedTransaction, LedgerError>> =
            Vec::with_capacity(cmds.len());

        let mut tx_ids: Vec<Uuid> = Vec::with_capacity(cmds.len());
        let mut tx_keys: Vec<String> = Vec::with_capacity(cmds.len());
        let mut tx_descs: Vec<String> = Vec::with_capacity(cmds.len());
        let mut tx_metas: Vec<serde_json::Value> = Vec::with_capacity(cmds.len());
        let mut tx_payload_hashes: Vec<Uuid> = Vec::with_capacity(cmds.len());

        let mut ent_tx_ids: Vec<Uuid> = Vec::new();
        let mut ent_acct_ids: Vec<Uuid> = Vec::new();
        let mut ent_currencies: Vec<String> = Vec::new();
        let mut ent_amounts: Vec<i64> = Vec::new();
        let mut ent_balances_after: Vec<i64> = Vec::new();

        for cmd in cmds {
            if let Err(err) = cmd.validate() {
                results.push(Err(err));
                continue;
            }
            let payload_hash = match idempotency_hash("post_transaction", cmd) {
                Ok(hash) => hash,
                Err(err) => {
                    results.push(Err(err));
                    continue;
                }
            };

            if let Some(&(existing_id, existing_hash)) = existing_keys.get(&cmd.idempotency_key) {
                if let Err(err) =
                    ensure_idempotency_hash(existing_hash, payload_hash, &cmd.idempotency_key)
                {
                    results.push(Err(err));
                    continue;
                }
                results.push(Ok(PostedTransaction {
                    transaction_id: existing_id,
                    idempotency_key: cmd.idempotency_key.clone(),
                    entry_count: cmd.entries.len(),
                    replayed: true,
                }));
                continue;
            }

            let currency = cmd.currency.to_ascii_uppercase();

            let mut net_deltas: BTreeMap<&str, i64> = BTreeMap::new();
            let mut cmd_err: Option<LedgerError> = None;

            for entry in &cmd.entries {
                let Some(state) = accounts.get(&entry.account_code) else {
                    cmd_err = Some(LedgerError::AccountNotFound(entry.account_code.clone()));
                    break;
                };
                if state.currency != currency {
                    cmd_err = Some(LedgerError::CurrencyMismatch {
                        account_code: entry.account_code.clone(),
                        expected: currency.clone(),
                        actual: state.currency.clone(),
                    });
                    break;
                }
                if let Err(err) = state.validate_entry_status(&entry.account_code, entry.amount) {
                    cmd_err = Some(err);
                    break;
                }
                let delta = net_deltas.entry(entry.account_code.as_str()).or_insert(0);
                match delta.checked_add(entry.amount) {
                    Some(next) => *delta = next,
                    None => {
                        cmd_err = Some(LedgerError::Overflow);
                        break;
                    }
                }
            }

            let mut account_updates: BTreeMap<&str, (i64, i64)> = BTreeMap::new();
            if cmd_err.is_none() {
                for (code, delta) in &net_deltas {
                    let Some(state) = accounts.get(*code) else {
                        cmd_err = Some(LedgerError::AccountNotFound((*code).to_string()));
                        break;
                    };
                    match state.validate_final_balance(code, state.balance, *delta) {
                        Ok(balance) => match state.dirty_bumps.checked_add(1) {
                            Some(bumps) => {
                                account_updates.insert(*code, (balance, bumps));
                            }
                            None => {
                                cmd_err = Some(LedgerError::Overflow);
                                break;
                            }
                        },
                        Err(err) => {
                            cmd_err = Some(err);
                            break;
                        }
                    }
                }
            }

            let mut snapshot_balances: HashMap<&str, i64> = HashMap::new();
            let mut entry_balances = Vec::with_capacity(cmd.entries.len());
            if cmd_err.is_none() {
                for entry in &cmd.entries {
                    let Some(state) = accounts.get(&entry.account_code) else {
                        cmd_err = Some(LedgerError::AccountNotFound(entry.account_code.clone()));
                        break;
                    };
                    let running = snapshot_balances
                        .get(entry.account_code.as_str())
                        .copied()
                        .unwrap_or(state.balance);
                    match running.checked_add(entry.amount) {
                        Some(next) => {
                            snapshot_balances.insert(entry.account_code.as_str(), next);
                            entry_balances.push(next);
                        }
                        None => {
                            cmd_err = Some(LedgerError::Overflow);
                            break;
                        }
                    }
                }
            }

            if let Some(err) = cmd_err {
                results.push(Err(err));
                continue;
            }

            let tx_id = Uuid::now_v7();
            existing_keys.insert(cmd.idempotency_key.clone(), (tx_id, Some(payload_hash)));

            tx_ids.push(tx_id);
            tx_keys.push(cmd.idempotency_key.clone());
            tx_descs.push(cmd.description.clone());
            tx_metas.push(cmd.metadata.clone());
            tx_payload_hashes.push(payload_hash);

            for (code, (balance, bumps)) in account_updates {
                let state = accounts
                    .get_mut(code)
                    .ok_or_else(|| LedgerError::AccountNotFound(code.to_string()))?;
                state.balance = balance;
                state.dirty_bumps = bumps;
            }

            for (entry, next_balance) in cmd.entries.iter().zip(entry_balances) {
                let state = accounts
                    .get(&entry.account_code)
                    .ok_or_else(|| LedgerError::AccountNotFound(entry.account_code.clone()))?;
                ent_tx_ids.push(tx_id);
                ent_acct_ids.push(state.id);
                ent_currencies.push(currency.clone());
                ent_amounts.push(entry.amount);
                ent_balances_after.push(next_balance);
            }

            results.push(Ok(PostedTransaction {
                transaction_id: tx_id,
                idempotency_key: cmd.idempotency_key.clone(),
                entry_count: cmd.entries.len(),
                replayed: false,
            }));
        }

        // 4. Flush in 3 bulk UNNEST queries.
        if !tx_ids.is_empty() {
            sqlx::query(
                r#"
                INSERT INTO transactions (id, idempotency_key, description, metadata, payload_hash)
                SELECT * FROM UNNEST($1::uuid[], $2::text[], $3::text[], $4::jsonb[], $5::uuid[])
                "#,
            )
            .bind(&tx_ids)
            .bind(&tx_keys)
            .bind(&tx_descs)
            .bind(&tx_metas)
            .bind(&tx_payload_hashes)
            .execute(&mut **tx)
            .await?;

            sqlx::query(
                r#"
                INSERT INTO entries (transaction_id, account_id, currency, amount, balance_after)
                SELECT * FROM UNNEST($1::uuid[], $2::uuid[], $3::text[], $4::bigint[], $5::bigint[])
                "#,
            )
            .bind(&ent_tx_ids)
            .bind(&ent_acct_ids)
            .bind(&ent_currencies)
            .bind(&ent_amounts)
            .bind(&ent_balances_after)
            .execute(&mut **tx)
            .await?;

            let mut upd_ids: Vec<Uuid> = Vec::new();
            let mut upd_bals: Vec<i64> = Vec::new();
            let mut upd_bumps: Vec<i64> = Vec::new();
            for state in accounts.values() {
                if state.dirty_bumps > 0 {
                    upd_ids.push(state.id);
                    upd_bals.push(state.balance);
                    upd_bumps.push(state.dirty_bumps);
                }
            }

            sqlx::query(
                r#"
                UPDATE accounts AS a
                SET balance = v.balance,
                    version = a.version + v.bumps
                FROM UNNEST($1::uuid[], $2::bigint[], $3::bigint[]) AS v(id, balance, bumps)
                WHERE a.id = v.id
                "#,
            )
            .bind(&upd_ids)
            .bind(&upd_bals)
            .bind(&upd_bumps)
            .execute(&mut **tx)
            .await?;
        }

        Ok(results)
    }
}
