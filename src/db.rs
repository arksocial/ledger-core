use std::collections::{BTreeMap, HashMap, HashSet};

use sqlx::{PgPool, Postgres, Row, Transaction};
use uuid::Uuid;

use crate::domain::{
    fx_revaluation_delta, CreateAccountCmd, EntryInput, FxEntry, HoldFundsCmd,
    PostFxTransactionCmd, PostTransactionCmd, PostedTransaction, ReleaseHoldCmd,
    RevalueFxTransactionCmd, ReverseTransactionCmd, SetAccountStatusCmd, SetFxRateCmd,
};
use crate::error::LedgerError;

#[derive(Clone)]
pub struct LedgerRepository {
    pool: PgPool,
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

impl AccountState {
    fn next_balance(
        &self,
        account_code: &str,
        current_balance: i64,
        delta: i64,
    ) -> Result<i64, LedgerError> {
        if self.status == "closed" {
            return Err(LedgerError::AccountClosed(account_code.to_string()));
        }
        if self.status == "frozen" && delta < 0 {
            return Err(LedgerError::AccountFrozen(account_code.to_string()));
        }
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
}

impl LedgerRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    pub async fn run_migrations(&self) -> Result<(), sqlx::migrate::MigrateError> {
        sqlx::migrate!("./migrations").run(&self.pool).await
    }

    pub async fn create_account(&self, cmd: &CreateAccountCmd) -> Result<Uuid, LedgerError> {
        cmd.validate()?;
        let currency = cmd.currency.to_ascii_uppercase();
        let id = Uuid::now_v7();

        let row = sqlx::query(
            r#"
            INSERT INTO accounts (id, code, currency, balance, allow_negative, version)
            VALUES ($1, $2, $3, 0, $4, 0)
            ON CONFLICT (code) DO UPDATE SET code = EXCLUDED.code
            RETURNING id
            "#,
        )
        .bind(id)
        .bind(&cmd.code)
        .bind(&currency)
        .bind(cmd.allow_negative)
        .fetch_one(&self.pool)
        .await?;

        Ok(row.get("id"))
    }

    pub async fn set_fx_rate(&self, cmd: &SetFxRateCmd) -> Result<Uuid, LedgerError> {
        cmd.validate()?;
        let base = cmd.base_currency.to_ascii_uppercase();
        let quote = cmd.quote_currency.to_ascii_uppercase();
        let id = Uuid::now_v7();
        let row = sqlx::query(
            r#"
            INSERT INTO fx_rates (id, base_currency, quote_currency, rate, source, effective_at)
            VALUES ($1, $2, $3, CAST($4 AS NUMERIC), $5, COALESCE($6, NOW()))
            ON CONFLICT (base_currency, quote_currency, effective_at)
            DO UPDATE SET rate = EXCLUDED.rate, source = EXCLUDED.source
            RETURNING id
            "#,
        )
        .bind(id)
        .bind(&base)
        .bind(&quote)
        .bind(&cmd.rate)
        .bind(&cmd.source)
        .bind(cmd.effective_at)
        .fetch_one(&self.pool)
        .await?;
        Ok(row.get("id"))
    }

    pub async fn hold_funds(&self, cmd: &HoldFundsCmd) -> Result<Uuid, LedgerError> {
        cmd.validate()?;
        let mut tx = self.pool.begin().await?;

        if let Some(row) = sqlx::query("SELECT id FROM fund_holds WHERE idempotency_key = $1")
            .bind(&cmd.idempotency_key)
            .fetch_optional(&mut *tx)
            .await?
        {
            let hold_id = row.get("id");
            tx.commit().await?;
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
        .fetch_optional(&mut *tx)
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
            INSERT INTO fund_holds (id, account_id, idempotency_key, amount)
            VALUES ($1, $2, $3, $4)
            "#,
        )
        .bind(hold_id)
        .bind(account_id)
        .bind(&cmd.idempotency_key)
        .bind(cmd.amount)
        .execute(&mut *tx)
        .await?;
        sqlx::query("UPDATE accounts SET held_balance = $1, version = version + 1 WHERE id = $2")
            .bind(new_held)
            .bind(account_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(hold_id)
    }

    pub async fn release_hold(&self, cmd: &ReleaseHoldCmd) -> Result<(), LedgerError> {
        cmd.validate()?;
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query(
            "SELECT account_id, amount, status FROM fund_holds WHERE id = $1 FOR UPDATE",
        )
        .bind(cmd.hold_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| LedgerError::Validation("hold not found".into()))?;

        let account_id: Uuid = row.get("account_id");
        let amount: i64 = row.get("amount");
        let hold_status: String = row.get("status");
        if hold_status == "released" {
            tx.commit().await?;
            return Ok(());
        }

        let account = sqlx::query("SELECT held_balance FROM accounts WHERE id = $1 FOR UPDATE")
            .bind(account_id)
            .fetch_optional(&mut *tx)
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
            .execute(&mut *tx)
            .await?;
        sqlx::query("UPDATE accounts SET held_balance = $1, version = version + 1 WHERE id = $2")
            .bind(new_held)
            .bind(account_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn set_account_status(&self, cmd: &SetAccountStatusCmd) -> Result<(), LedgerError> {
        cmd.validate()?;
        let mut tx = self.pool.begin().await?;
        let row = sqlx::query(
            "SELECT balance, held_balance, status FROM accounts WHERE code = $1 FOR UPDATE",
        )
        .bind(&cmd.account_code)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| LedgerError::AccountNotFound(cmd.account_code.clone()))?;

        let balance: i64 = row.get("balance");
        let held_balance: i64 = row.get("held_balance");
        let current: String = row.get("status");
        if current == cmd.status {
            tx.commit().await?;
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
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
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
        cmd.validate()?;
        let currency = cmd.currency.to_ascii_uppercase();

        let mut tx: Transaction<'_, Postgres> = self.pool.begin().await?;

        // 1. Idempotency check: if we already processed this key, return the existing tx.
        if let Some(row) = sqlx::query("SELECT id FROM transactions WHERE idempotency_key = $1")
            .bind(&cmd.idempotency_key)
            .fetch_optional(&mut *tx)
            .await?
        {
            let existing_id: Uuid = row.get("id");
            tx.commit().await?;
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
        for (code, delta) in &net_deltas {
            let row = sqlx::query(
                r#"
                SELECT id, currency, balance, allow_negative, held_balance, status
                FROM accounts
                WHERE code = $1
                FOR UPDATE
                "#,
            )
            .bind(*code)
            .fetch_optional(&mut *tx)
            .await?
            .ok_or_else(|| LedgerError::AccountNotFound((*code).to_string()))?;

            let id: Uuid = row.get("id");
            let acct_currency: String = row.get("currency");
            let balance: i64 = row.get("balance");
            let allow_negative: bool = row.get("allow_negative");
            let held_balance: i64 = row.get("held_balance");
            let status: String = row.get("status");

            if acct_currency.trim() != currency {
                return Err(LedgerError::CurrencyMismatch {
                    account_code: (*code).to_string(),
                    expected: currency.clone(),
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

        // 3. Insert immutable transaction header.
        let tx_id = Uuid::now_v7();
        sqlx::query(
            r#"
            INSERT INTO transactions (id, idempotency_key, description, metadata)
            VALUES ($1, $2, $3, $4)
            "#,
        )
        .bind(tx_id)
        .bind(&cmd.idempotency_key)
        .bind(&cmd.description)
        .bind(&cmd.metadata)
        .execute(&mut *tx)
        .await?;

        // 4. Insert immutable entry legs and track running balance_after.
        for entry in &cmd.entries {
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
            .bind(&currency)
            .bind(entry.amount)
            .bind(next_balance)
            .execute(&mut *tx)
            .await?;
        }

        // 5. Persist final account balances and bump optimistic version.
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
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;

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
        let fx_entries = cmd.expand_to_entries()?;
        let from_currency = cmd.from_currency.to_ascii_uppercase();
        let to_currency = cmd.to_currency.to_ascii_uppercase();
        let from_clearing_code = format!("{}:{}", cmd.clearing_prefix, from_currency);
        let to_clearing_code = format!("{}:{}", cmd.clearing_prefix, to_currency);

        let mut tx: Transaction<'_, Postgres> = self.pool.begin().await?;

        // 1. Idempotency check.
        if let Some(row) = sqlx::query("SELECT id FROM transactions WHERE idempotency_key = $1")
            .bind(&cmd.idempotency_key)
            .fetch_optional(&mut *tx)
            .await?
        {
            let existing_id: Uuid = row.get("id");
            tx.commit().await?;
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
                .execute(&mut *tx)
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
            .fetch_optional(&mut *tx)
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
        sqlx::query(
            r#"
            INSERT INTO transactions (id, idempotency_key, description, metadata)
            VALUES ($1, $2, $3, $4)
            "#,
        )
        .bind(tx_id)
        .bind(&cmd.idempotency_key)
        .bind(&cmd.description)
        .bind(&metadata)
        .execute(&mut *tx)
        .await?;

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
            .execute(&mut *tx)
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
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;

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
        cmd.validate()?;

        let row = sqlx::query("SELECT metadata FROM transactions WHERE id = $1")
            .bind(cmd.transaction_id)
            .fetch_optional(&self.pool)
            .await?
            .ok_or_else(|| LedgerError::Validation("transaction not found".into()))?;
        let metadata: serde_json::Value = row.get("metadata");
        let fx = metadata.get("fx").ok_or_else(|| {
            LedgerError::Validation("transaction is not an FX transaction".into())
        })?;

        let from_amount = fx
            .get("from_amount")
            .and_then(|v| v.as_i64())
            .ok_or_else(|| LedgerError::Validation("FX metadata is missing from_amount".into()))?;
        let to_amount = fx
            .get("to_amount")
            .and_then(|v| v.as_i64())
            .ok_or_else(|| LedgerError::Validation("FX metadata is missing to_amount".into()))?;
        let old_rate = fx
            .get("exchange_rate")
            .and_then(|v| v.as_str())
            .ok_or_else(|| LedgerError::Validation("FX metadata is missing exchange_rate".into()))?
            .to_string();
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
            .fetch_all(&self.pool)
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
            obj.insert(
                "revaluation".to_string(),
                serde_json::json!({
                    "original_transaction_id": cmd.transaction_id,
                    "old_rate": old_rate,
                    "new_rate": cmd.new_rate,
                    "delta": delta,
                }),
            );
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

        self.post_transaction(&correction).await
    }

    pub async fn reverse_transaction(
        &self,
        cmd: &ReverseTransactionCmd,
    ) -> Result<PostedTransaction, LedgerError> {
        cmd.validate()?;

        let mut tx: Transaction<'_, Postgres> = self.pool.begin().await?;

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
        .fetch_all(&mut *tx)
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

        if let Some(row) = sqlx::query(
            "SELECT reversal_transaction_id FROM transaction_reversals WHERE original_transaction_id = $1",
        )
        .bind(cmd.transaction_id)
        .fetch_optional(&mut *tx)
        .await?
        {
            let existing_id: Uuid = row.get("reversal_transaction_id");
            tx.commit().await?;
            return Ok(PostedTransaction {
                transaction_id: existing_id,
                idempotency_key: cmd.idempotency_key.clone(),
                entry_count: reversal_entries.len(),
                replayed: true,
            });
        }

        if let Some(row) = sqlx::query("SELECT id FROM transactions WHERE idempotency_key = $1")
            .bind(&cmd.idempotency_key)
            .fetch_optional(&mut *tx)
            .await?
        {
            let existing_id: Uuid = row.get("id");
            tx.commit().await?;
            return Ok(PostedTransaction {
                transaction_id: existing_id,
                idempotency_key: cmd.idempotency_key.clone(),
                entry_count: reversal_entries.len(),
                replayed: true,
            });
        }

        let mut net_deltas: BTreeMap<&str, (&str, i64)> = BTreeMap::new();
        for entry in &reversal_entries {
            let slot = net_deltas
                .entry(entry.account_code.as_str())
                .or_insert((entry.currency.as_str(), 0));
            slot.1 = slot.1.checked_add(entry.amount).ok_or(LedgerError::Overflow)?;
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
            .fetch_optional(&mut *tx)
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
            INSERT INTO transactions (id, idempotency_key, description, metadata)
            VALUES ($1, $2, $3, $4)
            "#,
        )
        .bind(tx_id)
        .bind(&cmd.idempotency_key)
        .bind(&description)
        .bind(&metadata)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "INSERT INTO transaction_reversals (original_transaction_id, reversal_transaction_id) VALUES ($1, $2)",
        )
        .bind(cmd.transaction_id)
        .bind(tx_id)
        .execute(&mut *tx)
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
            .execute(&mut *tx)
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
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;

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

        let mut idem_keys: Vec<String> = Vec::with_capacity(cmds.len());
        let mut account_codes_set: HashSet<String> = HashSet::new();
        for cmd in cmds {
            idem_keys.push(cmd.idempotency_key.clone());
            for entry in &cmd.entries {
                account_codes_set.insert(entry.account_code.clone());
            }
        }
        let account_codes: Vec<String> = account_codes_set.into_iter().collect();

        let mut tx: Transaction<'_, Postgres> = self.pool.begin().await?;

        // 1. Bulk idempotency check.
        let existing_rows = sqlx::query(
            "SELECT idempotency_key, id FROM transactions WHERE idempotency_key = ANY($1)",
        )
        .bind(&idem_keys)
        .fetch_all(&mut *tx)
        .await?;

        let mut existing_keys: HashMap<String, Uuid> = HashMap::with_capacity(existing_rows.len());
        for row in existing_rows {
            let key: String = row.get("idempotency_key");
            let id: Uuid = row.get("id");
            existing_keys.insert(key, id);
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
        .fetch_all(&mut *tx)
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

            if let Some(&existing_id) = existing_keys.get(&cmd.idempotency_key) {
                results.push(Ok(PostedTransaction {
                    transaction_id: existing_id,
                    idempotency_key: cmd.idempotency_key.clone(),
                    entry_count: cmd.entries.len(),
                    replayed: true,
                }));
                continue;
            }

            let currency = cmd.currency.to_ascii_uppercase();

            // Dry-run this command against current in-memory balances so a failure
            // never partially mutates any account state.
            let mut running_balances: HashMap<&str, i64> = HashMap::new();
            let mut entry_balances = Vec::with_capacity(cmd.entries.len());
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
                let running = running_balances
                    .get(entry.account_code.as_str())
                    .copied()
                    .unwrap_or(state.balance);
                let next = match state.next_balance(&entry.account_code, running, entry.amount) {
                    Ok(next) => next,
                    Err(err) => {
                        cmd_err = Some(err);
                        break;
                    }
                };
                running_balances.insert(entry.account_code.as_str(), next);
                entry_balances.push(next);
            }

            if let Some(err) = cmd_err {
                results.push(Err(err));
                continue;
            }

            // Apply command to in-memory running balances and append to bulk buffers.
            let tx_id = Uuid::now_v7();
            existing_keys.insert(cmd.idempotency_key.clone(), tx_id);

            tx_ids.push(tx_id);
            tx_keys.push(cmd.idempotency_key.clone());
            tx_descs.push(cmd.description.clone());
            tx_metas.push(cmd.metadata.clone());

            for (entry, next_balance) in cmd.entries.iter().zip(entry_balances) {
                let state = accounts
                    .get_mut(&entry.account_code)
                    .ok_or_else(|| {
                        LedgerError::AccountNotFound(entry.account_code.clone())
                    })?;
                state.balance = next_balance;
                state.dirty_bumps = state
                    .dirty_bumps
                    .checked_add(1)
                    .ok_or(LedgerError::Overflow)?;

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
                INSERT INTO transactions (id, idempotency_key, description, metadata)
                SELECT * FROM UNNEST($1::uuid[], $2::text[], $3::text[], $4::jsonb[])
                "#,
            )
            .bind(&tx_ids)
            .bind(&tx_keys)
            .bind(&tx_descs)
            .bind(&tx_metas)
            .execute(&mut *tx)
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
            .execute(&mut *tx)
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
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(results)
    }
}
