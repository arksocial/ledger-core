use serde::Serialize;
use sqlx::{PgPool, Row};
use uuid::Uuid;

#[derive(Debug, Serialize)]
pub struct TrialBalanceReport {
    pub currency: String,
    pub accounts: Vec<TrialBalanceAccount>,
    pub totals: TrialBalanceTotals,
    pub reconciled: bool,
}

#[derive(Debug, Serialize)]
pub struct TrialBalanceAccount {
    pub account_id: Uuid,
    pub account_code: String,
    pub status: String,
    pub ledger_balance: i64,
    pub entry_balance: i64,
    pub held_balance: i64,
    pub available_balance: i64,
    pub debits: i64,
    pub credits: i64,
    pub entry_count: i64,
    pub reconciled: bool,
}

#[derive(Debug, Serialize)]
pub struct TrialBalanceTotals {
    pub debits: i64,
    pub credits: i64,
    pub net: i64,
    pub entry_count: i64,
    pub currency_mismatches: i64,
    pub hold_mismatches: i64,
    pub balanced: bool,
}

pub fn normalize_currency(value: &str) -> Option<String> {
    let currency = value.trim().to_ascii_uppercase();
    if currency.len() == 3 && currency.chars().all(|c| c.is_ascii_alphabetic()) {
        Some(currency)
    } else {
        None
    }
}

pub async fn trial_balance(pool: &PgPool, currency: &str) -> anyhow::Result<TrialBalanceReport> {
    let currency = normalize_currency(currency)
        .ok_or_else(|| anyhow::anyhow!("currency must be a 3-letter ISO code"))?;
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await?;
    sqlx::query("SET LOCAL statement_timeout = '5000'")
        .execute(&mut *tx)
        .await?;

    let account_rows = sqlx::query(
        r#"
        SELECT
            a.id,
            a.code,
            a.status,
            a.balance,
            a.held_balance,
            COALESCE(SUM(e.amount), 0)::bigint AS entry_balance,
            COALESCE(SUM(CASE WHEN e.amount < 0 THEN -e.amount ELSE 0 END), 0)::bigint AS debits,
            COALESCE(SUM(CASE WHEN e.amount > 0 THEN e.amount ELSE 0 END), 0)::bigint AS credits,
            COUNT(e.id) AS entry_count
        FROM accounts a
        LEFT JOIN entries e ON e.account_id = a.id AND e.currency = $1
        WHERE a.currency::text = $1
        GROUP BY a.id, a.code, a.status, a.balance, a.held_balance
        ORDER BY a.code
        "#,
    )
    .bind(&currency)
    .fetch_all(&mut *tx)
    .await?;

    let total_row = sqlx::query(
        r#"
        SELECT
            COALESCE(SUM(CASE WHEN amount < 0 THEN -amount ELSE 0 END), 0)::bigint AS debits,
            COALESCE(SUM(CASE WHEN amount > 0 THEN amount ELSE 0 END), 0)::bigint AS credits,
            COALESCE(SUM(amount), 0)::bigint AS net,
            COUNT(*) AS entry_count
        FROM entries
        WHERE currency = $1
        "#,
    )
    .bind(&currency)
    .fetch_one(&mut *tx)
    .await?;

    let mismatch_row = sqlx::query(
        r#"
        SELECT COUNT(*) AS currency_mismatches
        FROM entries e
        JOIN accounts a ON a.id = e.account_id
        WHERE e.currency = $1 AND a.currency::text <> $1
        "#,
    )
    .bind(&currency)
    .fetch_one(&mut *tx)
    .await?;
    let hold_mismatch_row = sqlx::query(
        r#"
        SELECT COUNT(*) AS hold_mismatches
        FROM accounts a
        WHERE a.currency::text = $1
          AND a.held_balance <> COALESCE(
              (
                  SELECT SUM(f.amount)
                  FROM fund_holds f
                  WHERE f.account_id = a.id AND f.status = 'held'
              ),
              0
          )
        "#,
    )
    .bind(&currency)
    .fetch_one(&mut *tx)
    .await?;
    tx.commit().await?;

    let mut accounts = Vec::with_capacity(account_rows.len());
    for row in account_rows {
        let ledger_balance: i64 = row.get("balance");
        let held_balance: i64 = row.get("held_balance");
        let entry_balance: i64 = row.get("entry_balance");
        accounts.push(TrialBalanceAccount {
            account_id: row.get("id"),
            account_code: row.get("code"),
            status: row.get("status"),
            ledger_balance,
            entry_balance,
            held_balance,
            available_balance: ledger_balance - held_balance,
            debits: row.get("debits"),
            credits: row.get("credits"),
            entry_count: row.get("entry_count"),
            reconciled: ledger_balance == entry_balance,
        });
    }

    let debits: i64 = total_row.get("debits");
    let credits: i64 = total_row.get("credits");
    let net: i64 = total_row.get("net");
    let currency_mismatches: i64 = mismatch_row.get("currency_mismatches");
    let hold_mismatches: i64 = hold_mismatch_row.get("hold_mismatches");
    let balanced = debits == credits && net == 0;
    let reconciled = balanced
        && currency_mismatches == 0
        && hold_mismatches == 0
        && accounts.iter().all(|account| account.reconciled);

    Ok(TrialBalanceReport {
        currency,
        accounts,
        totals: TrialBalanceTotals {
            debits,
            credits,
            net,
            entry_count: total_row.get("entry_count"),
            currency_mismatches,
            hold_mismatches,
            balanced,
        },
        reconciled,
    })
}
