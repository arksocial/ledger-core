use chrono::{DateTime, Utc};
use serde::Serialize;
use sqlx::{PgPool, Postgres, Row, Transaction};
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

fn parse_report_integer(value: String, field: &str) -> anyhow::Result<i64> {
    value
        .parse::<i64>()
        .map_err(|err| anyhow::anyhow!("report {field} is outside the supported i64 range: {err}"))
}

fn checked_available_balance(ledger_balance: i64, held_balance: i64) -> anyhow::Result<i64> {
    ledger_balance.checked_sub(held_balance).ok_or_else(|| {
        anyhow::anyhow!("account available balance is outside the supported i64 range")
    })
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
    let mut tx = begin_report_transaction(pool).await?;

    let account_rows = sqlx::query(
        r#"
        SELECT
            a.id,
            a.code,
            a.status,
            a.balance,
            a.held_balance,
            COALESCE(SUM(e.amount), 0)::text AS entry_balance,
            COALESCE(SUM(CASE WHEN e.amount < 0 THEN -(e.amount::numeric) ELSE 0 END), 0)::text AS debits,
            COALESCE(SUM(CASE WHEN e.amount > 0 THEN e.amount ELSE 0 END), 0)::text AS credits,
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
            COALESCE(SUM(CASE WHEN amount < 0 THEN -(amount::numeric) ELSE 0 END), 0)::text AS debits,
            COALESCE(SUM(CASE WHEN amount > 0 THEN amount ELSE 0 END), 0)::text AS credits,
            COALESCE(SUM(amount), 0)::text AS net,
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
        let entry_balance =
            parse_report_integer(row.get("entry_balance"), "account entry balance")?;
        let debits = parse_report_integer(row.get("debits"), "account debits")?;
        let credits = parse_report_integer(row.get("credits"), "account credits")?;
        let available_balance = checked_available_balance(ledger_balance, held_balance)?;
        accounts.push(TrialBalanceAccount {
            account_id: row.get("id"),
            account_code: row.get("code"),
            status: row.get("status"),
            ledger_balance,
            entry_balance,
            held_balance,
            available_balance,
            debits,
            credits,
            entry_count: row.get("entry_count"),
            reconciled: ledger_balance == entry_balance,
        });
    }

    let debits = parse_report_integer(total_row.get("debits"), "trial balance debits")?;
    let credits = parse_report_integer(total_row.get("credits"), "trial balance credits")?;
    let net = parse_report_integer(total_row.get("net"), "trial balance net")?;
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

#[derive(Debug, Serialize)]
pub struct AccountBalanceReport {
    pub account_id: Uuid,
    pub account_code: String,
    pub currency: String,
    pub as_of: Option<DateTime<Utc>>,
    pub balance: i64,
    pub stored_balance: i64,
    pub current_entry_balance: i64,
    pub current_reconciled: bool,
    pub currency_mismatches: i64,
}

#[derive(Debug, Serialize)]
pub struct AccountEntriesReport {
    pub entries: Vec<StatementEntry>,
    pub next_before: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct AccountStatementReport {
    #[serde(flatten)]
    pub account: AccountBalanceReport,
    pub entries: Vec<StatementEntry>,
    pub next_before: Option<i64>,
}

#[derive(Debug, Serialize)]
pub struct StatementEntry {
    pub id: i64,
    pub transaction_id: Uuid,
    pub account_code: String,
    pub currency: String,
    pub amount: i64,
    pub balance_after: i64,
    pub created_at: DateTime<Utc>,
}

struct AccountRow {
    id: Uuid,
    code: String,
    currency: String,
    stored_balance: i64,
}

#[derive(Clone, Copy)]
struct EntryBalance {
    balance: i64,
    currency_mismatches: i64,
}

async fn begin_report_transaction(pool: &PgPool) -> anyhow::Result<Transaction<'_, Postgres>> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await?;
    sqlx::query("SET LOCAL statement_timeout = '5000'")
        .execute(&mut *tx)
        .await?;
    Ok(tx)
}

async fn account_row_tx(
    tx: &mut Transaction<'_, Postgres>,
    code: &str,
) -> anyhow::Result<Option<AccountRow>> {
    let row = sqlx::query("SELECT id, code, currency, balance FROM accounts WHERE code = $1")
        .bind(code)
        .fetch_optional(&mut **tx)
        .await?;
    Ok(row.map(|row| AccountRow {
        id: row.get("id"),
        code: row.get("code"),
        currency: row.get("currency"),
        stored_balance: row.get("balance"),
    }))
}

async fn entry_balance_tx(
    tx: &mut Transaction<'_, Postgres>,
    account_id: Uuid,
    currency: &str,
    as_of: Option<DateTime<Utc>>,
) -> anyhow::Result<EntryBalance> {
    let row = sqlx::query(
        r#"
        SELECT
            COALESCE(SUM(e.amount) FILTER (WHERE e.currency::text = $2), 0)::text AS balance,
            COUNT(*) FILTER (WHERE e.currency::text <> $2) AS currency_mismatches
        FROM entries e
        WHERE e.account_id = $1
          AND ($3::timestamptz IS NULL OR e.created_at <= $3::timestamptz)
        "#,
    )
    .bind(account_id)
    .bind(currency)
    .bind(as_of)
    .fetch_one(&mut **tx)
    .await?;
    let balance = parse_report_integer(row.get("balance"), "account balance")?;
    Ok(EntryBalance {
        balance,
        currency_mismatches: row.get("currency_mismatches"),
    })
}

async fn account_balance_from_row_tx(
    tx: &mut Transaction<'_, Postgres>,
    account: &AccountRow,
    as_of: Option<DateTime<Utc>>,
) -> anyhow::Result<AccountBalanceReport> {
    let current = entry_balance_tx(tx, account.id, &account.currency, None).await?;
    let selected = if as_of.is_some() {
        entry_balance_tx(tx, account.id, &account.currency, as_of).await?
    } else {
        current
    };
    Ok(AccountBalanceReport {
        account_id: account.id,
        account_code: account.code.clone(),
        currency: account.currency.clone(),
        as_of,
        balance: selected.balance,
        stored_balance: account.stored_balance,
        current_entry_balance: current.balance,
        current_reconciled: account.stored_balance == current.balance
            && current.currency_mismatches == 0,
        currency_mismatches: selected.currency_mismatches,
    })
}

async fn entries_page_tx(
    tx: &mut Transaction<'_, Postgres>,
    account_id: Uuid,
    as_of: Option<DateTime<Utc>>,
    limit: usize,
    before: Option<i64>,
) -> anyhow::Result<AccountEntriesReport> {
    let rows = sqlx::query(
        r#"
        SELECT e.id, e.transaction_id, a.code AS account_code, e.currency,
               e.amount, e.balance_after, e.created_at
        FROM entries e
        JOIN accounts a ON a.id = e.account_id
        WHERE e.account_id = $1
          AND ($2::timestamptz IS NULL OR e.created_at <= $2::timestamptz)
          AND ($3::bigint IS NULL OR e.id < $3::bigint)
        ORDER BY e.id DESC
        LIMIT $4
        "#,
    )
    .bind(account_id)
    .bind(as_of)
    .bind(before)
    .bind((limit + 1) as i64)
    .fetch_all(&mut **tx)
    .await?;
    let has_more = rows.len() > limit;
    let rows: Vec<_> = rows.into_iter().take(limit).collect();
    let next_before = if has_more {
        rows.last().map(|row| {
            let id: i64 = row.get("id");
            id
        })
    } else {
        None
    };
    let entries = rows.iter().map(statement_entry).collect();
    Ok(AccountEntriesReport {
        entries,
        next_before,
    })
}

fn statement_entry(row: &sqlx::postgres::PgRow) -> StatementEntry {
    StatementEntry {
        id: row.get("id"),
        transaction_id: row.get("transaction_id"),
        account_code: row.get("account_code"),
        currency: row.get("currency"),
        amount: row.get("amount"),
        balance_after: row.get("balance_after"),
        created_at: row.get("created_at"),
    }
}

fn validate_pagination(limit: usize, before: Option<i64>) -> anyhow::Result<()> {
    anyhow::ensure!(
        (1..=100).contains(&limit),
        "limit must be between 1 and 100"
    );
    anyhow::ensure!(
        before.map(|value| value > 0).unwrap_or(true),
        "before must be a positive entry ID"
    );
    Ok(())
}

pub async fn account_balance(
    pool: &PgPool,
    code: &str,
    as_of: Option<DateTime<Utc>>,
) -> anyhow::Result<Option<AccountBalanceReport>> {
    let mut tx = begin_report_transaction(pool).await?;
    let Some(account) = account_row_tx(&mut tx, code).await? else {
        tx.commit().await?;
        return Ok(None);
    };
    let report = account_balance_from_row_tx(&mut tx, &account, as_of).await?;
    tx.commit().await?;
    Ok(Some(report))
}

pub async fn account_entries(
    pool: &PgPool,
    code: &str,
    limit: usize,
    before: Option<i64>,
) -> anyhow::Result<Option<AccountEntriesReport>> {
    validate_pagination(limit, before)?;
    let mut tx = begin_report_transaction(pool).await?;
    let Some(account) = account_row_tx(&mut tx, code).await? else {
        tx.commit().await?;
        return Ok(None);
    };
    let report = entries_page_tx(&mut tx, account.id, None, limit, before).await?;
    tx.commit().await?;
    Ok(Some(report))
}

pub async fn account_statement(
    pool: &PgPool,
    code: &str,
    as_of: Option<DateTime<Utc>>,
    limit: usize,
    before: Option<i64>,
) -> anyhow::Result<Option<AccountStatementReport>> {
    validate_pagination(limit, before)?;
    let mut tx = begin_report_transaction(pool).await?;
    let Some(account) = account_row_tx(&mut tx, code).await? else {
        tx.commit().await?;
        return Ok(None);
    };
    let account = account_balance_from_row_tx(&mut tx, &account, as_of).await?;
    let page = entries_page_tx(&mut tx, account.account_id, as_of, limit, before).await?;
    tx.commit().await?;
    Ok(Some(AccountStatementReport {
        account,
        entries: page.entries,
        next_before: page.next_before,
    }))
}

#[cfg(test)]
mod tests {
    use super::{checked_available_balance, parse_report_integer};

    #[test]
    fn report_integers_require_the_i64_range() {
        assert_eq!(
            parse_report_integer(i64::MAX.to_string(), "test total").unwrap(),
            i64::MAX
        );
        assert_eq!(
            parse_report_integer(i64::MIN.to_string(), "test total").unwrap(),
            i64::MIN
        );
        let error = parse_report_integer("9223372036854775808".into(), "test total")
            .unwrap_err()
            .to_string();
        assert!(error.contains("test total"), "unexpected error: {error}");
        assert!(
            parse_report_integer("-9223372036854775809".into(), "test total").is_err(),
            "below-range aggregate must fail"
        );
    }

    #[test]
    fn available_balance_uses_checked_subtraction() {
        assert_eq!(checked_available_balance(400, 400).unwrap(), 0);
        assert_eq!(checked_available_balance(i64::MAX, 0).unwrap(), i64::MAX);
        assert!(
            checked_available_balance(i64::MIN, 1).is_err(),
            "available-balance underflow must fail"
        );
    }
}
