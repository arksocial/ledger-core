use std::time::Duration;

use sqlx::postgres::PgPoolOptions;
use sqlx::Row;

use ledger_core::config::Config;
use ledger_core::db::LedgerRepository;
use ledger_core::domain::{
    CreateAccountCmd, EntryInput, HoldFundsCmd, PostTransactionCmd, ReleaseHoldCmd,
    SetAccountStatusCmd,
};
use ledger_core::error::LedgerError;

fn transaction(key: String, entries: Vec<EntryInput>) -> PostTransactionCmd {
    PostTransactionCmd {
        idempotency_key: key,
        currency: "USD".into(),
        description: String::new(),
        metadata: serde_json::json!({}),
        expires_at: None,
        entries,
    }
}

fn entry(account_code: String, amount: i64) -> EntryInput {
    EntryInput {
        account_code,
        amount,
    }
}

async fn account_state(pool: &sqlx::PgPool, code: &str) -> anyhow::Result<(i64, i64, String)> {
    let row = sqlx::query("SELECT balance, held_balance, status FROM accounts WHERE code = $1")
        .bind(code)
        .fetch_one(pool)
        .await?;
    let balance: i64 = row.get("balance");
    let held_balance: i64 = row.get("held_balance");
    let status: String = row.get("status");
    Ok((balance, held_balance, status))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    let config = Config::from_env();
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .acquire_timeout(Duration::from_secs(5))
        .connect(&config.database_url)
        .await?;
    let repo = LedgerRepository::new_unfenced(pool.clone());
    repo.run_migrations().await?;

    let run_id = uuid::Uuid::now_v7().simple().to_string();
    let short_id = &run_id[run_id.len() - 8..];
    let a = format!("user:balance:a:{short_id}");
    let b = format!("user:balance:b:{short_id}");
    let c = format!("user:balance:c:{short_id}");
    let d = format!("user:balance:d:{short_id}");
    let x = format!("user:balance:x:{short_id}");
    let y = format!("user:balance:y:{short_id}");

    for (code, allow_negative) in [
        (&a, false),
        (&b, true),
        (&c, false),
        (&d, true),
        (&x, false),
        (&y, true),
    ] {
        repo.create_account(&CreateAccountCmd {
            code: code.clone(),
            currency: "USD".into(),
            allow_negative,
        })
        .await?;
    }

    repo.post_transaction(&transaction(
        format!("balance:fund:{short_id}"),
        vec![entry(a.clone(), 1000), entry(b.clone(), -1000)],
    ))
    .await?;

    // Repeated account references are valid. The first x leg temporarily
    // projects below zero, but the complete atomic journal leaves x at zero.
    repo.post_transaction(&transaction(
        format!("balance:duplicate-fund:{short_id}"),
        vec![entry(x.clone(), 100), entry(y.clone(), -100)],
    ))
    .await?;
    let repeated_single = repo
        .post_transaction(&transaction(
            format!("balance:duplicate-single:{short_id}"),
            vec![
                entry(x.clone(), -150),
                entry(y.clone(), 150),
                entry(x.clone(), 50),
                entry(y.clone(), -50),
            ],
        ))
        .await?;
    anyhow::ensure!(account_state(&pool, &x).await?.0 == 0);
    let single_snapshots: Vec<i64> = sqlx::query_scalar(
        "SELECT e.balance_after FROM entries e JOIN accounts a ON a.id = e.account_id WHERE e.transaction_id = $1 AND a.code = $2 ORDER BY e.id",
    )
    .bind(repeated_single.transaction_id)
    .bind(&x)
    .fetch_all(&pool)
    .await?;
    anyhow::ensure!(single_snapshots == vec![-50, 0], "unexpected single-posting snapshots: {single_snapshots:?}");

    repo.post_transaction(&transaction(
        format!("balance:duplicate-batch-fund:{short_id}"),
        vec![entry(x.clone(), 100), entry(y.clone(), -100)],
    ))
    .await?;
    let repeated_batch = repo
        .post_transactions_batch(&[transaction(
            format!("balance:duplicate-batch:{short_id}"),
            vec![
                entry(x.clone(), -150),
                entry(y.clone(), 150),
                entry(x.clone(), 50),
                entry(y.clone(), -50),
            ],
        )])
        .await?;
    let repeated_batch = repeated_batch.into_iter().next().unwrap()?;
    anyhow::ensure!(account_state(&pool, &x).await?.0 == 0);
    let batch_snapshots: Vec<i64> = sqlx::query_scalar(
        "SELECT e.balance_after FROM entries e JOIN accounts a ON a.id = e.account_id WHERE e.transaction_id = $1 AND a.code = $2 ORDER BY e.id",
    )
    .bind(repeated_batch.transaction_id)
    .bind(&x)
    .fetch_all(&pool)
    .await?;
    anyhow::ensure!(batch_snapshots == vec![-50, 0], "unexpected batch-posting snapshots: {batch_snapshots:?}");

    let hold = repo
        .hold_funds(&HoldFundsCmd {
            idempotency_key: format!("balance:hold:{short_id}"),
            account_code: a.clone(),
            amount: 400,
        })
        .await?;
    let duplicate_hold = repo
        .hold_funds(&HoldFundsCmd {
            idempotency_key: format!("balance:hold:{short_id}"),
            account_code: a.clone(),
            amount: 400,
        })
        .await?;
    anyhow::ensure!(hold == duplicate_hold, "hold replay created a new hold");
    anyhow::ensure!(account_state(&pool, &a).await? == (1000, 400, "active".into()));

    let insufficient = repo
        .post_transaction(&transaction(
            format!("balance:too-much:{short_id}"),
            vec![entry(a.clone(), -700), entry(b.clone(), 700)],
        ))
        .await
        .unwrap_err();
    anyhow::ensure!(matches!(
        insufficient,
        LedgerError::InsufficientFunds { .. }
    ));
    anyhow::ensure!(account_state(&pool, &a).await?.0 == 1000);

    repo.post_transaction(&transaction(
        format!("balance:within-hold:{short_id}"),
        vec![entry(a.clone(), -600), entry(b.clone(), 600)],
    ))
    .await?;
    anyhow::ensure!(account_state(&pool, &a).await? == (400, 400, "active".into()));

    let batch = repo
        .post_transactions_batch(&[transaction(
            format!("balance:batch-held:{short_id}"),
            vec![entry(a.clone(), -1), entry(b.clone(), 1)],
        )])
        .await?;
    anyhow::ensure!(
        matches!(
            batch.into_iter().next().unwrap(),
            Err(LedgerError::InsufficientFunds { .. })
        ),
        "batch bypassed held funds"
    );
    anyhow::ensure!(account_state(&pool, &a).await?.0 == 400);

    repo.release_hold(&ReleaseHoldCmd { hold_id: hold }).await?;
    repo.release_hold(&ReleaseHoldCmd { hold_id: hold }).await?;
    anyhow::ensure!(account_state(&pool, &a).await? == (400, 0, "active".into()));

    repo.set_account_status(&SetAccountStatusCmd {
        account_code: a.clone(),
        status: "frozen".into(),
    })
    .await?;
    let frozen = repo
        .post_transaction(&transaction(
            format!("balance:frozen-debit:{short_id}"),
            vec![entry(a.clone(), -100), entry(b.clone(), 100)],
        ))
        .await
        .unwrap_err();
    anyhow::ensure!(matches!(frozen, LedgerError::AccountFrozen(_)));
    let frozen_repeated_debit = repo
        .post_transaction(&transaction(
            format!("balance:frozen-repeated-debit:{short_id}"),
            vec![
                entry(a.clone(), -50),
                entry(b.clone(), 50),
                entry(a.clone(), 100),
                entry(b.clone(), -100),
            ],
        ))
        .await
        .unwrap_err();
    anyhow::ensure!(
        matches!(frozen_repeated_debit, LedgerError::AccountFrozen(_)),
        "a frozen account must reject a debit leg even when its net movement is a credit"
    );
    let frozen_repeated_batch = repo
        .post_transactions_batch(&[transaction(
            format!("balance:frozen-repeated-batch:{short_id}"),
            vec![
                entry(a.clone(), -50),
                entry(b.clone(), 50),
                entry(a.clone(), 100),
                entry(b.clone(), -100),
            ],
        )])
        .await?;
    anyhow::ensure!(
        matches!(
            frozen_repeated_batch.into_iter().next().unwrap(),
            Err(LedgerError::AccountFrozen(_))
        ),
        "batch posting must preserve the frozen-account debit restriction"
    );
    let frozen_hold = repo
        .hold_funds(&HoldFundsCmd {
            idempotency_key: format!("balance:frozen-hold:{short_id}"),
            account_code: a.clone(),
            amount: 1,
        })
        .await
        .unwrap_err();
    anyhow::ensure!(matches!(frozen_hold, LedgerError::AccountFrozen(_)));

    repo.post_transaction(&transaction(
        format!("balance:frozen-credit:{short_id}"),
        vec![entry(b.clone(), -100), entry(a.clone(), 100)],
    ))
    .await?;
    anyhow::ensure!(account_state(&pool, &a).await? == (500, 0, "frozen".into()));

    repo.set_account_status(&SetAccountStatusCmd {
        account_code: a.clone(),
        status: "active".into(),
    })
    .await?;
    let close_nonzero = repo
        .set_account_status(&SetAccountStatusCmd {
            account_code: a.clone(),
            status: "closed".into(),
        })
        .await
        .unwrap_err();
    anyhow::ensure!(matches!(close_nonzero, LedgerError::Validation(_)));

    repo.set_account_status(&SetAccountStatusCmd {
        account_code: c.clone(),
        status: "frozen".into(),
    })
    .await?;
    repo.set_account_status(&SetAccountStatusCmd {
        account_code: c.clone(),
        status: "closed".into(),
    })
    .await?;
    let closed = repo
        .post_transaction(&transaction(
            format!("balance:closed-credit:{short_id}"),
            vec![entry(d.clone(), -100), entry(c.clone(), 100)],
        ))
        .await
        .unwrap_err();
    anyhow::ensure!(matches!(closed, LedgerError::AccountClosed(_)));
    let reopen = repo
        .set_account_status(&SetAccountStatusCmd {
            account_code: c.clone(),
            status: "active".into(),
        })
        .await
        .unwrap_err();
    anyhow::ensure!(matches!(reopen, LedgerError::AccountClosed(_)));

    println!("hold_id={hold}");
    println!("hold_release_idempotent=ok");
    println!("held_funds_enforced=ok");
    println!("frozen_closed_states_enforced=ok");
    Ok(())
}
