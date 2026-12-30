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

async fn account_version(pool: &sqlx::PgPool, code: &str) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar("SELECT version FROM accounts WHERE code = $1")
        .bind(code)
        .fetch_one(pool)
        .await?)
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
    let e = format!("user:balance:e:{short_id}");
    let f = format!("user:balance:f:{short_id}");

    for (code, allow_negative) in [
        (&a, false),
        (&b, true),
        (&c, false),
        (&d, true),
        (&e, false),
        (&f, true),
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

    // Repeated account references are valid within one atomic journal. The
    // first entry temporarily crosses below zero, but the final net balance is
    // valid and is the only balance checked against account funds constraints.
    repo.post_transaction(&transaction(
        format!("balance:atomic-seed:{short_id}"),
        vec![entry(e.clone(), 100), entry(f.clone(), -100)],
    ))
    .await?;
    let atomic = repo
        .post_transaction(&transaction(
            format!("balance:atomic-single:{short_id}"),
            vec![
                entry(e.clone(), -150),
                entry(e.clone(), 100),
                entry(f.clone(), 50),
            ],
        ))
        .await?;
    let single_snapshots: Vec<i64> = sqlx::query_scalar(
        r#"
        SELECT e.balance_after
        FROM entries e
        JOIN accounts a ON a.id = e.account_id
        WHERE e.transaction_id = $1 AND a.code = $2
        ORDER BY e.id
        "#,
    )
    .bind(atomic.transaction_id)
    .bind(&e)
    .fetch_all(&pool)
    .await?;
    anyhow::ensure!(
        single_snapshots == vec![-50, 50],
        "single posting must preserve ordered transaction-local snapshots"
    );
    anyhow::ensure!(
        account_state(&pool, &e).await?.0 == 50,
        "single posting must persist the final net account balance"
    );

    let version_before_batch = account_version(&pool, &e).await?;
    let batch = repo
        .post_transactions_batch(&[transaction(
            format!("balance:atomic-batch:{short_id}"),
            vec![
                entry(e.clone(), -100),
                entry(e.clone(), 100),
                entry(f.clone(), 200),
                entry(f.clone(), -200),
            ],
        )])
        .await?;
    let batch_posted = batch.into_iter().next().unwrap()?;
    let batch_snapshots: Vec<i64> = sqlx::query_scalar(
        r#"
        SELECT e.balance_after
        FROM entries e
        JOIN accounts a ON a.id = e.account_id
        WHERE e.transaction_id = $1 AND a.code = $2
        ORDER BY e.id
        "#,
    )
    .bind(batch_posted.transaction_id)
    .bind(&e)
    .fetch_all(&pool)
    .await?;
    anyhow::ensure!(
        batch_snapshots == vec![-50, 50],
        "batch posting must preserve ordered transaction-local snapshots"
    );
    anyhow::ensure!(
        account_version(&pool, &e).await? == version_before_batch + 1,
        "batch must increment an account version once per journal, not once per entry"
    );

    let invalid_atomic = repo
        .post_transaction(&transaction(
            format!("balance:atomic-invalid:{short_id}"),
            vec![
                entry(e.clone(), -100),
                entry(e.clone(), 25),
                entry(f.clone(), 75),
            ],
        ))
        .await
        .unwrap_err();
    anyhow::ensure!(
        matches!(invalid_atomic, LedgerError::InsufficientFunds { .. }),
        "atomic journal with invalid final balance must be rejected"
    );
    anyhow::ensure!(
        account_state(&pool, &e).await?.0 == 50,
        "rejected atomic journal changed account balance"
    );

    let invalid_batch = repo
        .post_transactions_batch(&[transaction(
            format!("balance:atomic-invalid-batch:{short_id}"),
            vec![
                entry(e.clone(), -100),
                entry(e.clone(), 25),
                entry(f.clone(), 75),
            ],
        )])
        .await?;
    anyhow::ensure!(
        matches!(
            invalid_batch.into_iter().next().unwrap(),
            Err(LedgerError::InsufficientFunds { .. })
        ),
        "batch accepted a journal with an invalid final account balance"
    );
    anyhow::ensure!(
        account_state(&pool, &e).await?.0 == 50,
        "rejected batch journal changed account balance"
    );

    // Commands remain sequential inside a batch: the second command must see
    // the first command's accepted final balance, and fail independently.
    let sequential = repo
        .post_transactions_batch(&[
            transaction(
                format!("balance:sequential-first:{short_id}"),
                vec![entry(e.clone(), -40), entry(f.clone(), 40)],
            ),
            transaction(
                format!("balance:sequential-second:{short_id}"),
                vec![entry(e.clone(), -20), entry(f.clone(), 20)],
            ),
        ])
        .await?;
    let mut sequential = sequential.into_iter();
    sequential.next().unwrap()?;
    anyhow::ensure!(
        matches!(
            sequential.next().unwrap(),
            Err(LedgerError::InsufficientFunds { .. })
        ),
        "later batch command must validate against earlier accepted commands"
    );
    anyhow::ensure!(
        account_state(&pool, &e).await?.0 == 10,
        "batch failure isolation or sequential balance state is incorrect"
    );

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
    let frozen_mixed = repo
        .post_transaction(&transaction(
            format!("balance:frozen-mixed:{short_id}"),
            vec![
                entry(a.clone(), -100),
                entry(a.clone(), 200),
                entry(b.clone(), -100),
            ],
        ))
        .await
        .unwrap_err();
    anyhow::ensure!(
        matches!(frozen_mixed, LedgerError::AccountFrozen(_)),
        "frozen account must reject a debit entry even when its journal net is positive"
    );
    let frozen_batch_mixed = repo
        .post_transactions_batch(&[transaction(
            format!("balance:frozen-batch-mixed:{short_id}"),
            vec![
                entry(a.clone(), -100),
                entry(a.clone(), 200),
                entry(b.clone(), -100),
            ],
        )])
        .await?;
    anyhow::ensure!(
        matches!(
            frozen_batch_mixed.into_iter().next().unwrap(),
            Err(LedgerError::AccountFrozen(_))
        ),
        "batch must reject a debit entry on a frozen account even when net is positive"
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
