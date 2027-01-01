use std::time::Duration;

use sqlx::{postgres::PgPoolOptions, PgPool};
use uuid::Uuid;

use ledger_core::config::Config;
use ledger_core::db::LedgerRepository;
use ledger_core::domain::{CreateAccountCmd, EntryInput, PostTransactionCmd, SetAccountStatusCmd};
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

async fn balance(pool: &PgPool, code: &str) -> anyhow::Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT balance FROM accounts WHERE code = $1")
            .bind(code)
            .fetch_one(pool)
            .await?,
    )
}

async fn version(pool: &PgPool, code: &str) -> anyhow::Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT version FROM accounts WHERE code = $1")
            .bind(code)
            .fetch_one(pool)
            .await?,
    )
}

async fn snapshots(pool: &PgPool, transaction_id: Uuid, code: &str) -> anyhow::Result<Vec<i64>> {
    Ok(sqlx::query_scalar(
        r#"
            SELECT e.balance_after
            FROM entries e
            JOIN accounts a ON a.id = e.account_id
            WHERE e.transaction_id = $1 AND a.code = $2
            ORDER BY e.id
            "#,
    )
    .bind(transaction_id)
    .bind(code)
    .fetch_all(pool)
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

    let run_id = Uuid::now_v7().simple().to_string();
    let short_id = &run_id[run_id.len() - 8..];
    let single_target = format!("atomic:single:a:{short_id}");
    let single_counterparty = format!("atomic:single:b:{short_id}");
    let batch_target = format!("atomic:batch:a:{short_id}");
    let batch_counterparty = format!("atomic:batch:b:{short_id}");

    for (code, allow_negative) in [
        (&single_target, false),
        (&single_counterparty, true),
        (&batch_target, false),
        (&batch_counterparty, true),
    ] {
        repo.create_account(&CreateAccountCmd {
            code: code.clone(),
            currency: "USD".into(),
            allow_negative,
        })
        .await?;
    }

    for (target, counterparty, suffix) in [
        (&single_target, &single_counterparty, "single"),
        (&batch_target, &batch_counterparty, "batch"),
    ] {
        repo.post_transaction(&transaction(
            format!("atomic:seed:{suffix}:{short_id}"),
            vec![
                entry(target.clone(), 100),
                entry(counterparty.clone(), -100),
            ],
        ))
        .await?;
    }

    let mut failures = Vec::new();
    let single_key = format!("atomic:single:journal:{short_id}");
    match repo
        .post_transaction(&transaction(
            single_key.clone(),
            vec![
                entry(single_target.clone(), -150),
                entry(single_target.clone(), 100),
                entry(single_counterparty.clone(), 50),
            ],
        ))
        .await
    {
        Ok(posted) => {
            let actual_balance = balance(&pool, &single_target).await?;
            let actual_version = version(&pool, &single_target).await?;
            let actual_snapshots = snapshots(&pool, posted.transaction_id, &single_target).await?;
            anyhow::ensure!(
                actual_balance == 50,
                "single final balance was {actual_balance}"
            );
            anyhow::ensure!(actual_version == 2, "single version was {actual_version}");
            anyhow::ensure!(
                actual_snapshots == vec![-50, 50],
                "single snapshots were {actual_snapshots:?}"
            );
            println!("single_final_net=ok");
        }
        Err(error) => {
            failures.push(format!("single journal rejected: {error}"));
            println!("single_final_net=rejected:{error}");
        }
    }

    let batch_key = format!("atomic:batch:journal:{short_id}");
    match repo
        .post_transactions_batch(&[transaction(
            batch_key.clone(),
            vec![
                entry(batch_target.clone(), -150),
                entry(batch_target.clone(), 100),
                entry(batch_counterparty.clone(), 50),
            ],
        )])
        .await
    {
        Ok(mut results) => match results.pop().expect("batch result missing") {
            Ok(posted) => {
                let actual_balance = balance(&pool, &batch_target).await?;
                let actual_version = version(&pool, &batch_target).await?;
                let actual_snapshots =
                    snapshots(&pool, posted.transaction_id, &batch_target).await?;
                anyhow::ensure!(
                    actual_balance == 50,
                    "batch final balance was {actual_balance}"
                );
                anyhow::ensure!(actual_version == 2, "batch version was {actual_version}");
                anyhow::ensure!(
                    actual_snapshots == vec![-50, 50],
                    "batch snapshots were {actual_snapshots:?}"
                );
                println!("batch_final_net=ok");
            }
            Err(error) => {
                failures.push(format!("batch journal rejected: {error}"));
                println!("batch_final_net=rejected:{error}");
            }
        },
        Err(error) => {
            failures.push(format!("batch execution failed: {error}"));
            println!("batch_final_net=execution_error:{error}");
        }
    }

    let invalid_single = repo
        .post_transaction(&transaction(
            format!("atomic:single:invalid:{short_id}"),
            vec![
                entry(single_target.clone(), -100),
                entry(single_target.clone(), 25),
                entry(single_counterparty.clone(), 75),
            ],
        ))
        .await
        .expect_err("invalid single final balance must be rejected");
    anyhow::ensure!(
        matches!(invalid_single, LedgerError::InsufficientFunds { .. }),
        "unexpected single invalid-final error: {invalid_single}"
    );
    anyhow::ensure!(balance(&pool, &single_target).await? == 50);
    anyhow::ensure!(version(&pool, &single_target).await? == 2);
    println!("single_invalid_final=ok");

    let invalid_batch = repo
        .post_transactions_batch(&[transaction(
            format!("atomic:batch:invalid:{short_id}"),
            vec![
                entry(batch_target.clone(), -100),
                entry(batch_target.clone(), 25),
                entry(batch_counterparty.clone(), 75),
            ],
        )])
        .await?
        .pop()
        .expect("batch result missing")
        .unwrap_err();
    anyhow::ensure!(
        matches!(invalid_batch, LedgerError::InsufficientFunds { .. }),
        "unexpected batch invalid-final error: {invalid_batch}"
    );
    anyhow::ensure!(balance(&pool, &batch_target).await? == 50);
    anyhow::ensure!(version(&pool, &batch_target).await? == 2);
    println!("batch_invalid_final=ok");

    let sequential = repo
        .post_transactions_batch(&[
            transaction(
                format!("atomic:batch:sequential-first:{short_id}"),
                vec![
                    entry(batch_target.clone(), -40),
                    entry(batch_counterparty.clone(), 40),
                ],
            ),
            transaction(
                format!("atomic:batch:sequential-second:{short_id}"),
                vec![
                    entry(batch_target.clone(), -20),
                    entry(batch_counterparty.clone(), 20),
                ],
            ),
        ])
        .await?;
    let mut sequential = sequential.into_iter();
    sequential
        .next()
        .expect("first sequential result missing")
        .expect("first sequential command should succeed");
    let second = sequential.next().expect("second sequential result missing");
    anyhow::ensure!(
        matches!(second, Err(LedgerError::InsufficientFunds { .. })),
        "second sequential command should fail against the first command's final balance"
    );
    anyhow::ensure!(balance(&pool, &batch_target).await? == 10);
    anyhow::ensure!(version(&pool, &batch_target).await? == 3);
    println!("batch_sequential=ok");

    repo.set_account_status(&SetAccountStatusCmd {
        account_code: single_target.clone(),
        status: "frozen".into(),
    })
    .await?;
    let frozen_single = repo
        .post_transaction(&transaction(
            format!("atomic:single:frozen:{short_id}"),
            vec![
                entry(single_target.clone(), -100),
                entry(single_target.clone(), 200),
                entry(single_counterparty.clone(), -100),
            ],
        ))
        .await
        .expect_err("frozen debit must be rejected even with a positive net delta");
    anyhow::ensure!(
        matches!(frozen_single, LedgerError::AccountFrozen(_)),
        "unexpected frozen single error: {frozen_single}"
    );
    anyhow::ensure!(balance(&pool, &single_target).await? == 50);
    println!("single_frozen_entry=ok");

    repo.set_account_status(&SetAccountStatusCmd {
        account_code: batch_target.clone(),
        status: "frozen".into(),
    })
    .await?;
    let frozen_batch = repo
        .post_transactions_batch(&[transaction(
            format!("atomic:batch:frozen:{short_id}"),
            vec![
                entry(batch_target.clone(), -100),
                entry(batch_target.clone(), 200),
                entry(batch_counterparty.clone(), -100),
            ],
        )])
        .await?
        .pop()
        .expect("batch result missing")
        .unwrap_err();
    anyhow::ensure!(
        matches!(frozen_batch, LedgerError::AccountFrozen(_)),
        "unexpected frozen batch error: {frozen_batch}"
    );
    anyhow::ensure!(balance(&pool, &batch_target).await? == 10);
    println!("batch_frozen_entry=ok");

    let overflow_account = format!("atomic:overflow:{short_id}");
    let safe_target = format!("atomic:safe:a:{short_id}");
    let safe_counterparty = format!("atomic:safe:b:{short_id}");
    for (code, allow_negative) in [
        (&overflow_account, true),
        (&safe_target, false),
        (&safe_counterparty, true),
    ] {
        repo.create_account(&CreateAccountCmd {
            code: code.clone(),
            currency: "USD".into(),
            allow_negative,
        })
        .await?;
    }
    repo.post_transaction(&transaction(
        format!("atomic:safe:seed:{short_id}"),
        vec![
            entry(safe_target.clone(), 100),
            entry(safe_counterparty.clone(), -100),
        ],
    ))
    .await?;
    sqlx::query("UPDATE accounts SET balance = $1 WHERE code = $2")
        .bind(i64::MAX)
        .bind(&overflow_account)
        .execute(&pool)
        .await?;
    let overflow_version = version(&pool, &overflow_account).await?;
    let mut overflow_results = repo
        .post_transactions_batch(&[
            transaction(
                format!("atomic:overflow:journal:{short_id}"),
                vec![
                    entry(overflow_account.clone(), 1),
                    entry(overflow_account.clone(), -1),
                ],
            ),
            transaction(
                format!("atomic:safe:journal:{short_id}"),
                vec![
                    entry(safe_target.clone(), -40),
                    entry(safe_counterparty.clone(), 40),
                ],
            ),
        ])
        .await?
        .into_iter();
    let overflow_error = overflow_results
        .next()
        .expect("overflow result missing")
        .unwrap_err();
    anyhow::ensure!(
        matches!(overflow_error, LedgerError::Overflow),
        "unexpected overflow error: {overflow_error}"
    );
    overflow_results
        .next()
        .expect("safe result missing")
        .expect("valid command should survive an earlier overflow");
    anyhow::ensure!(overflow_results.next().is_none());
    anyhow::ensure!(balance(&pool, &overflow_account).await? == i64::MAX);
    anyhow::ensure!(version(&pool, &overflow_account).await? == overflow_version);
    anyhow::ensure!(balance(&pool, &safe_target).await? == 60);
    println!("batch_overflow_isolation=ok");

    let identity_account = format!("atomic:identity:{short_id}");
    let identity_counterparty = format!("atomic:identity:counterparty:{short_id}");
    for code in [&identity_account, &identity_counterparty] {
        repo.create_account(&CreateAccountCmd {
            code: code.clone(),
            currency: "USD".into(),
            allow_negative: true,
        })
        .await?;
    }
    let renamed_identity = format!("{identity_account}:renamed");
    sqlx::query("UPDATE accounts SET code = $1 WHERE code = $2")
        .bind(&renamed_identity)
        .bind(&identity_account)
        .execute(&pool)
        .await?;
    repo.post_transaction(&transaction(
        format!("atomic:identity:journal:{short_id}"),
        vec![
            entry(renamed_identity.clone(), 100),
            entry(identity_counterparty.clone(), -100),
        ],
    ))
    .await?;
    let currency_update = sqlx::query("UPDATE accounts SET currency = 'EUR' WHERE code = $1")
        .bind(&renamed_identity)
        .execute(&pool)
        .await;
    anyhow::ensure!(
        currency_update.is_err(),
        "account currency identity update after entries must be rejected"
    );
    let code_update = sqlx::query("UPDATE accounts SET code = $1 WHERE code = $2")
        .bind(format!("{renamed_identity}:again"))
        .bind(&renamed_identity)
        .execute(&pool)
        .await;
    anyhow::ensure!(
        code_update.is_err(),
        "account code identity update after entries must be rejected"
    );
    anyhow::ensure!(balance(&pool, &renamed_identity).await? == 100);
    println!("account_identity_guard=ok");

    anyhow::ensure!(
        failures.is_empty(),
        "final-net regression checks failed: {}",
        failures.join("; ")
    );
    Ok(())
}
