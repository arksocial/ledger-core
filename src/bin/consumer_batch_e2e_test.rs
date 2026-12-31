use std::time::Duration;

use sqlx::{postgres::PgPoolOptions, PgPool};
use uuid::Uuid;

use ledger_core::commands::{self, CommandEnvelope, ParsedCommand};
use ledger_core::config::Config;
use ledger_core::db::LedgerRepository;
use ledger_core::domain::{
    CreateAccountCmd, EntryInput, HoldFundsCmd, LedgerCommand, PostTransactionCmd,
};
use ledger_core::error::LedgerError;

fn post(
    key: String,
    source: &str,
    destination: &str,
    source_amount: i64,
    destination_amount: i64,
) -> PostTransactionCmd {
    PostTransactionCmd {
        idempotency_key: key,
        currency: "USD".into(),
        description: String::new(),
        metadata: serde_json::json!({}),
        expires_at: None,
        entries: vec![
            EntryInput {
                account_code: source.to_string(),
                amount: source_amount,
            },
            EntryInput {
                account_code: destination.to_string(),
                amount: destination_amount,
            },
        ],
    }
}

fn envelope(command: PostTransactionCmd) -> CommandEnvelope {
    CommandEnvelope::new(LedgerCommand::PostTransaction(command))
}

fn parsed(envelope: &CommandEnvelope) -> anyhow::Result<ParsedCommand> {
    Ok(commands::parse_command(&serde_json::to_vec(envelope)?)?)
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

async fn transaction_count(pool: &PgPool, key: &str) -> anyhow::Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE idempotency_key = $1")
            .bind(key)
            .fetch_one(pool)
            .await?,
    )
}

async fn receipt_status(pool: &PgPool, command_id: Uuid) -> anyhow::Result<String> {
    Ok(
        sqlx::query_scalar("SELECT status FROM command_receipts WHERE command_id = $1")
            .bind(command_id)
            .fetch_one(pool)
            .await?,
    )
}

async fn receipt_count(pool: &PgPool, command_id: Uuid) -> anyhow::Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT COUNT(*) FROM command_receipts WHERE command_id = $1")
            .bind(command_id)
            .fetch_one(pool)
            .await?,
    )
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
    let account_a = format!("consumer-batch:a:{run_id}");
    let account_b = format!("consumer-batch:b:{run_id}");
    let funding = format!("consumer-batch:funding:{run_id}");
    for (code, allow_negative) in [(&account_a, false), (&account_b, false), (&funding, true)] {
        repo.create_account(&CreateAccountCmd {
            code: code.clone(),
            currency: "USD".into(),
            allow_negative,
        })
        .await?;
    }
    repo.post_transaction(&post(
        format!("consumer-batch:seed:{run_id}"),
        &funding,
        &account_a,
        -1_000,
        1_000,
    ))
    .await?;

    let first_key = format!("consumer-batch:first:{run_id}");
    let bad_key = format!("consumer-batch:bad:{run_id}");
    let second_key = format!("consumer-batch:second:{run_id}");
    let first = envelope(post(first_key.clone(), &account_a, &account_b, -100, 100));
    let bad = envelope(post(bad_key.clone(), &account_a, &account_b, -1_000, 1_000));
    let second = envelope(post(second_key.clone(), &account_a, &account_b, -50, 50));
    let first_parsed = parsed(&first)?;
    let bad_parsed = parsed(&bad)?;
    let second_parsed = parsed(&second)?;

    let results = repo
        .execute_post_transaction_batch(&[
            first_parsed.clone(),
            bad_parsed.clone(),
            second_parsed.clone(),
        ])
        .await?;
    anyhow::ensure!(results.len() == 3, "batch result count mismatch");
    anyhow::ensure!(
        matches!(&results[0], Ok(execution) if !execution.replayed),
        "first command should succeed"
    );
    anyhow::ensure!(
        matches!(&results[1], Err(LedgerError::InsufficientFunds { .. })),
        "invalid final balance should be isolated"
    );
    anyhow::ensure!(
        matches!(&results[2], Ok(execution) if !execution.replayed),
        "later valid command should succeed"
    );
    anyhow::ensure!(balance(&pool, &account_a).await? == 850);
    anyhow::ensure!(balance(&pool, &account_b).await? == 150);
    anyhow::ensure!(transaction_count(&pool, &first_key).await? == 1);
    anyhow::ensure!(transaction_count(&pool, &bad_key).await? == 0);
    anyhow::ensure!(transaction_count(&pool, &second_key).await? == 1);
    anyhow::ensure!(receipt_status(&pool, first.command_id).await? == "succeeded");
    anyhow::ensure!(receipt_status(&pool, bad.command_id).await? == "failed_permanent");
    anyhow::ensure!(receipt_status(&pool, second.command_id).await? == "succeeded");
    let receipt_timestamps: i64 = sqlx::query_scalar(
        "SELECT COUNT(DISTINCT created_at) FROM command_receipts WHERE command_id IN ($1, $2, $3)",
    )
    .bind(first.command_id)
    .bind(bad.command_id)
    .bind(second.command_id)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(
        receipt_timestamps == 1,
        "batch receipts must share one transaction"
    );
    println!("ordered_batch_and_permanent_isolation=ok");

    let replay_results = repo
        .execute_post_transaction_batch(&[
            first_parsed.clone(),
            bad_parsed.clone(),
            second_parsed.clone(),
        ])
        .await?;
    anyhow::ensure!(
        matches!(&replay_results[0], Ok(execution) if execution.replayed),
        "first receipt should replay"
    );
    anyhow::ensure!(
        matches!(&replay_results[1], Err(LedgerError::Validation(_))),
        "permanent failure should remain rejected"
    );
    anyhow::ensure!(
        matches!(&replay_results[2], Ok(execution) if execution.replayed),
        "second receipt should replay"
    );
    anyhow::ensure!(balance(&pool, &account_a).await? == 850);
    anyhow::ensure!(balance(&pool, &account_b).await? == 150);
    println!("batch_receipt_replay=ok");

    let changed = envelope(post(first_key.clone(), &account_a, &account_b, -101, 101));
    let third_key = format!("consumer-batch:third:{run_id}");
    let third = envelope(post(third_key.clone(), &account_a, &account_b, -25, 25));
    let changed_results = repo
        .execute_post_transaction_batch(&[parsed(&changed)?, parsed(&third)?])
        .await?;
    anyhow::ensure!(
        matches!(&changed_results[0], Err(LedgerError::Validation(_))),
        "changed payload must be rejected"
    );
    anyhow::ensure!(
        matches!(&changed_results[1], Ok(execution) if !execution.replayed),
        "valid command after idempotency misuse should commit"
    );
    anyhow::ensure!(transaction_count(&pool, &first_key).await? == 1);
    anyhow::ensure!(transaction_count(&pool, &third_key).await? == 1);
    anyhow::ensure!(balance(&pool, &account_a).await? == 825);
    anyhow::ensure!(balance(&pool, &account_b).await? == 175);
    anyhow::ensure!(version(&pool, &account_a).await? == 4);
    anyhow::ensure!(version(&pool, &account_b).await? == 3);
    anyhow::ensure!(version(&pool, &funding).await? == 1);
    println!("batch_idempotency_misuse=ok");

    let valid_key = format!("consumer-batch:transient-valid:{run_id}");
    let processing_key = format!("consumer-batch:transient-processing:{run_id}");
    let valid = envelope(post(valid_key.clone(), &account_a, &account_b, -10, 10));
    let processing = envelope(post(processing_key, &account_a, &account_b, -20, 20));
    let valid_parsed = parsed(&valid)?;
    let processing_parsed = parsed(&processing)?;
    sqlx::query(
        "INSERT INTO command_receipts (command_id, command_type, payload_hash, status) VALUES ($1, 'post_transaction', $2, 'processing')",
    )
    .bind(processing.command_id)
    .bind(processing_parsed.payload_hash)
    .execute(&pool)
    .await?;
    let transient = repo
        .execute_post_transaction_batch(&[valid_parsed, processing_parsed])
        .await;
    anyhow::ensure!(
        matches!(transient, Err(LedgerError::Transient(_))),
        "processing receipt must abort the batch as transient"
    );
    anyhow::ensure!(transaction_count(&pool, &valid_key).await? == 0);
    anyhow::ensure!(receipt_count(&pool, valid.command_id).await? == 0);
    anyhow::ensure!(balance(&pool, &account_a).await? == 825);
    anyhow::ensure!(version(&pool, &account_a).await? == 4);
    anyhow::ensure!(version(&pool, &account_b).await? == 3);
    sqlx::query("DELETE FROM command_receipts WHERE command_id = $1")
        .bind(processing.command_id)
        .execute(&pool)
        .await?;
    println!("transient_batch_rollback=ok");

    let fenced = LedgerRepository::new_fenced(pool.clone(), Duration::from_millis(500));
    let owner = fenced.writer_owner_id().expect("fenced owner missing");
    let mut acquired = false;
    for _ in 0..100 {
        match fenced.acquire_writer_leadership().await {
            Ok(()) => {
                acquired = true;
                break;
            }
            Err(LedgerError::WriterNotLeader) => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(error) => return Err(error.into()),
        }
    }
    anyhow::ensure!(acquired, "fenced writer did not acquire leadership");
    sqlx::query(
        "UPDATE writer_leadership SET expires_at = clock_timestamp() - INTERVAL '1 second' WHERE singleton = 1 AND owner_id = $1",
    )
    .bind(owner)
    .execute(&pool)
    .await?;
    let fenced_key_a = format!("consumer-batch:fenced-a:{run_id}");
    let fenced_key_b = format!("consumer-batch:fenced-b:{run_id}");
    let fenced_a = envelope(post(fenced_key_a.clone(), &account_a, &account_b, -1, 1));
    let fenced_b = envelope(post(fenced_key_b.clone(), &account_a, &account_b, -2, 2));
    let fenced_result = fenced
        .execute_post_transaction_batch(&[parsed(&fenced_a)?, parsed(&fenced_b)?])
        .await;
    anyhow::ensure!(
        matches!(fenced_result, Err(LedgerError::WriterFenced)),
        "expired writer must not execute a batch"
    );
    anyhow::ensure!(transaction_count(&pool, &fenced_key_a).await? == 0);
    anyhow::ensure!(transaction_count(&pool, &fenced_key_b).await? == 0);
    anyhow::ensure!(receipt_count(&pool, fenced_a.command_id).await? == 0);
    anyhow::ensure!(receipt_count(&pool, fenced_b.command_id).await? == 0);
    fenced.release_writer_leadership().await?;
    println!("batch_fencing=ok");

    let duplicate_key = format!("consumer-batch:duplicate:{run_id}");
    let duplicate_first = envelope(post(
        duplicate_key.clone(),
        &account_a,
        &account_b,
        -5,
        5,
    ));
    let duplicate_second = envelope(post(
        duplicate_key.clone(),
        &account_a,
        &account_b,
        -5,
        5,
    ));
    anyhow::ensure!(
        duplicate_first.command_id != duplicate_second.command_id,
        "duplicate test commands must have different command IDs"
    );
    let duplicate_results = repo
        .execute_post_transaction_batch(&[
            parsed(&duplicate_first)?,
            parsed(&duplicate_second)?,
        ])
        .await?;
    anyhow::ensure!(
        matches!(&duplicate_results[0], Ok(execution) if !execution.replayed),
        "first duplicate command should post"
    );
    anyhow::ensure!(
        matches!(&duplicate_results[1], Ok(execution) if execution.replayed),
        "second duplicate command should replay"
    );
    anyhow::ensure!(transaction_count(&pool, &duplicate_key).await? == 1);
    anyhow::ensure!(balance(&pool, &account_a).await? == 820);
    anyhow::ensure!(balance(&pool, &account_b).await? == 180);
    anyhow::ensure!(
        receipt_status(&pool, duplicate_first.command_id).await? == "succeeded"
    );
    anyhow::ensure!(
        receipt_status(&pool, duplicate_second.command_id).await? == "succeeded"
    );
    println!("batch_same_key_idempotency=ok");

    let held_account = format!("consumer-batch:held:{run_id}");
    let held_peer = format!("consumer-batch:held-peer:{run_id}");
    let held_funding = format!("consumer-batch:held-funding:{run_id}");
    for code in [&held_account, &held_peer, &held_funding] {
        repo.create_account(&CreateAccountCmd {
            code: code.clone(),
            currency: "USD".into(),
            allow_negative: true,
        })
        .await?;
    }
    repo.post_transaction(&post(
        format!("consumer-batch:held-seed:{run_id}"),
        &held_funding,
        &held_account,
        -1_000,
        1_000,
    ))
    .await?;
    repo.hold_funds(&HoldFundsCmd {
        idempotency_key: format!("consumer-batch:held-reserve:{run_id}"),
        account_code: held_account.clone(),
        amount: 800,
    })
    .await?;
    let invalid_held = envelope(post(
        format!("consumer-batch:invalid-held:{run_id}"),
        &held_account,
        &held_peer,
        -300,
        300,
    ));
    let valid_after_held = envelope(post(
        format!("consumer-batch:valid-after-held:{run_id}"),
        &held_funding,
        &held_peer,
        -50,
        50,
    ));
    let held_results = repo
        .execute_post_transaction_batch(&[parsed(&invalid_held)?, parsed(&valid_after_held)?])
        .await?;
    anyhow::ensure!(held_results.len() == 2, "held batch result count mismatch");
    anyhow::ensure!(
        matches!(&held_results[0], Err(LedgerError::InsufficientFunds { .. })),
        "held debit must be isolated as insufficient funds"
    );
    anyhow::ensure!(
        matches!(&held_results[1], Ok(execution) if !execution.replayed),
        "valid command after held failure must commit"
    );
    anyhow::ensure!(balance(&pool, &held_account).await? == 1_000);
    anyhow::ensure!(balance(&pool, &held_peer).await? == 50);
    anyhow::ensure!(balance(&pool, &held_funding).await? == -1_050);
    anyhow::ensure!(
        receipt_status(&pool, invalid_held.command_id).await? == "failed_permanent"
    );
    anyhow::ensure!(
        receipt_status(&pool, valid_after_held.command_id).await? == "succeeded"
    );
    println!("batch_held_funds_isolation=ok");

    let forged_key = format!("consumer-batch:forged-metadata:{run_id}");
    let mut forged_cmd = post(
        forged_key.clone(),
        &account_a,
        &account_b,
        -1,
        1,
    );
    forged_cmd.metadata = serde_json::json!({
        "fx": { "provenance": "post_fx_transaction" }
    });
    let forged = envelope(forged_cmd);
    let forged_results = repo
        .execute_post_transaction_batch(&[parsed(&forged)?])
        .await?;
    anyhow::ensure!(forged_results.len() == 1, "forged batch result count mismatch");
    anyhow::ensure!(
        matches!(&forged_results[0], Err(LedgerError::Validation(_))),
        "batch must reject forged FX metadata"
    );
    anyhow::ensure!(
        transaction_count(&pool, &forged_key).await? == 0,
        "forged batch metadata must not post a transaction"
    );
    anyhow::ensure!(
        receipt_status(&pool, forged.command_id).await? == "failed_permanent",
        "forged batch command must have a permanent receipt"
    );
    println!("batch_forged_metadata_rejected=ok");

    let create = CommandEnvelope::new(LedgerCommand::CreateAccount(CreateAccountCmd {
        code: format!("consumer-batch:not-allowed:{run_id}"),
        currency: "USD".into(),
        allow_negative: true,
    }));
    let create_error = repo
        .execute_post_transaction_batch(&[parsed(&create)?])
        .await
        .expect_err("non-post commands must not enter this batch path");
    anyhow::ensure!(
        matches!(create_error, LedgerError::Validation(_)),
        "unexpected non-post batch error: {create_error}"
    );
    println!("batch_scope_guard=ok");
    println!("consumer_batch_e2e_test=ok");
    Ok(())
}
