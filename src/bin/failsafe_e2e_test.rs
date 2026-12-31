use std::time::Duration;

use sqlx::postgres::PgPoolOptions;
use sqlx::Row;
use uuid::Uuid;

use ledger_core::commands::{self, CommandEnvelope, ParsedCommand};
use ledger_core::config::Config;
use ledger_core::db::LedgerRepository;
use ledger_core::domain::{CreateAccountCmd, EntryInput, LedgerCommand, PostTransactionCmd};
use ledger_core::error::LedgerError;
use ledger_core::reconciliation;

fn parsed_envelope(envelope: &CommandEnvelope) -> anyhow::Result<ParsedCommand> {
    Ok(commands::parse_command(&serde_json::to_vec(envelope)?)?)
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
    let account_a = format!("failsafe:a:{run_id}");
    let account_b = format!("failsafe:b:{run_id}");
    for code in [&account_a, &account_b] {
        repo.create_account(&CreateAccountCmd {
            code: code.clone(),
            currency: "ZZZ".into(),
            allow_negative: true,
        })
        .await?;
    }

    let idempotency_key = format!("failsafe:tx:{run_id}");
    let envelope = CommandEnvelope {
        command_id: Uuid::now_v7(),
        command: LedgerCommand::PostTransaction(PostTransactionCmd {
            idempotency_key: idempotency_key.clone(),
            currency: "ZZZ".into(),
            description: String::new(),
            metadata: serde_json::json!({}),
            expires_at: None,
            entries: vec![
                EntryInput {
                    account_code: account_a.clone(),
                    amount: 1_000,
                },
                EntryInput {
                    account_code: account_b.clone(),
                    amount: -1_000,
                },
            ],
        }),
    };
    let parsed = parsed_envelope(&envelope)?;
    anyhow::ensure!(parsed.durable, "API envelopes must be durable");
    anyhow::ensure!(
        repo.enqueue_command(&envelope).await?,
        "outbox insert failed"
    );
    anyhow::ensure!(
        !repo.enqueue_command(&envelope).await?,
        "duplicate outbox insert should be idempotent"
    );
    anyhow::ensure!(
        repo.pending_outbox(100)
            .await?
            .iter()
            .any(|record| record.command_id == envelope.command_id),
        "outbox record should be pending"
    );
    repo.mark_outbox_sent(envelope.command_id).await?;
    anyhow::ensure!(
        !repo
            .pending_outbox(100)
            .await?
            .iter()
            .any(|record| record.command_id == envelope.command_id),
        "sent outbox record should not be pending"
    );

    let first = repo.execute_command(&parsed).await?;
    anyhow::ensure!(
        !first.replayed,
        "first execution should not be a receipt replay"
    );
    let second = repo.execute_command(&parsed).await?;
    anyhow::ensure!(
        second.replayed,
        "duplicate execution should use its receipt"
    );
    let transaction_count: i64 =
        sqlx::query("SELECT COUNT(*) AS count FROM transactions WHERE idempotency_key = $1")
            .bind(&idempotency_key)
            .fetch_one(&pool)
            .await?
            .get("count");
    anyhow::ensure!(
        transaction_count == 1,
        "receipt replay duplicated a transaction"
    );

    let bad_key = format!("failsafe:bad:{run_id}");
    let bad_envelope = CommandEnvelope {
        command_id: Uuid::now_v7(),
        command: LedgerCommand::PostTransaction(PostTransactionCmd {
            idempotency_key: bad_key.clone(),
            currency: "ZZZ".into(),
            description: String::new(),
            metadata: serde_json::json!({}),
            expires_at: None,
            entries: vec![
                EntryInput {
                    account_code: account_a.clone(),
                    amount: -100,
                },
                EntryInput {
                    account_code: account_b.clone(),
                    amount: 50,
                },
            ],
        }),
    };
    let bad_parsed = parsed_envelope(&bad_envelope)?;
    let error = repo
        .execute_command(&bad_parsed)
        .await
        .expect_err("unbalanced command should fail");
    anyhow::ensure!(
        error.is_permanent(),
        "unbalanced command should be permanent"
    );
    let receipt_status: String =
        sqlx::query("SELECT status FROM command_receipts WHERE command_id = $1")
            .bind(bad_envelope.command_id)
            .fetch_one(&pool)
            .await?
            .get("status");
    anyhow::ensure!(
        receipt_status == "failed_permanent",
        "permanent failure receipt should be stored"
    );
    let bad_transaction_count: i64 =
        sqlx::query("SELECT COUNT(*) AS count FROM transactions WHERE idempotency_key = $1")
            .bind(&bad_key)
            .fetch_one(&pool)
            .await?
            .get("count");
    anyhow::ensure!(
        bad_transaction_count == 0,
        "failed command wrote a transaction"
    );

    let missing_account = format!("failsafe:missing:{run_id}");
    let retry_key = format!("failsafe:retry:{run_id}");
    let retry_envelope = CommandEnvelope {
        command_id: Uuid::now_v7(),
        command: LedgerCommand::PostTransaction(PostTransactionCmd {
            idempotency_key: retry_key.clone(),
            currency: "ZZZ".into(),
            description: String::new(),
            metadata: serde_json::json!({}),
            expires_at: None,
            entries: vec![
                EntryInput {
                    account_code: account_a.clone(),
                    amount: 100,
                },
                EntryInput {
                    account_code: missing_account.clone(),
                    amount: -100,
                },
            ],
        }),
    };
    let retry_parsed = parsed_envelope(&retry_envelope)?;
    let retry_error = repo
        .execute_command(&retry_parsed)
        .await
        .expect_err("missing account should fail permanently");
    anyhow::ensure!(retry_error.is_permanent(), "missing account should be permanent");
    repo.create_account(&CreateAccountCmd {
        code: missing_account,
        currency: "ZZZ".into(),
        allow_negative: true,
    })
    .await?;
    let mut replay_parsed = retry_parsed.clone();
    replay_parsed.replay = true;
    repo.execute_command(&replay_parsed).await?;
    let duplicate = repo.execute_command(&retry_parsed).await?;
    anyhow::ensure!(duplicate.replayed, "successful receipt should deduplicate later deliveries");
    let retry_transaction_count: i64 =
        sqlx::query("SELECT COUNT(*) AS count FROM transactions WHERE idempotency_key = $1")
            .bind(&retry_key)
            .fetch_one(&pool)
            .await?
            .get("count");
    anyhow::ensure!(retry_transaction_count == 1, "replay should commit exactly one transaction");

    let attempt_id = Uuid::now_v7();
    let transient = LedgerError::Transient("test retry".into());
    anyhow::ensure!(
        repo.record_command_attempt(attempt_id, &transient).await? == 1,
        "first retry attempt should be one"
    );
    anyhow::ensure!(
        repo.record_command_attempt(attempt_id, &transient).await? == 2,
        "second retry attempt should be two"
    );
    repo.clear_command_attempt(attempt_id).await?;
    anyhow::ensure!(
        repo.command_attempt_count(attempt_id).await? == 0,
        "retry budget should reset"
    );

    sqlx::query("UPDATE accounts SET balance = balance + 1 WHERE code = $1")
        .bind(&account_a)
        .execute(&pool)
        .await?;
    let clean = reconciliation::check_once(&repo).await?;
    anyhow::ensure!(!clean, "drift should make reconciliation unclean");
    anyhow::ensure!(repo.writer_paused().await?, "drift should pause the writer");
    sqlx::query("UPDATE accounts SET balance = balance - 1 WHERE code = $1")
        .bind(&account_a)
        .execute(&pool)
        .await?;
    repo.resume_writer("test cleanup").await?;
    anyhow::ensure!(!repo.writer_paused().await?, "test cleanup should resume the writer");

    let unavailable_pool = PgPoolOptions::new()
        .acquire_timeout(Duration::from_millis(100))
        .connect_lazy("postgres://ledger:ledger@127.0.0.1:1/invalid")?;
    let unavailable_repo = LedgerRepository::new_unfenced(unavailable_pool);
    let unavailable_result = reconciliation::check_once(&unavailable_repo).await;
    anyhow::ensure!(unavailable_result.is_err(), "unavailable reconciliation should fail");

    let fenced = LedgerRepository::new_fenced(pool.clone(), Duration::from_secs(30));
    fenced.acquire_writer_leadership().await?;
    let fenced_account = format!("failsafe:fenced:{run_id}");
    let fenced_cmd = CreateAccountCmd {
        code: fenced_account,
        currency: "ZZZ".into(),
        allow_negative: true,
    };
    fenced.pause_writer("test pause").await?;
    let paused_result = fenced.create_account(&fenced_cmd).await;
    anyhow::ensure!(
        matches!(paused_result, Err(LedgerError::Transient(_))),
        "paused fenced writer must not commit"
    );
    fenced.resume_writer("test resume").await?;
    fenced.create_account(&fenced_cmd).await?;
    fenced.release_writer_leadership().await?;
    anyhow::ensure!(!repo.writer_paused().await?, "test resume should clear failsafe state");

    println!("outbox_idempotency=ok");
    println!("receipt_replay=ok");
    println!("permanent_receipt=ok");
    println!("permanent_replay=ok");
    println!("retry_attempts=ok");
    println!("reconciliation_pause=ok");
    println!("reconciliation_fail_closed=ok");
    Ok(())
}
