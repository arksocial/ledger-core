use std::borrow::Cow;
use std::path::Path;
use std::time::Duration;

use sqlx::postgres::PgPoolOptions;
use uuid::Uuid;

use ledger_core::commands::{self, CommandEnvelope, CommandOutcome};
use ledger_core::db::LedgerRepository;
use ledger_core::domain::{
    CreateAccountCmd, EntryInput, LedgerCommand, PostFxTransactionCmd, PostTransactionCmd,
    PostedTransaction, RevalueFxTransactionCmd,
};

async fn post_legacy_correction(
    repo: &LedgerRepository,
    fx_id: Uuid,
    accounts: (&str, &str, &str),
    key: String,
    old_rate: &str,
    new_rate: &str,
    delta: i64,
) -> anyhow::Result<PostedTransaction> {
    let (to, pnl, clearing) = accounts;
    Ok(repo
        .post_transaction(&PostTransactionCmd {
            idempotency_key: key,
            currency: "IDR".into(),
            description: "legacy FX revaluation correction".into(),
            metadata: serde_json::json!({
                "revaluation": {
                    "original_transaction_id": fx_id,
                    "old_rate": old_rate,
                    "new_rate": new_rate,
                    "delta": delta
                }
            }),
            expires_at: None,
            entries: vec![
                EntryInput {
                    account_code: to.into(),
                    amount: delta,
                },
                EntryInput {
                    account_code: pnl.into(),
                    amount: delta,
                },
                EntryInput {
                    account_code: clearing.into(),
                    amount: -2 * delta,
                },
            ],
        })
        .await?)
}

fn revalue_envelope(key: String, fx_id: Uuid, new_rate: &str, pnl: &str) -> CommandEnvelope {
    CommandEnvelope {
        command_id: Uuid::now_v7(),
        command: LedgerCommand::RevalueFxTransaction(RevalueFxTransactionCmd {
            idempotency_key: key,
            transaction_id: fx_id,
            new_rate: new_rate.into(),
            pnl_account_code: pnl.into(),
            description: String::new(),
            metadata: serde_json::json!({}),
        }),
    }
}

async fn record_receipt(
    repo: &LedgerRepository,
    pool: &sqlx::PgPool,
    envelope: &CommandEnvelope,
    correction: &PostedTransaction,
    replayed: bool,
) -> anyhow::Result<()> {
    let parsed = commands::parse_command(&serde_json::to_vec(envelope)?)?;
    repo.enqueue_command(envelope).await?;
    let result = serde_json::to_value(CommandOutcome::Posted(PostedTransaction {
        transaction_id: correction.transaction_id,
        idempotency_key: correction.idempotency_key.clone(),
        entry_count: correction.entry_count,
        replayed,
    }))?;
    sqlx::query(
        r#"
        INSERT INTO command_receipts (command_id, command_type, payload_hash, status, result)
        VALUES ($1, $2, $3, 'succeeded', $4)
        "#,
    )
    .bind(envelope.command_id)
    .bind(commands::command_type(&envelope.command))
    .bind(parsed.payload_hash)
    .bind(result)
    .execute(pool)
    .await?;
    repo.mark_outbox_sent(envelope.command_id).await?;
    let pending: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM command_outbox WHERE command_id = $1 AND status = 'pending')",
    )
    .bind(envelope.command_id)
    .fetch_one(pool)
    .await?;
    anyhow::ensure!(!pending, "legacy receipt fixture left a pending outbox row");
    Ok(())
}

async fn registered(pool: &sqlx::PgPool, transaction_id: Uuid) -> anyhow::Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM fx_revaluation_corrections WHERE correction_transaction_id = $1)",
    )
    .bind(transaction_id)
    .fetch_one(pool)
    .await?)
}

async fn verified(pool: &sqlx::PgPool, transaction_id: Uuid) -> anyhow::Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT provenance_verified FROM fx_revaluation_corrections WHERE correction_transaction_id = $1",
    )
    .bind(transaction_id)
    .fetch_one(pool)
    .await?)
}

async fn review_requested(pool: &sqlx::PgPool, transaction_id: Uuid) -> anyhow::Result<bool> {
    Ok(sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM fx_revaluation_correction_review WHERE correction_transaction_id = $1)",
    )
    .bind(transaction_id)
    .fetch_one(pool)
    .await?)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    let config = ledger_core::config::Config::from_env();
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .acquire_timeout(Duration::from_secs(5))
        .connect(&config.database_url)
        .await?;
    let repo = LedgerRepository::new_unfenced(pool.clone());
    let mut legacy_migrator = sqlx::migrate::Migrator::new(Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/migrations"
    )))
    .await?;
    let legacy_migrations = legacy_migrator
        .migrations
        .iter()
        .filter(|migration| migration.version < 15)
        .cloned()
        .collect::<Vec<_>>();
    legacy_migrator.migrations = Cow::Owned(legacy_migrations);
    legacy_migrator.run(&pool).await?;

    let run_id = Uuid::now_v7().simple().to_string();
    let short_id = &run_id[run_id.len() - 8..];
    let from = format!("fxlegacy:from:{short_id}");
    let to = format!("fxlegacy:to:{short_id}");
    let pnl = format!("fxlegacy:pnl:{short_id}");
    for (code, currency) in [(&from, "USD"), (&to, "IDR"), (&pnl, "IDR")] {
        repo.create_account(&CreateAccountCmd {
            code: code.clone(),
            currency: currency.into(),
            allow_negative: true,
        })
        .await?;
    }
    let clearing_prefix = format!("fx:fxlegacy:{short_id}");
    let fx_cmd = PostFxTransactionCmd {
        idempotency_key: format!("fxlegacy:fx:{short_id}"),
        from_account_code: from,
        from_currency: "USD".into(),
        from_amount: 1000,
        to_account_code: to.clone(),
        to_currency: "IDR".into(),
        to_amount: 16_000_000,
        exchange_rate: "16000.00".into(),
        fee_amount: 0,
        fee_account_code: None,
        clearing_prefix: clearing_prefix.clone(),
        description: String::new(),
        metadata: serde_json::json!({}),
    };
    let fx_envelope = CommandEnvelope {
        command_id: Uuid::now_v7(),
        command: LedgerCommand::PostFxTransaction(fx_cmd.clone()),
    };
    let fx = repo.post_fx_transaction(&fx_cmd).await?;
    record_receipt(&repo, &pool, &fx_envelope, &fx, false).await?;
    let clearing = format!("{clearing_prefix}:IDR");

    let valid = post_legacy_correction(
        &repo,
        fx.transaction_id,
        (&to, &pnl, &clearing),
        format!("fxlegacy:valid:{short_id}"),
        "16000.00",
        "16100.00",
        100_000,
    )
    .await?;
    record_receipt(
        &repo,
        &pool,
        &revalue_envelope(
            format!("fxlegacy:valid:{short_id}"),
            fx.transaction_id,
            "16100.00",
            &pnl,
        ),
        &valid,
        false,
    )
    .await?;

    let forged = post_legacy_correction(
        &repo,
        fx.transaction_id,
        (&to, &pnl, &clearing),
        format!("fxlegacy:forged:{short_id}"),
        "16100.00",
        "16200.00",
        100_000,
    )
    .await?;

    let replayed = post_legacy_correction(
        &repo,
        fx.transaction_id,
        (&to, &pnl, &clearing),
        format!("fxlegacy:replayed:{short_id}"),
        "16200.00",
        "16300.00",
        100_000,
    )
    .await?;
    record_receipt(
        &repo,
        &pool,
        &revalue_envelope(
            format!("fxlegacy:replayed:{short_id}"),
            fx.transaction_id,
            "16300.00",
            &pnl,
        ),
        &replayed,
        true,
    )
    .await?;

    let huge = "1000000000000000000000000000000000000000";
    let oversized = post_legacy_correction(
        &repo,
        fx.transaction_id,
        (&to, &pnl, &clearing),
        format!("fxlegacy:oversized:{short_id}"),
        &format!("{huge}.0000"),
        &format!("{huge}.0010"),
        1,
    )
    .await?;
    record_receipt(
        &repo,
        &pool,
        &revalue_envelope(
            format!("fxlegacy:oversized:{short_id}"),
            fx.transaction_id,
            &format!("{huge}.0010"),
            &pnl,
        ),
        &oversized,
        false,
    )
    .await?;

    let mut correction_migrator = sqlx::migrate::Migrator::new(Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/migrations"
    )))
    .await?;
    let correction_migrations = correction_migrator
        .migrations
        .iter()
        .filter(|migration| migration.version < 16)
        .cloned()
        .collect::<Vec<_>>();
    correction_migrator.migrations = Cow::Owned(correction_migrations);
    correction_migrator.run(&pool).await?;
    sqlx::query(
        "INSERT INTO fx_revaluation_corrections (correction_transaction_id, original_transaction_id, old_rate, new_rate, delta) VALUES ($1, $2, '16100.00', '16200.00', 100000)",
    )
    .bind(forged.transaction_id)
    .bind(fx.transaction_id)
    .execute(&pool)
    .await?;

    repo.run_migrations().await?;

    anyhow::ensure!(registered(&pool, valid.transaction_id).await?);
    anyhow::ensure!(verified(&pool, valid.transaction_id).await?);
    anyhow::ensure!(registered(&pool, forged.transaction_id).await?);
    anyhow::ensure!(!verified(&pool, forged.transaction_id).await?);
    anyhow::ensure!(!registered(&pool, replayed.transaction_id).await?);
    anyhow::ensure!(!registered(&pool, oversized.transaction_id).await?);
    anyhow::ensure!(!review_requested(&pool, valid.transaction_id).await?);
    anyhow::ensure!(review_requested(&pool, forged.transaction_id).await?);
    anyhow::ensure!(review_requested(&pool, replayed.transaction_id).await?);
    let registered_count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM fx_revaluation_corrections WHERE original_transaction_id = $1",
    )
    .bind(fx.transaction_id)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(
        registered_count == 2,
        "unexpected registry count {registered_count}"
    );

    let next = repo
        .revalue_fx_transaction(&RevalueFxTransactionCmd {
            idempotency_key: format!("fxlegacy:next:{short_id}"),
            transaction_id: fx.transaction_id,
            new_rate: "16200.00".into(),
            pnl_account_code: pnl,
            description: String::new(),
            metadata: serde_json::json!({}),
        })
        .await?;
    let metadata: serde_json::Value =
        sqlx::query_scalar("SELECT metadata FROM transactions WHERE id = $1")
            .bind(next.transaction_id)
            .fetch_one(&pool)
            .await?;
    let revaluation = metadata.get("revaluation").unwrap();
    anyhow::ensure!(revaluation.get("old_rate").unwrap().as_str().unwrap() == "16100.00");
    anyhow::ensure!(revaluation.get("delta").unwrap().as_i64().unwrap() == 100_000);
    anyhow::ensure!(registered(&pool, next.transaction_id).await?);

    println!("legacy_provenance_backfill=ok valid_verified=true forged_unverified=true replayed_registered=false oversized_registered=false");
    println!("legacy_provenance_review=ok forged_review=true replayed_review=true");
    println!("post_backfill_basis=16100.00 delta=100000");
    Ok(())
}
