use std::time::Duration;

use sqlx::postgres::PgPoolOptions;

use ledger_core::commands::{self, CommandEnvelope};
use ledger_core::config::Config;
use ledger_core::db::LedgerRepository;
use ledger_core::domain::{
    CreateAccountCmd, EntryInput, LedgerCommand, PostFxTransactionCmd, PostTransactionCmd,
    RevalueFxTransactionCmd, ReverseTransactionCmd,
};
use ledger_core::error::LedgerError;

async fn insert_legacy_fx(
    pool: &sqlx::PgPool,
    transaction_id: uuid::Uuid,
    idempotency_key: &str,
    metadata: serde_json::Value,
    account_a: &str,
    account_b: &str,
) -> anyhow::Result<()> {
    let balance_a: i64 = sqlx::query_scalar("SELECT balance FROM accounts WHERE code = $1")
        .bind(account_a)
        .fetch_one(pool)
        .await?;
    let balance_b: i64 = sqlx::query_scalar("SELECT balance FROM accounts WHERE code = $1")
        .bind(account_b)
        .fetch_one(pool)
        .await?;
    let mut tx = pool.begin().await?;
    sqlx::query(
        "INSERT INTO transactions (id, idempotency_key, description, metadata) VALUES ($1, $2, $3, $4)",
    )
    .bind(transaction_id)
    .bind(idempotency_key)
    .bind("legacy transaction with unproven FX metadata")
    .bind(metadata)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO entries (transaction_id, account_id, currency, amount, balance_after) SELECT $1, id, 'IDR', 1, $3 FROM accounts WHERE code = $2",
    )
    .bind(transaction_id)
    .bind(account_a)
    .bind(balance_a + 1)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO entries (transaction_id, account_id, currency, amount, balance_after) SELECT $1, id, 'IDR', -1, $3 FROM accounts WHERE code = $2",
    )
    .bind(transaction_id)
    .bind(account_b)
    .bind(balance_b - 1)
    .execute(&mut *tx)
    .await?;
    sqlx::query("UPDATE accounts SET balance = balance + 1, version = version + 1 WHERE code = $1")
        .bind(account_a)
        .execute(&mut *tx)
        .await?;
    sqlx::query("UPDATE accounts SET balance = balance - 1, version = version + 1 WHERE code = $1")
        .bind(account_b)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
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
    let fx_from = format!("user:fxreval:from:{short_id}");
    let fx_to = format!("user:fxreval:to:{short_id}");
    let pnl = format!("user:fxreval:pnl:{short_id}");
    let spoof_a = format!("user:fxreval:spoof_a:{short_id}");
    let spoof_b = format!("user:fxreval:spoof_b:{short_id}");
    let clearing_prefix = format!("fx:fxreval:{short_id}");

    for (code, currency) in [
        (&fx_from, "USD"),
        (&fx_to, "IDR"),
        (&pnl, "IDR"),
        (&spoof_a, "IDR"),
        (&spoof_b, "IDR"),
    ] {
        repo.create_account(&CreateAccountCmd {
            code: code.clone(),
            currency: currency.into(),
            allow_negative: true,
        })
        .await?;
    }

    let fx = repo
        .post_fx_transaction(&PostFxTransactionCmd {
            idempotency_key: format!("fxreval:fx:{short_id}"),
            from_account_code: fx_from.clone(),
            from_currency: "USD".into(),
            from_amount: 1000,
            to_account_code: fx_to.clone(),
            to_currency: "IDR".into(),
            to_amount: 16_000_000,
            exchange_rate: "16000.00".into(),
            fee_amount: 0,
            fee_account_code: None,
            clearing_prefix: clearing_prefix.clone(),
            description: "FX revaluation basis test".into(),
            metadata: serde_json::json!({}),
        })
        .await?;

    let spoof = repo
        .post_transaction(&PostTransactionCmd {
            idempotency_key: format!("fxreval:spoof:{short_id}"),
            currency: "IDR".into(),
            description: "ordinary transaction with forged revaluation metadata".into(),
            metadata: serde_json::json!({
                "revaluation": {
                    "original_transaction_id": fx.transaction_id,
                    "old_rate": "16000.00",
                    "new_rate": "16000.001",
                    "delta": 1
                }
            }),
            expires_at: None,
            entries: vec![
                EntryInput {
                    account_code: spoof_a.clone(),
                    amount: 1,
                },
                EntryInput {
                    account_code: spoof_b.clone(),
                    amount: -1,
                },
            ],
        })
        .await?;
    let spoof_registered: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM fx_revaluation_corrections WHERE correction_transaction_id = $1)",
    )
    .bind(spoof.transaction_id)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(
        !spoof_registered,
        "forged metadata must not create an FX correction registry row"
    );

    let forged_original = repo
        .post_transaction(&PostTransactionCmd {
            idempotency_key: format!("fxreval:forged-original:{short_id}"),
            currency: "IDR".into(),
            description: "ordinary transaction with forged original FX metadata".into(),
            metadata: serde_json::json!({ "fx": { "from_amount": 1000 } }),
            expires_at: None,
            entries: vec![
                EntryInput {
                    account_code: spoof_a.clone(),
                    amount: 1,
                },
                EntryInput {
                    account_code: spoof_b.clone(),
                    amount: -1,
                },
            ],
        })
        .await;
    anyhow::ensure!(
        matches!(forged_original, Err(LedgerError::Validation(_))),
        "ordinary transactions must not accept original FX metadata"
    );

    let revalue = |key: String, new_rate: &str| RevalueFxTransactionCmd {
        idempotency_key: key,
        transaction_id: fx.transaction_id,
        new_rate: new_rate.into(),
        pnl_account_code: pnl.clone(),
        description: String::new(),
        metadata: serde_json::json!({}),
    };

    async fn balance(pool: &sqlx::PgPool, code: &str) -> anyhow::Result<i64> {
        Ok(sqlx::query_scalar("SELECT balance FROM accounts WHERE code = $1")
            .bind(code)
            .fetch_one(pool)
            .await?)
    }

    let legacy_id = uuid::Uuid::now_v7();
    let legacy_key = format!("fxreval:legacy-forged-original:{short_id}");
    let legacy_clearing = format!("{clearing_prefix}:IDR");
    let legacy_metadata = serde_json::json!({
        "fx": {
            "provenance": "post_fx_transaction",
            "from_amount": 1000,
            "to_amount": 16_000_000,
            "exchange_rate": "16000.00",
            "to_currency": "IDR",
            "to_account_code": fx_to.clone(),
            "to_clearing_code": legacy_clearing
        }
    });
    insert_legacy_fx(
        &pool,
        legacy_id,
        &legacy_key,
        legacy_metadata.clone(),
        &spoof_a,
        &spoof_b,
    )
    .await?;

    let legacy_revalue_key = format!("fxreval:legacy-forged-revalue:{short_id}");
    let legacy_error = repo
        .revalue_fx_transaction(&RevalueFxTransactionCmd {
            idempotency_key: legacy_revalue_key.clone(),
            transaction_id: legacy_id,
            new_rate: "16100.00".into(),
            pnl_account_code: pnl.clone(),
            description: String::new(),
            metadata: serde_json::json!({}),
        })
        .await
        .expect_err("unproven legacy FX metadata must fail closed");
    anyhow::ensure!(
        matches!(legacy_error, LedgerError::FxProvenanceRequired(id) if id == legacy_id),
        "unexpected legacy provenance error: {legacy_error}"
    );
    let legacy_review: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM fx_transaction_provenance_review WHERE transaction_id = $1)",
    )
    .bind(legacy_id)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(legacy_review, "unproven legacy FX must be recorded for review");
    let legacy_corrections: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM fx_revaluation_corrections WHERE original_transaction_id = $1",
    )
    .bind(legacy_id)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(legacy_corrections == 0, "forged legacy FX must not be registered");
    let legacy_revalue_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM transactions WHERE idempotency_key = $1",
    )
    .bind(&legacy_revalue_key)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(legacy_revalue_count == 0, "failed provenance check must not post");

    let queued_legacy_id = uuid::Uuid::now_v7();
    let queued_legacy_key = format!("fxreval:legacy-forged-original-queued:{short_id}");
    insert_legacy_fx(
        &pool,
        queued_legacy_id,
        &queued_legacy_key,
        legacy_metadata,
        &spoof_a,
        &spoof_b,
    )
    .await?;
    let queued_revalue_key = format!("fxreval:legacy-forged-revalue-queued:{short_id}");
    let queued_envelope = CommandEnvelope::new(LedgerCommand::RevalueFxTransaction(
        RevalueFxTransactionCmd {
            idempotency_key: queued_revalue_key.clone(),
            transaction_id: queued_legacy_id,
            new_rate: "16100.00".into(),
            pnl_account_code: pnl.clone(),
            description: String::new(),
            metadata: serde_json::json!({}),
        },
    ));
    let queued_parsed = commands::parse_command(&serde_json::to_vec(&queued_envelope)?)?;
    let queued_error = repo
        .execute_command(&queued_parsed)
        .await
        .expect_err("queued unproven legacy FX metadata must fail closed");
    anyhow::ensure!(
        matches!(queued_error, LedgerError::FxProvenanceRequired(id) if id == queued_legacy_id),
        "unexpected queued legacy provenance error: {queued_error}"
    );
    let queued_review: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM fx_transaction_provenance_review WHERE transaction_id = $1)",
    )
    .bind(queued_legacy_id)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(queued_review, "queued rejection must retain its review row");
    let queued_receipt: String = sqlx::query_scalar(
        "SELECT status FROM command_receipts WHERE command_id = $1",
    )
    .bind(queued_envelope.command_id)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(
        queued_receipt == "failed_permanent",
        "queued provenance rejection must commit a permanent receipt"
    );
    let queued_correction_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM fx_revaluation_corrections WHERE original_transaction_id = $1",
    )
    .bind(queued_legacy_id)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(
        queued_correction_count == 0,
        "queued forged legacy FX must not be registered"
    );
    println!("queued_forged_legacy_review=ok");

    let r1_cmd = revalue(format!("fxreval:r1:{short_id}"), "16100.00");
    let r1 = repo.revalue_fx_transaction(&r1_cmd).await?;
    anyhow::ensure!(
        balance(&pool, &fx_to).await? == 16_100_000,
        "after revalue to 16100 expected fx_to=16100000"
    );

    let r2_cmd = revalue(format!("fxreval:r2:{short_id}"), "16200.00");
    let r2 = repo.revalue_fx_transaction(&r2_cmd).await?;
    anyhow::ensure!(
        balance(&pool, &fx_to).await? == 16_200_000,
        "after revalue to 16200 expected incremental delta +100000, fx_to=16200000"
    );

    let r2_replay = repo.revalue_fx_transaction(&r2_cmd).await?;
    anyhow::ensure!(r2_replay.replayed, "replay of r2 must be idempotent");
    anyhow::ensure!(
        r2_replay.transaction_id == r2.transaction_id,
        "replay of r2 must return the same correction transaction"
    );
    anyhow::ensure!(
        balance(&pool, &fx_to).await? == 16_200_000,
        "replay of r2 must not post twice"
    );

    let r3 = repo
        .revalue_fx_transaction(&revalue(format!("fxreval:r3:{short_id}"), "16000.00"))
        .await?;
    anyhow::ensure!(
        balance(&pool, &fx_to).await? == 16_000_000,
        "after revalue back to 16000 expected fx_to=16000000"
    );
    anyhow::ensure!(
        balance(&pool, &pnl).await? == 0,
        "pnl must net to zero after revaluation round trip"
    );

    let clearing_idr = format!("{clearing_prefix}:IDR");
    anyhow::ensure!(
        balance(&pool, &clearing_idr).await? == -16_000_000,
        "clearing IDR must return to its original balance"
    );

    let correction_reversal = repo
        .reverse_transaction(&ReverseTransactionCmd {
            idempotency_key: format!("fxreval:reverse-correction:{short_id}"),
            transaction_id: r1.transaction_id,
            description: String::new(),
            metadata: serde_json::json!({}),
        })
        .await?;
    anyhow::ensure!(
        !correction_reversal.replayed,
        "reversing a revaluation correction must post a reversal"
    );
    anyhow::ensure!(
        balance(&pool, &fx_to).await? == 15_900_000,
        "reversing r1 must remove its +100000 correction"
    );

    let correction_reversal_replay = repo
        .reverse_transaction(&ReverseTransactionCmd {
            idempotency_key: format!("fxreval:reverse-correction:{short_id}"),
            transaction_id: r1.transaction_id,
            description: String::new(),
            metadata: serde_json::json!({}),
        })
        .await?;
    anyhow::ensure!(correction_reversal_replay.replayed);
    anyhow::ensure!(
        correction_reversal_replay.transaction_id == correction_reversal.transaction_id
    );
    anyhow::ensure!(balance(&pool, &fx_to).await? == 15_900_000);

    let r4 = repo
        .revalue_fx_transaction(&revalue(format!("fxreval:r4:{short_id}"), "16100.00"))
        .await?;
    anyhow::ensure!(
        balance(&pool, &fx_to).await? == 16_100_000,
        "derived basis after reversing r1 must produce the correct r4 delta"
    );

    let reversal_of_reversal = repo
        .reverse_transaction(&ReverseTransactionCmd {
            idempotency_key: format!("fxreval:reverse-reversal:{short_id}"),
            transaction_id: correction_reversal.transaction_id,
            description: String::new(),
            metadata: serde_json::json!({}),
        })
        .await?;
    anyhow::ensure!(!reversal_of_reversal.replayed);
    anyhow::ensure!(
        balance(&pool, &fx_to).await? == 16_200_000,
        "reversing the r1 reversal must restore r1 and preserve r2"
    );

    let r5 = repo
        .revalue_fx_transaction(&revalue(format!("fxreval:r5:{short_id}"), "16300.00"))
        .await?;
    anyhow::ensure!(
        balance(&pool, &fx_to).await? == 16_300_000,
        "revaluation after reversal-of-reversal must use the restored basis"
    );

    let reverse_a = ReverseTransactionCmd {
        idempotency_key: format!("fxreval:concurrent-reverse-a:{short_id}"),
        transaction_id: r5.transaction_id,
        description: String::new(),
        metadata: serde_json::json!({}),
    };
    let reverse_b = ReverseTransactionCmd {
        idempotency_key: format!("fxreval:concurrent-reverse-b:{short_id}"),
        transaction_id: r5.transaction_id,
        description: String::new(),
        metadata: serde_json::json!({}),
    };
    let (reverse_a_result, reverse_b_result) = tokio::join!(
        repo.reverse_transaction(&reverse_a),
        repo.reverse_transaction(&reverse_b)
    );
    let reverse_a_result = reverse_a_result?;
    let reverse_b_result = reverse_b_result?;
    anyhow::ensure!(
        reverse_a_result.replayed != reverse_b_result.replayed,
        "concurrent reversals must produce one posting and one replay"
    );
    anyhow::ensure!(
        reverse_a_result.transaction_id == reverse_b_result.transaction_id,
        "concurrent reversals must return the same reversal transaction"
    );
    anyhow::ensure!(
        balance(&pool, &fx_to).await? == 16_200_000,
        "concurrent correction reversal must only negate the correction once"
    );

    let usd_peer = format!("user:fxreval:peer:{short_id}");
    repo.create_account(&CreateAccountCmd {
        code: usd_peer.clone(),
        currency: "USD".into(),
        allow_negative: true,
    })
    .await?;
    let regular = repo
        .post_transaction(&PostTransactionCmd {
            idempotency_key: format!("fxreval:regular:{short_id}"),
            currency: "USD".into(),
            description: "regular reversal sanity".into(),
            metadata: serde_json::json!({}),
            expires_at: None,
            entries: vec![
                EntryInput {
                    account_code: fx_from.clone(),
                    amount: -100,
                },
                EntryInput {
                    account_code: usd_peer.clone(),
                    amount: 100,
                },
            ],
        })
        .await?;
    let regular_reversal = repo
        .reverse_transaction(&ReverseTransactionCmd {
            idempotency_key: format!("fxreval:reverse-regular:{short_id}"),
            transaction_id: regular.transaction_id,
            description: String::new(),
            metadata: serde_json::json!({}),
        })
        .await?;
    anyhow::ensure!(
        !regular_reversal.replayed,
        "regular transaction reversal must still succeed"
    );
    let spoof_reversal = repo
        .reverse_transaction(&ReverseTransactionCmd {
            idempotency_key: format!("fxreval:reverse-spoof:{short_id}"),
            transaction_id: spoof.transaction_id,
            description: String::new(),
            metadata: serde_json::json!({}),
        })
        .await?;
    anyhow::ensure!(
        !spoof_reversal.replayed,
        "forged metadata must not make an ordinary transaction an FX correction"
    );

    println!(
        "r1={} r2={} r3={} r4={} r5={}",
        r1.transaction_id,
        r2.transaction_id,
        r3.transaction_id,
        r4.transaction_id,
        r5.transaction_id
    );
    println!("incremental_revaluation=ok");
    println!("revaluation_round_trip=ok");
    println!("idempotent_replay=ok");
    println!("correction_reversal_and_replay=ok");
    println!("derived_basis_after_correction_reversal=ok");
    println!("reversal_of_reversal_restores_basis=ok");
    println!("concurrent_correction_reversal_replay=ok");
    println!("forged_metadata_ignored=ok");
    println!("regular_reversal_still_works=ok");
    Ok(())
}
