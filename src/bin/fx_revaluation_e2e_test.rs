use std::time::Duration;

use sqlx::postgres::PgPoolOptions;

use ledger_core::config::Config;
use ledger_core::db::LedgerRepository;
use ledger_core::domain::{
    CreateAccountCmd, EntryInput, PostFxTransactionCmd, PostTransactionCmd,
    RevalueFxTransactionCmd, ReverseTransactionCmd,
};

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
