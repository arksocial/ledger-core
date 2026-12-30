use std::time::Duration;

use sqlx::postgres::PgPoolOptions;

use ledger_core::config::Config;
use ledger_core::db::LedgerRepository;
use ledger_core::domain::{
    CreateAccountCmd, PostFxTransactionCmd, RevalueFxTransactionCmd,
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
    let clearing_prefix = format!("fx:fxreval:{short_id}");

    for (code, currency) in [(&fx_from, "USD"), (&fx_to, "IDR"), (&pnl, "IDR")] {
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

    println!("r1={} r2={} r3={}", r1.transaction_id, r2.transaction_id, r3.transaction_id);
    println!("incremental_revaluation=ok");
    println!("revaluation_round_trip=ok");
    println!("idempotent_replay=ok");
    Ok(())
}
