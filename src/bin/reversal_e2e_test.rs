use std::time::Duration;

use sqlx::postgres::PgPoolOptions;

use ledger_core::config::Config;
use ledger_core::db::LedgerRepository;
use ledger_core::domain::{
    CreateAccountCmd, EntryInput, PostFxTransactionCmd, PostTransactionCmd,
    ReverseTransactionCmd,
};
use ledger_core::error::LedgerError;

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
    let a = format!("user:reversal:a:{short_id}");
    let b = format!("user:reversal:b:{short_id}");
    let fx_from = format!("user:reversal:fx_from:{short_id}");
    let fx_to = format!("user:reversal:fx_to:{short_id}");
    let clearing_prefix = format!("fx:reversal:{short_id}");

    for (code, currency) in [
        (&a, "USD"),
        (&b, "USD"),
        (&fx_from, "USD"),
        (&fx_to, "IDR"),
    ] {
        repo.create_account(&CreateAccountCmd {
            code: code.clone(),
            currency: currency.into(),
            allow_negative: true,
        })
        .await?;
    }

    let regular = repo
        .post_transaction(&PostTransactionCmd {
            idempotency_key: format!("reversal:regular:{short_id}"),
            currency: "USD".into(),
            description: "regular reversal smoke".into(),
            metadata: serde_json::json!({}),
            expires_at: None,
            entries: vec![
                EntryInput {
                    account_code: a.clone(),
                    amount: -1000,
                },
                EntryInput {
                    account_code: b.clone(),
                    amount: 1000,
                },
            ],
        })
        .await?;

    let regular_reversal = repo
        .reverse_transaction(&ReverseTransactionCmd {
            idempotency_key: format!("reversal:regular:reverse:{short_id}"),
            transaction_id: regular.transaction_id,
            description: String::new(),
            metadata: serde_json::json!({}),
        })
        .await?;

    let fx = repo
        .post_fx_transaction(&PostFxTransactionCmd {
            idempotency_key: format!("reversal:fx:{short_id}"),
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
            description: "FX reversal smoke".into(),
            metadata: serde_json::json!({}),
        })
        .await?;

    let fx_reversal = repo
        .reverse_transaction(&ReverseTransactionCmd {
            idempotency_key: format!("reversal:fx:reverse:{short_id}"),
            transaction_id: fx.transaction_id,
            description: String::new(),
            metadata: serde_json::json!({}),
        })
        .await?;

    let duplicate = repo
        .reverse_transaction(&ReverseTransactionCmd {
            idempotency_key: format!("reversal:fx:reverse:duplicate:{short_id}"),
            transaction_id: fx.transaction_id,
            description: String::new(),
            metadata: serde_json::json!({}),
        })
        .await?;

    async fn balance(pool: &sqlx::PgPool, code: &str) -> anyhow::Result<i64> {
        Ok(sqlx::query_scalar("SELECT balance FROM accounts WHERE code = $1")
            .bind(code)
            .fetch_one(pool)
            .await?)
    }

    let clearing_usd = format!("{clearing_prefix}:USD");
    let clearing_idr = format!("{clearing_prefix}:IDR");
    for code in [
        a.as_str(),
        b.as_str(),
        fx_from.as_str(),
        fx_to.as_str(),
        clearing_usd.as_str(),
        clearing_idr.as_str(),
    ] {
        anyhow::ensure!(balance(&pool, code).await? == 0, "nonzero balance: {code}");
    }

    anyhow::ensure!(duplicate.replayed);
    anyhow::ensure!(duplicate.transaction_id == fx_reversal.transaction_id);

    let legacy_original = repo
        .post_transaction(&PostTransactionCmd {
            idempotency_key: format!("reversal:legacy-original:{short_id}"),
            currency: "USD".into(),
            description: String::new(),
            metadata: serde_json::json!({}),
            expires_at: None,
            entries: vec![
                EntryInput {
                    account_code: a.clone(),
                    amount: 1,
                },
                EntryInput {
                    account_code: b.clone(),
                    amount: -1,
                },
            ],
        })
        .await?;
    let legacy_candidate = repo
        .post_transaction(&PostTransactionCmd {
            idempotency_key: format!("reversal:legacy-candidate:{short_id}"),
            currency: "USD".into(),
            description: String::new(),
            metadata: serde_json::json!({}),
            expires_at: None,
            entries: vec![
                EntryInput {
                    account_code: a.clone(),
                    amount: -1,
                },
                EntryInput {
                    account_code: b.clone(),
                    amount: 1,
                },
            ],
        })
        .await?;
    sqlx::query(
        "INSERT INTO transaction_reversals (original_transaction_id, reversal_transaction_id) VALUES ($1, $2)",
    )
    .bind(legacy_original.transaction_id)
    .bind(legacy_candidate.transaction_id)
    .execute(&pool)
    .await?;
    let legacy_reverse_key = format!("reversal:legacy-unverified-reverse:{short_id}");
    let legacy_error = repo
        .reverse_transaction(&ReverseTransactionCmd {
            idempotency_key: legacy_reverse_key.clone(),
            transaction_id: legacy_original.transaction_id,
            description: String::new(),
            metadata: serde_json::json!({}),
        })
        .await
        .expect_err("unverified legacy reversal must fail closed");
    anyhow::ensure!(
        matches!(
            legacy_error,
            LedgerError::ReversalProvenanceRequired {
                original_transaction_id,
                reversal_transaction_id,
            } if original_transaction_id == legacy_original.transaction_id
                && reversal_transaction_id == legacy_candidate.transaction_id
        ),
        "unexpected legacy reversal error: {legacy_error}"
    );
    let legacy_review: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM transaction_reversal_review WHERE original_transaction_id = $1)",
    )
    .bind(legacy_original.transaction_id)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(legacy_review, "unverified reversal must be recorded for review");
    let legacy_reverse_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM transactions WHERE idempotency_key = $1",
    )
    .bind(&legacy_reverse_key)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(legacy_reverse_count == 0, "unverified reversal must not post");

    println!("regular_reversal={}", regular_reversal.transaction_id);
    println!("fx_reversal={}", fx_reversal.transaction_id);
    println!("duplicate_replay=ok");
    println!("all_balances_restored=ok");
    Ok(())
}
