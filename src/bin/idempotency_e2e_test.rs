use std::time::Duration;

use sqlx::{postgres::PgPoolOptions, PgPool, Row};
use uuid::Uuid;

use ledger_core::config::Config;
use ledger_core::db::LedgerRepository;
use ledger_core::domain::{
    CreateAccountCmd, EntryInput, HoldFundsCmd, PostFxTransactionCmd, PostTransactionCmd,
    RevalueFxTransactionCmd, ReverseTransactionCmd,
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
    EntryInput { account_code, amount }
}

async fn transaction_count(pool: &PgPool, key: &str) -> anyhow::Result<i64> {
    Ok(sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE idempotency_key = $1")
        .bind(key)
        .fetch_one(pool)
        .await?)
}

async fn insert_legacy_transaction(
    pool: &PgPool,
    transaction_id: Uuid,
    key: &str,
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
        "INSERT INTO transactions (id, idempotency_key, description) VALUES ($1, $2, 'legacy transaction')",
    )
    .bind(transaction_id)
    .bind(key)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO entries (transaction_id, account_id, currency, amount, balance_after)
         SELECT $1, id, 'USD', 1, $3 FROM accounts WHERE code = $2",
    )
    .bind(transaction_id)
    .bind(account_a)
    .bind(balance_a + 1)
    .execute(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO entries (transaction_id, account_id, currency, amount, balance_after)
         SELECT $1, id, 'USD', -1, $3 FROM accounts WHERE code = $2",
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

    let run_id = Uuid::now_v7().simple().to_string();
    let short_id = &run_id[run_id.len() - 8..];
    let a = format!("idem:a:{short_id}");
    let b = format!("idem:b:{short_id}");
    let fx_from = format!("idem:fx_from:{short_id}");
    let fx_to = format!("idem:fx_to:{short_id}");
    let pnl = format!("idem:pnl:{short_id}");

    for code in [&a, &b, &fx_from] {
        repo.create_account(&CreateAccountCmd {
            code: code.clone(),
            currency: "USD".into(),
            allow_negative: true,
        })
        .await?;
    }
    for code in [&fx_to, &pnl] {
        repo.create_account(&CreateAccountCmd {
            code: code.clone(),
            currency: "IDR".into(),
            allow_negative: true,
        })
        .await?;
    }

    let original = repo
        .create_account(&CreateAccountCmd {
            code: a.clone(),
            currency: "USD".into(),
            allow_negative: true,
        })
        .await?;
    let duplicate = repo
        .create_account(&CreateAccountCmd {
            code: a.clone(),
            currency: "USD".into(),
            allow_negative: true,
        })
        .await?;
    anyhow::ensure!(original == duplicate, "identical account creation should replay");
    repo.create_account(&CreateAccountCmd {
        code: a.clone(),
        currency: "EUR".into(),
        allow_negative: true,
    })
    .await
    .expect_err("conflicting account currency must fail");
    repo.create_account(&CreateAccountCmd {
        code: a.clone(),
        currency: "USD".into(),
        allow_negative: false,
    })
    .await
    .expect_err("conflicting account flags must fail");
    let account = sqlx::query("SELECT currency, allow_negative FROM accounts WHERE id = $1")
        .bind(original)
        .fetch_one(&pool)
        .await?;
    let currency: String = account.get("currency");
    let allow_negative: bool = account.get("allow_negative");
    anyhow::ensure!(currency == "USD" && allow_negative, "account configuration changed");
    println!("account_configuration=ok");

    let fund = transaction(
        format!("idem:fund:{short_id}"),
        vec![entry(a.clone(), 1000), entry(b.clone(), -1000)],
    );
    let posted = repo.post_transaction(&fund).await?;
    let replayed = repo.post_transaction(&fund).await?;
    anyhow::ensure!(replayed.replayed, "identical transaction should replay");
    let mut changed = fund.clone();
    changed.entries[0].amount = -100;
    changed.entries[1].amount = 100;
    repo.post_transaction(&changed)
        .await
        .expect_err("changed transaction payload must fail");
    anyhow::ensure!(transaction_count(&pool, &fund.idempotency_key).await? == 1);
    let balance: i64 = sqlx::query_scalar("SELECT balance FROM accounts WHERE code = $1")
        .bind(&a)
        .fetch_one(&pool)
        .await?;
    anyhow::ensure!(balance == 1000, "conflicting transaction changed balance");
    println!("transaction_payload_binding=ok");

    let batch = transaction(
        format!("idem:batch:{short_id}"),
        vec![entry(a.clone(), -10), entry(b.clone(), 10)],
    );
    let first = repo
        .post_transactions_batch(std::slice::from_ref(&batch))
        .await?
        .into_iter()
        .next()
        .expect("batch result missing");
    anyhow::ensure!(first.is_ok(), "initial batch command should succeed");
    let mut changed_batch = batch.clone();
    changed_batch.entries[0].amount = -11;
    changed_batch.entries[1].amount = 11;
    let conflict = repo
        .post_transactions_batch(&[changed_batch])
        .await?
        .into_iter()
        .next()
        .expect("batch result missing");
    anyhow::ensure!(
        matches!(conflict, Err(LedgerError::Validation(_))),
        "batch payload conflict should be isolated"
    );
    anyhow::ensure!(transaction_count(&pool, &batch.idempotency_key).await? == 1);
    println!("batch_payload_binding=ok");

    let hold = HoldFundsCmd {
        idempotency_key: format!("idem:hold:{short_id}"),
        account_code: a.clone(),
        amount: 100,
    };
    repo.hold_funds(&hold).await?;
    let mut changed_hold = hold.clone();
    changed_hold.amount = 200;
    repo.hold_funds(&changed_hold)
        .await
        .expect_err("changed hold payload must fail");
    let held: i64 = sqlx::query_scalar("SELECT held_balance FROM accounts WHERE code = $1")
        .bind(&a)
        .fetch_one(&pool)
        .await?;
    anyhow::ensure!(held == 100, "conflicting hold changed held balance");
    println!("hold_payload_binding=ok");

    let clearing_prefix = format!("fx:idem:{short_id}");
    let fx = PostFxTransactionCmd {
        idempotency_key: format!("idem:fx:{short_id}"),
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
        description: String::new(),
        metadata: serde_json::json!({}),
    };
    let fx_posted = repo.post_fx_transaction(&fx).await?;
    let mut changed_fx = fx.clone();
    changed_fx.to_amount = 16_000_001;
    repo.post_fx_transaction(&changed_fx)
        .await
        .expect_err("changed FX payload must fail");
    anyhow::ensure!(transaction_count(&pool, &fx.idempotency_key).await? == 1);
    println!("fx_payload_binding=ok");

    let revaluation = RevalueFxTransactionCmd {
        idempotency_key: format!("idem:revalue:{short_id}"),
        transaction_id: fx_posted.transaction_id,
        new_rate: "16100.00".into(),
        pnl_account_code: pnl.clone(),
        description: String::new(),
        metadata: serde_json::json!({}),
    };
    repo.revalue_fx_transaction(&revaluation).await?;
    let mut changed_revaluation = revaluation.clone();
    changed_revaluation.new_rate = "16200.00".into();
    repo.revalue_fx_transaction(&changed_revaluation)
        .await
        .expect_err("changed revaluation payload must fail");
    anyhow::ensure!(transaction_count(&pool, &revaluation.idempotency_key).await? == 1);
    println!("revaluation_payload_binding=ok");

    let reversal = ReverseTransactionCmd {
        idempotency_key: format!("idem:reverse:{short_id}"),
        transaction_id: fx_posted.transaction_id,
        description: String::new(),
        metadata: serde_json::json!({}),
    };
    let reversed = repo.reverse_transaction(&reversal).await?;
    let mut changed_same_reversal = reversal.clone();
    changed_same_reversal.description = "changed payload".into();
    repo.reverse_transaction(&changed_same_reversal)
        .await
        .expect_err("changed payload for the same reversal key must fail");
    let mut changed_reversal = reversal.clone();
    changed_reversal.transaction_id = posted.transaction_id;
    repo.reverse_transaction(&changed_reversal)
        .await
        .expect_err("reused reversal key for another transaction must fail");
    anyhow::ensure!(transaction_count(&pool, &reversal.idempotency_key).await? == 1);
    let mut different_key = reversal.clone();
    different_key.idempotency_key = format!("idem:reverse-other:{short_id}");
    let existing = repo.reverse_transaction(&different_key).await?;
    anyhow::ensure!(
        existing.replayed && existing.transaction_id == reversed.transaction_id,
        "reversing the same original should return the existing reversal"
    );
    println!("reversal_payload_binding=ok");

    let concurrent_post = transaction(
        format!("idem:concurrent-post:{short_id}"),
        vec![entry(a.clone(), -10), entry(b.clone(), 10)],
    );
    let (first_post, second_post) = tokio::join!(
        repo.post_transaction(&concurrent_post),
        repo.post_transaction(&concurrent_post)
    );
    let first_post = first_post?;
    let second_post = second_post?;
    anyhow::ensure!(
        first_post.replayed != second_post.replayed,
        "concurrent duplicate posts must produce one posting and one replay"
    );
    anyhow::ensure!(
        first_post.transaction_id == second_post.transaction_id,
        "concurrent duplicate posts must return the same transaction"
    );
    anyhow::ensure!(
        transaction_count(&pool, &concurrent_post.idempotency_key).await? == 1,
        "concurrent duplicate posts must commit once"
    );
    println!("concurrent_post_replay=ok");

    let concurrent_original = repo
        .post_transaction(&transaction(
            format!("idem:concurrent-original:{short_id}"),
            vec![entry(a.clone(), 25), entry(b.clone(), -25)],
        ))
        .await?;
    let reverse_a = ReverseTransactionCmd {
        idempotency_key: format!("idem:concurrent-reverse-a:{short_id}"),
        transaction_id: concurrent_original.transaction_id,
        description: String::new(),
        metadata: serde_json::json!({}),
    };
    let reverse_b = ReverseTransactionCmd {
        idempotency_key: format!("idem:concurrent-reverse-b:{short_id}"),
        transaction_id: concurrent_original.transaction_id,
        description: String::new(),
        metadata: serde_json::json!({}),
    };
    let (first_reversal, second_reversal) = tokio::join!(
        repo.reverse_transaction(&reverse_a),
        repo.reverse_transaction(&reverse_b)
    );
    let first_reversal = first_reversal?;
    let second_reversal = second_reversal?;
    anyhow::ensure!(
        first_reversal.replayed != second_reversal.replayed,
        "concurrent ordinary reversals must produce one posting and one replay"
    );
    anyhow::ensure!(
        first_reversal.transaction_id == second_reversal.transaction_id,
        "concurrent ordinary reversals must return the same transaction"
    );
    let reversal_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM transaction_reversals WHERE original_transaction_id = $1",
    )
    .bind(concurrent_original.transaction_id)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(reversal_count == 1, "ordinary reversal must be committed once");
    println!("concurrent_reversal_replay=ok");

    let hold = HoldFundsCmd {
        idempotency_key: format!("idem:concurrent-hold:{short_id}"),
        account_code: a.clone(),
        amount: 10,
    };
    let held_before: i64 = sqlx::query_scalar("SELECT held_balance FROM accounts WHERE code = $1")
        .bind(&a)
        .fetch_one(&pool)
        .await?;
    let (first_hold, second_hold) = tokio::join!(repo.hold_funds(&hold), repo.hold_funds(&hold));
    let first_hold = first_hold?;
    let second_hold = second_hold?;
    anyhow::ensure!(first_hold == second_hold, "concurrent holds must return one hold ID");
    let held_after: i64 = sqlx::query_scalar("SELECT held_balance FROM accounts WHERE code = $1")
        .bind(&a)
        .fetch_one(&pool)
        .await?;
    anyhow::ensure!(
        held_after == held_before + 10,
        "concurrent duplicate holds must reserve funds once"
    );
    println!("concurrent_hold_replay=ok");

    let legacy_id = Uuid::now_v7();
    let legacy_key = format!("idem:legacy:{short_id}");
    insert_legacy_transaction(&pool, legacy_id, &legacy_key, &a, &b).await?;
    let legacy_command = transaction(
        legacy_key.clone(),
        vec![entry(a.clone(), 1), entry(b.clone(), -1)],
    );
    let legacy_replay = repo.post_transaction(&legacy_command).await;
    anyhow::ensure!(
        legacy_replay.is_err(),
        "legacy row without payload hash must fail closed"
    );
    let mut conflicting_legacy = legacy_command.clone();
    conflicting_legacy.entries[0].amount = 2;
    conflicting_legacy.entries[1].amount = -2;
    let conflicting_replay = repo.post_transaction(&conflicting_legacy).await;
    anyhow::ensure!(
        conflicting_replay.is_err(),
        "legacy row with different payload must fail closed"
    );
    println!("legacy_idempotency_fail_closed=ok");

    Ok(())
}
