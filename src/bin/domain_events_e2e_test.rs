use std::time::Duration;

use sqlx::{postgres::PgPoolOptions, Row};
use uuid::Uuid;

use ledger_core::config::Config;
use ledger_core::db::LedgerRepository;
use ledger_core::domain::{
    CreateAccountCmd, EntryInput, HoldFundsCmd, PostTransactionCmd, ReleaseHoldCmd,
    SetAccountStatusCmd,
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

    let run_id = Uuid::now_v7().simple().to_string();
    let source = format!("domain-events:source:{run_id}");
    let destination = format!("domain-events:destination:{run_id}");
    let mut account_ids = Vec::new();
    for code in [&source, &destination] {
        let account_id = repo
            .create_account(&CreateAccountCmd {
                code: code.clone(),
                currency: "USD".into(),
                allow_negative: true,
            })
            .await?;
        account_ids.push(account_id);
        let event_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND event_type = 'account.created'",
        )
        .bind(account_id)
        .fetch_one(&pool)
        .await?;
        anyhow::ensure!(event_count == 1, "account.created event missing");
    }

    let idempotency_key = format!("domain-events:tx:{run_id}");
    let command = PostTransactionCmd {
        idempotency_key: idempotency_key.clone(),
        currency: "USD".into(),
        description: "domain event test".into(),
        metadata: serde_json::json!({"source": "e2e"}),
        expires_at: None,
        entries: vec![
            EntryInput {
                account_code: source.clone(),
                amount: -100,
            },
            EntryInput {
                account_code: destination.clone(),
                amount: 100,
            },
        ],
    };
    let posted = repo.post_transaction(&command).await?;
    let transaction_event_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND event_type = 'transaction.posted'",
    )
    .bind(posted.transaction_id)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(
        transaction_event_count == 1,
        "transaction.posted event missing"
    );
    let event_payload_key: String = sqlx::query_scalar(
        "SELECT payload->>'idempotency_key' FROM domain_events WHERE aggregate_id = $1 AND event_type = 'transaction.posted'",
    )
    .bind(posted.transaction_id)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(
        event_payload_key == idempotency_key,
        "transaction event payload mismatch"
    );

    let replay = repo.post_transaction(&command).await?;
    anyhow::ensure!(replay.replayed, "duplicate command should replay");
    let transaction_event_count_after_replay: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND event_type = 'transaction.posted'",
    )
    .bind(posted.transaction_id)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(
        transaction_event_count_after_replay == 1,
        "replay duplicated transaction.posted event"
    );

    let hold_id = repo
        .hold_funds(&HoldFundsCmd {
            idempotency_key: format!("domain-events:hold:{run_id}"),
            account_code: destination.clone(),
            amount: 40,
        })
        .await?;
    repo.release_hold(&ReleaseHoldCmd { hold_id }).await?;
    let hold_events: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM domain_events WHERE aggregate_id = $1 AND event_type IN ('hold.created', 'hold.released')",
    )
    .bind(hold_id)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(hold_events == 2, "hold lifecycle events missing");

    repo.set_account_status(&SetAccountStatusCmd {
        account_code: source.clone(),
        status: "frozen".into(),
    })
    .await?;
    let status_event: String = sqlx::query_scalar(
        "SELECT payload->>'new_status' FROM domain_events WHERE aggregate_id = $1 AND event_type = 'account.status_changed'",
    )
    .bind(account_ids[0])
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(status_event == "frozen", "account status event missing");

    let aggregate_ids = vec![
        account_ids[0],
        account_ids[1],
        posted.transaction_id,
        hold_id,
    ];
    let event_ids: Vec<Uuid> =
        sqlx::query("SELECT event_id FROM domain_events WHERE aggregate_id = ANY($1)")
            .bind(&aggregate_ids)
            .fetch_all(&pool)
            .await?
            .iter()
            .map(|row| row.get("event_id"))
            .collect();
    anyhow::ensure!(
        event_ids.len() >= 6,
        "expected domain events were not persisted"
    );
    let pending_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM domain_events WHERE event_id = ANY($1) AND status = 'pending'",
    )
    .bind(&event_ids)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(
        pending_count == event_ids.len() as i64,
        "new events should be pending"
    );
    repo.mark_domain_events_sent_batch(&event_ids).await?;
    let sent_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM domain_events WHERE event_id = ANY($1) AND status = 'sent' AND sent_at IS NOT NULL",
    )
    .bind(&event_ids)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(
        sent_count == event_ids.len() as i64,
        "events were not marked sent"
    );

    let immutable =
        sqlx::query("UPDATE domain_events SET payload = '{}'::jsonb WHERE event_id = $1")
            .bind(event_ids[0])
            .execute(&pool)
            .await;
    anyhow::ensure!(
        immutable.is_err(),
        "domain event payload should be immutable"
    );

    println!("domain_events_e2e_test=ok");
    Ok(())
}
