use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

use lapin::{
    options::{BasicGetOptions, BasicPublishOptions, ConfirmSelectOptions},
    types::{AMQPValue, FieldTable},
    BasicProperties, Channel, Connection, ConnectionProperties,
};
use sqlx::{postgres::PgPoolOptions, PgPool, Row};
use uuid::Uuid;

use ledger_core::commands::CommandEnvelope;
use ledger_core::config::Config;
use ledger_core::db::{LedgerRepository, OutboxRecord};
use ledger_core::domain::{CreateAccountCmd, EntryInput, LedgerCommand, PostTransactionCmd};
use ledger_core::error::LedgerError;
use ledger_core::metrics::OperationalMetrics;
use ledger_core::resilience::{CircuitBreaker, WriterControl};
use ledger_core::{admin, queue};

struct TestContext {
    config: Config,
    pool: PgPool,
    setup: LedgerRepository,
    database: String,
}

fn envelope(key: String, source: &str, destination: &str) -> CommandEnvelope {
    CommandEnvelope::new(LedgerCommand::PostTransaction(PostTransactionCmd {
        idempotency_key: key,
        currency: "USD".into(),
        description: String::new(),
        metadata: serde_json::json!({}),
        expires_at: None,
        entries: vec![
            EntryInput {
                account_code: source.to_string(),
                amount: -100,
            },
            EntryInput {
                account_code: destination.to_string(),
                amount: 100,
            },
        ],
    }))
}

async fn context(label: &str) -> anyhow::Result<TestContext> {
    context_mode(label, false).await
}

async fn legacy_context(label: &str) -> anyhow::Result<TestContext> {
    context_mode(label, true).await
}

async fn context_mode(label: &str, legacy: bool) -> anyhow::Result<TestContext> {
    let run_id = Uuid::now_v7().simple().to_string();
    let database = format!("ledger_seq_{label}_{run_id}");
    let status = Command::new("sudo")
        .args([
            "-n",
            "docker",
            "exec",
            "ledger-postgres",
            "createdb",
            "-U",
            "ledger",
            &database,
        ])
        .status()?;
    anyhow::ensure!(status.success(), "could not create test database");
    let mut config = Config::from_env();
    config.database_url = format!("postgres://ledger:ledger@127.0.0.1:5432/{database}");
    config.queue_name = format!("ledger.test.sequencing.{label}.{run_id}");
    config.dlq_name = format!("{}.dlq", config.queue_name);
    config.exchange_name = format!("{}.exchange", config.queue_name);
    config.sequencing_enabled = true;
    config.prefetch_count = 10;
    config.outbox_poll_ms = 10;
    config.retry_backoff_ms = 10;
    config.max_retries = 1;
    config.writer_lease_ms = 5_000;
    config.writer_heartbeat_ms = 1_000;
    config.relay_lease_ms = 60_000;
    config.relay_heartbeat_ms = 1_000;
    config.relay_max_publish_attempts = 2;
    config.relay_confirm_timeout_ms = 1_000;
    config.reconciliation_enabled = false;
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .acquire_timeout(Duration::from_secs(5))
        .connect(&config.database_url)
        .await?;
    let setup = LedgerRepository::new_unfenced(pool.clone());
    if legacy {
        let temporary = std::env::temp_dir().join(format!("ledger-pre14-{run_id}"));
        std::fs::create_dir_all(&temporary)?;
        let mut copied = 0;
        for entry in std::fs::read_dir("migrations")? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            let version = name
                .get(..4)
                .and_then(|value| value.parse::<u32>().ok())
                .unwrap_or(u32::MAX);
            if version <= 13 {
                std::fs::copy(entry.path(), temporary.join(entry.file_name()))?;
                copied += 1;
            }
        }
        anyhow::ensure!(copied == 13, "expected thirteen pre-sequencing migrations");
        let migrator = sqlx::migrate::Migrator::new(temporary.as_path()).await?;
        migrator.run(&pool).await?;
        std::fs::remove_dir_all(&temporary)?;
    } else {
        setup.run_migrations().await?;
    }
    Ok(TestContext {
        config,
        pool,
        setup,
        database,
    })
}

fn writer(context: &TestContext) -> LedgerRepository {
    LedgerRepository::new_fenced(context.pool.clone(), Duration::from_millis(5_000))
}

fn spawn_writer(
    config: Config,
    repo: LedgerRepository,
) -> tokio::task::JoinHandle<Result<(), LedgerError>> {
    tokio::spawn(async move {
        queue::run_single_writer(
            &config,
            repo,
            Arc::new(OperationalMetrics::default()),
            CircuitBreaker::new(100, Duration::from_secs(60)),
            WriterControl::default(),
        )
        .await
    })
}

async fn create_account(repo: &LedgerRepository, code: String) -> anyhow::Result<()> {
    repo.create_account(&CreateAccountCmd {
        code,
        currency: "USD".into(),
        allow_negative: true,
    })
    .await?;
    Ok(())
}

async fn publish_bytes(
    channel: &Channel,
    config: &Config,
    payload: &[u8],
    sequence: i64,
    replay: bool,
) -> anyhow::Result<()> {
    let mut headers = FieldTable::default();
    headers.insert(
        "x-ledger-sequence".into(),
        AMQPValue::LongString(sequence.to_string().into()),
    );
    if replay {
        headers.insert("x-ledger-replay".into(), AMQPValue::Boolean(true));
    }
    channel
        .basic_publish(
            &config.exchange_name,
            &config.queue_name,
            BasicPublishOptions {
                mandatory: true,
                ..Default::default()
            },
            payload,
            BasicProperties::default()
                .with_delivery_mode(2)
                .with_headers(headers),
        )
        .await?
        .await?;
    Ok(())
}

async fn publish_record(
    channel: &Channel,
    config: &Config,
    record: &OutboxRecord,
    replay: bool,
) -> anyhow::Result<()> {
    publish_bytes(
        channel,
        config,
        &serde_json::to_vec(&record.payload)?,
        record.sequence,
        replay,
    )
    .await
}

async fn wait_for_next(pool: &PgPool, expected: i64) -> anyhow::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let next: i64 =
            sqlx::query_scalar("SELECT next_sequence FROM consumer_state WHERE singleton = 1")
                .fetch_one(pool)
                .await?;
        if next == expected {
            return Ok(());
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "timed out waiting for watermark {expected}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_receipts(pool: &PgPool, ids: &[Uuid], expected: i64) -> anyhow::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM command_receipts WHERE command_id = ANY($1)")
                .bind(ids)
                .fetch_one(pool)
                .await?;
        if count == expected {
            return Ok(());
        }
        anyhow::ensure!(Instant::now() < deadline, "timed out waiting for receipts");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn transaction_count(pool: &PgPool, key: &str) -> anyhow::Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE idempotency_key = $1")
            .bind(key)
            .fetch_one(pool)
            .await?,
    )
}

async fn resolution(pool: &PgPool, sequence: i64) -> anyhow::Result<Option<String>> {
    Ok(
        sqlx::query_scalar("SELECT resolution_status FROM command_outbox WHERE sequence = $1")
            .bind(sequence)
            .fetch_one(pool)
            .await?,
    )
}

async fn wait_for_resolution(pool: &PgPool, sequence: i64, expected: &str) -> anyhow::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if resolution(pool, sequence).await?.as_deref() == Some(expected) {
            return Ok(());
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "timed out waiting for sequence {sequence} resolution {expected}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn legacy_backfill(context: &TestContext) -> anyhow::Result<()> {
    let first = Uuid::new_v4();
    let second = Uuid::new_v4();
    let third = Uuid::new_v4();
    let first_hash = Uuid::new_v4();
    let second_hash = Uuid::new_v4();
    let third_hash = Uuid::new_v4();
    sqlx::query(
        r#"
        INSERT INTO command_outbox (command_id, command_type, payload, payload_hash, status, created_at, sent_at)
        VALUES
            ($1, 'post_transaction', '{}'::jsonb, $2, 'sent', NOW() - INTERVAL '3 hours', NOW() - INTERVAL '2 hours'),
            ($3, 'post_transaction', '{}'::jsonb, $4, 'pending', NOW() - INTERVAL '2 hours', NULL),
            ($5, 'post_transaction', '{}'::jsonb, $6, 'sent', NOW() - INTERVAL '1 hour', NOW())
        "#,
    )
    .bind(first)
    .bind(first_hash)
    .bind(second)
    .bind(second_hash)
    .bind(third)
    .bind(third_hash)
    .execute(&context.pool)
    .await?;
    sqlx::query(
        "INSERT INTO command_receipts (command_id, command_type, payload_hash, status) VALUES ($1, 'post_transaction', $2, 'succeeded'), ($3, 'post_transaction', $4, 'failed_permanent')",
    )
    .bind(first)
    .bind(first_hash)
    .bind(third)
    .bind(third_hash)
    .execute(&context.pool)
    .await?;
    context.setup.run_migrations().await?;
    let rows = sqlx::query(
        "SELECT sequence, status, resolution_status FROM command_outbox ORDER BY sequence",
    )
    .fetch_all(&context.pool)
    .await?;
    anyhow::ensure!(rows.len() == 3, "legacy rows were not backfilled");
    for (index, row) in rows.iter().enumerate() {
        let sequence: i64 = row.get("sequence");
        let status: String = row.get("status");
        let resolution: Option<String> = row.get("resolution_status");
        anyhow::ensure!(sequence == index as i64 + 1, "legacy sequence mismatch");
        match index {
            0 => {
                anyhow::ensure!(status == "sent", "resolved legacy row was republished");
                anyhow::ensure!(
                    resolution.as_deref() == Some("succeeded"),
                    "legacy success was not preserved"
                );
            }
            1 => {
                anyhow::ensure!(
                    status == "pending",
                    "unresolved legacy row was not made pending"
                );
                anyhow::ensure!(
                    resolution.is_none(),
                    "unresolved legacy row was marked resolved"
                );
            }
            _ => {
                anyhow::ensure!(
                    resolution.as_deref() == Some("failed_permanent"),
                    "legacy permanent failure was not preserved"
                );
            }
        }
    }
    let next: i64 =
        sqlx::query_scalar("SELECT next_sequence FROM consumer_state WHERE singleton = 1")
            .fetch_one(&context.pool)
            .await?;
    anyhow::ensure!(
        next == 2,
        "watermark did not start at first unresolved sequence"
    );
    let last: i64 =
        sqlx::query_scalar("SELECT last_value FROM command_sequence WHERE singleton = 1")
            .fetch_one(&context.pool)
            .await?;
    anyhow::ensure!(last == 3, "allocator was not initialized from backfill");
    let writer = writer(context);
    writer.acquire_writer_leadership().await?;
    sqlx::query("UPDATE consumer_state SET next_sequence = 1 WHERE singleton = 1")
        .execute(&context.pool)
        .await?;
    let advanced = writer.advance_resolved_sequences().await?;
    anyhow::ensure!(
        advanced == 1,
        "resolved legacy row did not advance exactly once"
    );
    wait_for_next(&context.pool, 2).await?;
    writer.release_writer_leadership().await?;
    println!("legacy_backfill=ok");
    Ok(())
}

async fn allocator_and_relay_fencing(context: &TestContext) -> anyhow::Result<()> {
    let mut tasks = Vec::new();
    let mut envelopes = Vec::new();
    for index in 0..8 {
        let item = envelope(
            format!("allocator:tx:{index}"),
            "allocator:source",
            "allocator:destination",
        );
        envelopes.push(item.clone());
        let repo = context.setup.clone();
        tasks.push(tokio::spawn(
            async move { repo.enqueue_command(&item).await },
        ));
    }
    for task in tasks {
        anyhow::ensure!(task.await??, "new commands must be inserted");
    }
    let sequences: Vec<i64> =
        sqlx::query_scalar("SELECT sequence FROM command_outbox ORDER BY sequence")
            .fetch_all(&context.pool)
            .await?;
    anyhow::ensure!(
        sequences == (1..=8).collect::<Vec<_>>(),
        "sequence gap detected"
    );
    anyhow::ensure!(
        !context.setup.enqueue_command(&envelopes[0]).await?,
        "duplicate was inserted"
    );
    let last: i64 =
        sqlx::query_scalar("SELECT last_value FROM command_sequence WHERE singleton = 1")
            .fetch_one(&context.pool)
            .await?;
    anyhow::ensure!(last == 8, "duplicate consumed a sequence");
    let mut changed = envelopes[0].clone();
    changed.command = LedgerCommand::CreateAccount(CreateAccountCmd {
        code: "allocator:changed".into(),
        currency: "USD".into(),
        allow_negative: true,
    });
    let error = context
        .setup
        .enqueue_command(&changed)
        .await
        .expect_err("changed payload must be rejected");
    anyhow::ensure!(
        matches!(error, LedgerError::Validation(_)),
        "unexpected duplicate error"
    );
    println!("concurrent_sequence_allocation=ok");

    let first_owner = Uuid::now_v7();
    let first_fence = context
        .setup
        .acquire_relay_leadership(first_owner, Duration::from_secs(5))
        .await?;
    let contender = context
        .setup
        .acquire_relay_leadership(Uuid::now_v7(), Duration::from_secs(5))
        .await
        .expect_err("second relay must not acquire an unexpired lease");
    anyhow::ensure!(
        matches!(contender, LedgerError::RelayNotLeader),
        "unexpected relay contender error"
    );
    sqlx::query("UPDATE relay_leadership SET expires_at = clock_timestamp() - INTERVAL '1 second' WHERE owner_id = $1")
        .bind(first_owner)
        .execute(&context.pool)
        .await?;
    let second_owner = Uuid::now_v7();
    let second_fence = context
        .setup
        .acquire_relay_leadership(second_owner, Duration::from_secs(5))
        .await?;
    anyhow::ensure!(
        second_fence.fence_token > first_fence.fence_token,
        "relay fence did not advance"
    );
    let stale = context
        .setup
        .record_publish_attempt(envelopes[0].command_id, Some(first_fence))
        .await
        .expect_err("stale relay must be fenced");
    anyhow::ensure!(
        matches!(stale, LedgerError::RelayFenced),
        "unexpected stale relay error"
    );
    let attempt = context
        .setup
        .record_publish_attempt(envelopes[0].command_id, Some(second_fence))
        .await?;
    anyhow::ensure!(attempt == 1, "publish attempt was not durable");
    context
        .setup
        .mark_publish_resolution_pending(envelopes[0].command_id, "injected", Some(second_fence))
        .await?;
    let pending = context.setup.pending_outbox(100).await?;
    anyhow::ensure!(
        !pending
            .iter()
            .any(|record| record.command_id == envelopes[0].command_id),
        "resolved row remained publishable"
    );
    println!("relay_fencing_and_attempts=ok");
    Ok(())
}

async fn consumer_order_and_duplicate(context: &TestContext) -> anyhow::Result<()> {
    let source = format!("order:source:{}", context.database);
    let destination = format!("order:destination:{}", context.database);
    create_account(&context.setup, source.clone()).await?;
    create_account(&context.setup, destination.clone()).await?;
    let mut envelopes = Vec::new();
    for index in 0..3 {
        let item = envelope(
            format!("order:tx:{index}:{}", context.database),
            &source,
            &destination,
        );
        context.setup.enqueue_command(&item).await?;
        envelopes.push(item);
    }
    let records = context.setup.pending_outbox(10).await?;
    anyhow::ensure!(records.len() == 3, "expected three outbox records");
    let connection =
        Connection::connect(&context.config.amqp_url, ConnectionProperties::default()).await?;
    let channel = connection.create_channel().await?;
    queue::setup_topology(&channel, &context.config).await?;
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await?;
    publish_record(&channel, &context.config, &records[1], false).await?;
    publish_record(&channel, &context.config, &records[2], false).await?;
    publish_record(&channel, &context.config, &records[0], false).await?;
    let writer = writer(context);
    let mut config = context.config.clone();
    config.prefetch_count = 1;
    config.sequence_buffer_max_count = 1;
    let task = spawn_writer(config, writer);
    let ids: Vec<Uuid> = envelopes.iter().map(|item| item.command_id).collect();
    wait_for_receipts(&context.pool, &ids, 3).await?;
    wait_for_next(&context.pool, 4).await?;
    let source_balance: i64 = sqlx::query_scalar("SELECT balance FROM accounts WHERE code = $1")
        .bind(&source)
        .fetch_one(&context.pool)
        .await?;
    let destination_balance: i64 =
        sqlx::query_scalar("SELECT balance FROM accounts WHERE code = $1")
            .bind(&destination)
            .fetch_one(&context.pool)
            .await?;
    anyhow::ensure!(
        source_balance == -300 && destination_balance == 300,
        "out-of-order execution changed balances"
    );
    for item in &envelopes {
        anyhow::ensure!(
            resolution(
                &context.pool,
                records
                    .iter()
                    .find(|record| record.command_id == item.command_id)
                    .unwrap()
                    .sequence
            )
            .await?
            .as_deref()
                == Some("succeeded"),
            "sequence was not resolved"
        );
    }
    publish_record(&channel, &context.config, &records[0], false).await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    for item in &envelopes {
        let key = match &item.command {
            LedgerCommand::PostTransaction(command) => &command.idempotency_key,
            _ => unreachable!(),
        };
        anyhow::ensure!(
            transaction_count(&context.pool, key).await? == 1,
            "duplicate changed transaction count"
        );
    }
    task.abort();
    let _ = task.await;
    println!("out_of_order_and_duplicate=ok");
    Ok(())
}

async fn relay_to_sequenced_consumer(context: &TestContext) -> anyhow::Result<()> {
    let source = format!("pipeline:source:{}", context.database);
    let destination = format!("pipeline:destination:{}", context.database);
    create_account(&context.setup, source.clone()).await?;
    create_account(&context.setup, destination.clone()).await?;
    let mut envelopes = Vec::new();
    for index in 0..3 {
        let item = envelope(
            format!("pipeline:tx:{index}:{}", context.database),
            &source,
            &destination,
        );
        context.setup.enqueue_command(&item).await?;
        envelopes.push(item);
    }
    let relay_repo =
        LedgerRepository::new_fenced(context.pool.clone(), Duration::from_millis(5_000));
    let relay_config = context.config.clone();
    let relay = tokio::spawn(async move {
        ledger_core::outbox::run_relay(
            relay_config,
            relay_repo,
            WriterControl::default(),
            CircuitBreaker::new(100, Duration::from_secs(60)),
        )
        .await;
    });
    let task = spawn_writer(context.config.clone(), writer(context));
    let ids: Vec<Uuid> = envelopes.iter().map(|item| item.command_id).collect();
    wait_for_receipts(&context.pool, &ids, 3).await?;
    wait_for_next(&context.pool, 4).await?;
    for item in &envelopes {
        let key = match &item.command {
            LedgerCommand::PostTransaction(command) => &command.idempotency_key,
            _ => unreachable!(),
        };
        anyhow::ensure!(
            transaction_count(&context.pool, key).await? == 1,
            "pipeline duplicated a transaction"
        );
    }
    task.abort();
    relay.abort();
    let _ = task.await;
    let _ = relay.await;
    println!("relay_sequenced_pipeline=ok");
    Ok(())
}

async fn pending_replay_and_invalid_payload(context: &TestContext) -> anyhow::Result<()> {
    let source = format!("replay:source:{}", context.database);
    let destination = format!("replay:destination:{}", context.database);
    create_account(&context.setup, source.clone()).await?;
    create_account(&context.setup, destination.clone()).await?;
    let mut envelopes = Vec::new();
    for index in 0..3 {
        let item = envelope(
            format!("replay:tx:{index}:{}", context.database),
            &source,
            &destination,
        );
        context.setup.enqueue_command(&item).await?;
        envelopes.push(item);
    }
    let records = context.setup.pending_outbox(10).await?;
    sqlx::query("UPDATE command_outbox SET resolution_status = 'pending', resolution_error = 'injected' WHERE sequence = 1")
        .execute(&context.pool)
        .await?;
    let connection =
        Connection::connect(&context.config.amqp_url, ConnectionProperties::default()).await?;
    let channel = connection.create_channel().await?;
    queue::setup_topology(&channel, &context.config).await?;
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await?;
    let task = spawn_writer(context.config.clone(), writer(context));
    publish_record(&channel, &context.config, &records[0], false).await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    wait_for_next(&context.pool, 1).await?;
    anyhow::ensure!(
        transaction_count(&context.pool, &format!("replay:tx:0:{}", context.database)).await? == 0,
        "pending sequence executed"
    );
    let replay = context
        .setup
        .request_sequence_replay(1, envelopes[0].command_id)
        .await?;
    let replay_retry = context
        .setup
        .request_sequence_replay(1, envelopes[0].command_id)
        .await?;
    anyhow::ensure!(
        replay_retry.sequence == 1,
        "replay request retry changed the sequence"
    );
    admin::replay_sequence(
        &channel,
        &context.config.exchange_name,
        &context.config.queue_name,
        &replay.payload,
        1,
    )
    .await?;
    wait_for_next(&context.pool, 2).await?;
    anyhow::ensure!(
        transaction_count(&context.pool, &format!("replay:tx:0:{}", context.database)).await? == 1,
        "same-sequence replay did not execute"
    );
    anyhow::ensure!(
        context
            .setup
            .request_sequence_replay(1, envelopes[0].command_id)
            .await
            .is_err(),
        "old-sequence replay was allowed"
    );
    println!("pending_resolution_and_same_sequence_replay=ok");

    publish_bytes(&channel, &context.config, b"not-json", 2, false).await?;
    wait_for_resolution(&context.pool, 2, "pending").await?;
    wait_for_next(&context.pool, 2).await?;
    anyhow::ensure!(
        transaction_count(&context.pool, &format!("replay:tx:1:{}", context.database)).await? == 0,
        "unverified payload skipped the retained command"
    );
    let replay = context
        .setup
        .request_sequence_replay(2, envelopes[1].command_id)
        .await?;
    admin::replay_sequence(
        &channel,
        &context.config.exchange_name,
        &context.config.queue_name,
        &replay.payload,
        2,
    )
    .await?;
    wait_for_next(&context.pool, 3).await?;
    anyhow::ensure!(
        transaction_count(&context.pool, &format!("replay:tx:1:{}", context.database)).await? == 1,
        "verified replay did not execute the retained command"
    );
    println!("invalid_payload_requires_verified_identity=ok");

    let headers = FieldTable::default();
    channel
        .basic_publish(
            &context.config.exchange_name,
            &context.config.queue_name,
            BasicPublishOptions::default(),
            &serde_json::to_vec(&records[2].payload)?,
            BasicProperties::default().with_headers(headers),
        )
        .await?
        .await?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    wait_for_next(&context.pool, 3).await?;
    task.abort();
    let _ = task.await;
    println!("missing_sequence_header_blocked=ok");
    Ok(())
}

async fn receipt_reconciles_pending_sequence(context: &TestContext) -> anyhow::Result<()> {
    let source = format!("reconcile:source:{}", context.database);
    let destination = format!("reconcile:destination:{}", context.database);
    create_account(&context.setup, source.clone()).await?;
    create_account(&context.setup, destination.clone()).await?;
    let item = envelope(
        format!("reconcile:tx:{}", context.database),
        &source,
        &destination,
    );
    context.setup.enqueue_command(&item).await?;
    let parsed = ledger_core::commands::parse_command(&serde_json::to_vec(&item)?)?;
    context.setup.execute_command(&parsed).await?;
    sqlx::query("UPDATE command_outbox SET resolution_status = 'pending', resolution_error = 'ambiguous confirmation' WHERE sequence = 1")
        .execute(&context.pool)
        .await?;
    let writer = writer(context);
    writer.acquire_writer_leadership().await?;
    let advanced = writer.advance_resolved_sequences().await?;
    anyhow::ensure!(
        advanced == 1,
        "committed receipt did not resolve the sequence"
    );
    wait_for_next(&context.pool, 2).await?;
    anyhow::ensure!(
        resolution(&context.pool, 1).await?.as_deref() == Some("succeeded"),
        "receipt reconciliation did not persist success"
    );
    anyhow::ensure!(
        transaction_count(&context.pool, &format!("reconcile:tx:{}", context.database)).await? == 1,
        "reconciliation duplicated the transaction"
    );
    writer.release_writer_leadership().await?;
    println!("receipt_reconciles_pending_sequence=ok");
    Ok(())
}

async fn retry_exhaustion_blocks_sequence(context: &TestContext) -> anyhow::Result<()> {
    let source = format!("retry:source:{}", context.database);
    let destination = format!("retry:destination:{}", context.database);
    create_account(&context.setup, source.clone()).await?;
    create_account(&context.setup, destination.clone()).await?;
    let item = envelope(
        format!("retry:tx:{}", context.database),
        &source,
        &destination,
    );
    context.setup.enqueue_command(&item).await?;
    let records = context.setup.pending_outbox(10).await?;
    let parsed = ledger_core::commands::parse_command(&serde_json::to_vec(&item)?)?;
    sqlx::query("INSERT INTO command_receipts (command_id, command_type, payload_hash, status) VALUES ($1, 'post_transaction', $2, 'processing')")
        .bind(item.command_id)
        .bind(parsed.payload_hash)
        .execute(&context.pool)
        .await?;
    let mut config = context.config.clone();
    config.max_retries = 0;
    let connection = Connection::connect(&config.amqp_url, ConnectionProperties::default()).await?;
    let channel = connection.create_channel().await?;
    queue::setup_topology(&channel, &config).await?;
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await?;
    let task = spawn_writer(config, writer(context));
    publish_record(&channel, &context.config, &records[0], false).await?;
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if resolution(&context.pool, 1).await?.as_deref() == Some("pending") {
            break;
        }
        anyhow::ensure!(
            Instant::now() < deadline,
            "timed out waiting for retry resolution"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    wait_for_next(&context.pool, 1).await?;
    anyhow::ensure!(
        transaction_count(&context.pool, &format!("retry:tx:{}", context.database)).await? == 0,
        "transient receipt executed"
    );
    task.abort();
    let _ = task.await;
    println!("retry_exhaustion_blocks_sequence=ok");
    Ok(())
}

async fn legacy_rejects_mismatched_receipt(context: &TestContext) -> anyhow::Result<()> {
    let command_id = Uuid::new_v4();
    let outbox_hash = Uuid::new_v4();
    let receipt_hash = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO command_outbox (command_id, command_type, payload, payload_hash, status) VALUES ($1, 'post_transaction', '{}'::jsonb, $2, 'sent')",
    )
    .bind(command_id)
    .bind(outbox_hash)
    .execute(&context.pool)
    .await?;
    sqlx::query(
        "INSERT INTO command_receipts (command_id, command_type, payload_hash, status) VALUES ($1, 'post_transaction', $2, 'succeeded')",
    )
    .bind(command_id)
    .bind(receipt_hash)
    .execute(&context.pool)
    .await?;
    let result = context.setup.run_migrations().await;
    anyhow::ensure!(
        result.is_err(),
        "migration accepted a receipt with a different payload hash"
    );
    println!("legacy_mismatched_receipt_rejected=ok");
    Ok(())
}

async fn future_identity_is_verified(context: &TestContext) -> anyhow::Result<()> {
    let source = format!("identity:source:{}", context.database);
    let destination = format!("identity:destination:{}", context.database);
    create_account(&context.setup, source.clone()).await?;
    create_account(&context.setup, destination.clone()).await?;
    let first = envelope(
        format!("identity:tx:0:{}", context.database),
        &source,
        &destination,
    );
    let second = envelope(
        format!("identity:tx:1:{}", context.database),
        &source,
        &destination,
    );
    context.setup.enqueue_command(&first).await?;
    context.setup.enqueue_command(&second).await?;
    let records = context.setup.pending_outbox(10).await?;
    anyhow::ensure!(records.len() == 2, "expected two identity records");
    let wrong = envelope(
        format!("identity:wrong:{}", context.database),
        &source,
        &destination,
    );
    let connection =
        Connection::connect(&context.config.amqp_url, ConnectionProperties::default()).await?;
    let channel = connection.create_channel().await?;
    queue::setup_topology(&channel, &context.config).await?;
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await?;
    publish_bytes(
        &channel,
        &context.config,
        &serde_json::to_vec(&wrong)?,
        records[1].sequence,
        false,
    )
    .await?;
    publish_record(&channel, &context.config, &records[1], false).await?;
    publish_record(&channel, &context.config, &records[0], false).await?;
    let task = spawn_writer(context.config.clone(), writer(context));
    let ids = [first.command_id, second.command_id];
    wait_for_receipts(&context.pool, &ids, 2).await?;
    wait_for_next(&context.pool, 3).await?;
    anyhow::ensure!(
        transaction_count(
            &context.pool,
            &format!("identity:wrong:{}", context.database)
        )
        .await?
            == 0,
        "mismatched future payload executed"
    );
    task.abort();
    let _ = task.await;
    println!("future_identity_is_verified=ok");
    Ok(())
}

async fn retained_invalid_payload_gets_terminal_outcome(
    context: &TestContext,
) -> anyhow::Result<()> {
    let item = envelope(
        format!("retained-invalid:tx:{}", context.database),
        "retained-invalid:source",
        "retained-invalid:destination",
    );
    context.setup.enqueue_command(&item).await?;
    sqlx::query("UPDATE command_outbox SET payload = $2 WHERE command_id = $1")
        .bind(item.command_id)
        .bind(serde_json::json!({ "command_id": item.command_id }))
        .execute(&context.pool)
        .await?;
    let records = context.setup.pending_outbox(10).await?;
    anyhow::ensure!(records.len() == 1, "expected one retained invalid record");
    let connection =
        Connection::connect(&context.config.amqp_url, ConnectionProperties::default()).await?;
    let channel = connection.create_channel().await?;
    queue::setup_topology(&channel, &context.config).await?;
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await?;
    let task = spawn_writer(context.config.clone(), writer(context));
    publish_record(&channel, &context.config, &records[0], false).await?;
    wait_for_next(&context.pool, 2).await?;
    anyhow::ensure!(
        resolution(&context.pool, 1).await?.as_deref() == Some("failed_permanent"),
        "retained invalid payload did not receive a terminal outcome"
    );
    let receipts: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM command_receipts WHERE command_id = $1")
            .bind(item.command_id)
            .fetch_one(&context.pool)
            .await?;
    anyhow::ensure!(receipts == 0, "invalid payload created a command receipt");
    task.abort();
    let _ = task.await;
    println!("retained_invalid_payload_terminal=ok");
    Ok(())
}

async fn replay_retry_budget_is_reset(context: &TestContext) -> anyhow::Result<()> {
    let item = envelope(
        format!("retry-state:tx:{}", context.database),
        "retry-state:source",
        "retry-state:destination",
    );
    context.setup.enqueue_command(&item).await?;
    sqlx::query(
        "INSERT INTO command_attempts (command_id, attempt_count, last_error) VALUES ($1, 5, 'injected')",
    )
    .bind(item.command_id)
    .execute(&context.pool)
    .await?;
    sqlx::query("UPDATE command_outbox SET resolution_status = 'pending' WHERE command_id = $1")
        .bind(item.command_id)
        .execute(&context.pool)
        .await?;
    let repo = writer(context);
    repo.acquire_writer_leadership().await?;
    repo.request_sequence_replay(1, item.command_id).await?;
    let attempts: i64 =
        sqlx::query_scalar("SELECT attempt_count FROM command_attempts WHERE command_id = $1")
            .bind(item.command_id)
            .fetch_optional(&context.pool)
            .await?
            .unwrap_or(0);
    anyhow::ensure!(attempts == 0, "replay request retained exhausted retries");
    repo.record_command_attempt(item.command_id, &LedgerError::Transient("injected".into()))
        .await?;
    repo.mark_sequence_pending(1, item.command_id, "injected")
        .await?;
    anyhow::ensure!(
        resolution(&context.pool, 1).await?.as_deref() == Some("pending"),
        "replay failure did not return to pending"
    );
    let attempts: i64 =
        sqlx::query_scalar("SELECT attempt_count FROM command_attempts WHERE command_id = $1")
            .bind(item.command_id)
            .fetch_optional(&context.pool)
            .await?
            .unwrap_or(0);
    anyhow::ensure!(attempts == 0, "pending transition retained retry budget");
    repo.request_sequence_replay(1, item.command_id).await?;
    repo.release_writer_leadership().await?;
    println!("replay_retry_budget_reset=ok");
    Ok(())
}

async fn late_buffered_delivery_is_drained(context: &TestContext) -> anyhow::Result<()> {
    let source = format!("late-buffer:source:{}", context.database);
    let destination = format!("late-buffer:destination:{}", context.database);
    create_account(&context.setup, source.clone()).await?;
    create_account(&context.setup, destination.clone()).await?;
    let first = envelope(
        format!("late-buffer:tx:0:{}", context.database),
        &source,
        &destination,
    );
    let second = envelope(
        format!("late-buffer:tx:1:{}", context.database),
        &source,
        &destination,
    );
    context.setup.enqueue_command(&first).await?;
    context.setup.enqueue_command(&second).await?;
    let records = context.setup.pending_outbox(10).await?;
    anyhow::ensure!(records.len() == 2, "expected two late-buffer records");
    let connection =
        Connection::connect(&context.config.amqp_url, ConnectionProperties::default()).await?;
    let channel = connection.create_channel().await?;
    queue::setup_topology(&channel, &context.config).await?;
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await?;
    let mut config = context.config.clone();
    config.prefetch_count = 2;
    config.sequence_buffer_max_count = 2;
    let task = spawn_writer(config, writer(context));
    publish_record(&channel, &context.config, &records[1], false).await?;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut tx = context.pool.begin().await?;
    sqlx::query(
        "INSERT INTO command_receipts (command_id, command_type, payload_hash, status) SELECT command_id, command_type, payload_hash, 'succeeded' FROM command_outbox WHERE sequence = 2",
    )
    .execute(&mut *tx)
    .await?;
    sqlx::query("UPDATE command_outbox SET resolution_status = 'succeeded' WHERE sequence = 2")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    publish_record(&channel, &context.config, &records[0], false).await?;
    wait_for_next(&context.pool, 3).await?;
    tokio::time::sleep(Duration::from_millis(300)).await;
    task.abort();
    let _ = task.await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let redelivered = channel
        .basic_get(&context.config.queue_name, BasicGetOptions::default())
        .await?;
    anyhow::ensure!(
        redelivered.is_none(),
        "late buffered delivery was requeued after writer restart"
    );
    println!("late_buffered_delivery_drained=ok");
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    let legacy = legacy_context("legacy").await?;
    legacy_backfill(&legacy).await?;
    let legacy_mismatch = legacy_context("legacy_mismatch").await?;
    legacy_rejects_mismatched_receipt(&legacy_mismatch).await?;
    let allocator = context("allocator").await?;
    allocator_and_relay_fencing(&allocator).await?;
    let order = context("order").await?;
    consumer_order_and_duplicate(&order).await?;
    let identity = context("identity").await?;
    future_identity_is_verified(&identity).await?;
    let pipeline = context("pipeline").await?;
    relay_to_sequenced_consumer(&pipeline).await?;
    let replay = context("replay").await?;
    pending_replay_and_invalid_payload(&replay).await?;
    let retained_invalid = context("retained_invalid").await?;
    retained_invalid_payload_gets_terminal_outcome(&retained_invalid).await?;
    let reconcile = context("reconcile").await?;
    receipt_reconciles_pending_sequence(&reconcile).await?;
    let retry = context("retry").await?;
    retry_exhaustion_blocks_sequence(&retry).await?;
    let retry_state = context("retry_state").await?;
    replay_retry_budget_is_reset(&retry_state).await?;
    let late_buffer = context("late_buffer").await?;
    late_buffered_delivery_is_drained(&late_buffer).await?;
    for context in [
        legacy,
        legacy_mismatch,
        allocator,
        order,
        identity,
        pipeline,
        replay,
        retained_invalid,
        reconcile,
        retry,
        retry_state,
        late_buffer,
    ] {
        context.pool.close().await;
        let status = Command::new("sudo")
            .args([
                "-n",
                "docker",
                "exec",
                "ledger-postgres",
                "dropdb",
                "-U",
                "ledger",
                "--if-exists",
                &context.database,
            ])
            .status()?;
        anyhow::ensure!(status.success(), "could not drop test database");
    }
    println!("sequencing_e2e_test=ok");
    Ok(())
}
