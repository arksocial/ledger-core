use ledger_core::{api, outbox, queue, reconciliation};

use std::sync::Arc;
use std::time::Duration;

use sqlx::postgres::PgPoolOptions;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use ledger_core::config::Config;
use ledger_core::db::LedgerRepository;
use ledger_core::metrics::OperationalMetrics;
use ledger_core::resilience::CircuitBreaker;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .json()
        .init();

    let config = Config::from_env();
    anyhow::ensure!(
        config.writer_lease_ms > 0
            && config.writer_heartbeat_ms > 0
            && config.writer_heartbeat_ms < config.writer_lease_ms,
        "writer heartbeat must be positive and shorter than writer lease"
    );
    info!(
        queue = %config.queue_name,
        dlq = %config.dlq_name,
        "starting ledger-core single-writer engine"
    );

    let pool = PgPoolOptions::new()
        .max_connections(config.db_max_connections.max(1))
        .acquire_timeout(Duration::from_millis(config.db_acquire_timeout_ms.max(100)))
        .connect(&config.database_url)
        .await?;

    let repo = LedgerRepository::new_fenced(pool, Duration::from_millis(config.writer_lease_ms));
    repo.run_migrations().await?;
    info!("database migrations applied");
    let operational_metrics = Arc::new(OperationalMetrics::default());
    let new_breaker = || {
        CircuitBreaker::new(
            config.circuit_breaker_threshold,
            Duration::from_millis(config.circuit_breaker_reset_ms),
        )
    };
    let intake_breaker = new_breaker();
    let relay_breaker = new_breaker();
    let domain_event_relay_breaker = new_breaker();
    let consumer_breaker = new_breaker();
    let relay_config = config.clone();
    let relay_repo = repo.clone();
    let relay_task_breaker = relay_breaker.clone();
    tokio::spawn(async move {
        outbox::run_relay(relay_config, relay_repo, relay_task_breaker).await;
    });
    let domain_event_relay_config = config.clone();
    let domain_event_relay_repo = repo.clone();
    let domain_event_relay_task_breaker = domain_event_relay_breaker.clone();
    tokio::spawn(async move {
        outbox::run_domain_event_relay(
            domain_event_relay_config,
            domain_event_relay_repo,
            domain_event_relay_task_breaker,
        )
        .await;
    });
    if config.reconciliation_enabled {
        let reconciliation_repo = repo.clone();
        let reconciliation_interval = Duration::from_millis(config.reconciliation_interval_ms);
        tokio::spawn(async move {
            reconciliation::run(reconciliation_repo, reconciliation_interval).await;
        });
    }

    if let Some(token) = config.api_token.clone() {
        match lapin::Connection::connect(
            &config.amqp_url,
            lapin::ConnectionProperties::default(),
        )
        .await
        {
            Ok(connection) => match connection.create_channel().await {
                Ok(channel) => {
                    if let Err(err) = queue::setup_topology(&channel, &config).await {
                        warn!(error = %err, "API topology initialization failed");
                    }
                }
                Err(err) => {
                    warn!(error = %err, "API channel creation failed");
                }
            },
            Err(err) => {
                warn!(error = %err, "API broker connection unavailable");
            }
        }
        let intake_tx = api::spawn_intake_batcher(
            repo.clone(),
            config.intake_batch_size,
            Duration::from_millis(config.intake_batch_timeout_ms.max(1)),
        );
        let api_context = api::AdminContext {
            replay_lock: Arc::new(tokio::sync::Mutex::new(())),
            metrics: Arc::clone(&operational_metrics),
            intake_breaker: intake_breaker.clone(),
            relay_breaker: relay_breaker.clone(),
            domain_event_relay_breaker: domain_event_relay_breaker.clone(),
            consumer_breaker: consumer_breaker.clone(),
            intake_tx,
            amqp_url: config.amqp_url.clone(),
            exchange: config.exchange_name.clone(),
            queue: config.queue_name.clone(),
            dlq: config.dlq_name.clone(),
        };
        let api_repo = repo.clone();
        let addr = config.api_addr.clone();
        tokio::spawn(async move {
            if let Err(err) = api::run(&addr, token, api_repo, api_context).await {
                warn!(error = %err, "API server exited with error");
            }
        });
        info!(addr = %config.api_addr, "API server started");
    } else {
        info!("API_TOKEN not set; API server disabled");
    }

    let writer_metrics = Arc::clone(&operational_metrics);
    let result: anyhow::Result<()> = tokio::select! {
        res = queue::run_single_writer(
            &config,
            repo.clone(),
            writer_metrics,
            consumer_breaker,
        ) => res.map_err(Into::into),
        _ = tokio::signal::ctrl_c() => {
            info!("shutdown signal received, exiting cleanly");
            Ok(())
        }
    };
    if let Err(err) = repo.release_writer_leadership().await {
        warn!(error = %err, "failed to release writer leadership during shutdown");
    }
    result
}
