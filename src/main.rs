use ledger_core::{api, outbox, queue, reconciliation};

use std::sync::Arc;
use std::time::Duration;

use sqlx::postgres::PgPoolOptions;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use ledger_core::config::Config;
use ledger_core::db::LedgerRepository;
use ledger_core::metrics::OperationalMetrics;
use ledger_core::resilience::{CircuitBreaker, WriterControl};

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
    anyhow::ensure!(
        config.relay_lease_ms > 0
            && config.relay_heartbeat_ms > 0
            && config.relay_heartbeat_ms < config.relay_lease_ms,
        "relay heartbeat must be positive and shorter than relay lease"
    );
    anyhow::ensure!(
        config.relay_max_publish_attempts > 0 && config.relay_confirm_timeout_ms > 0,
        "relay publish attempts and confirmation timeout must be positive"
    );
    if config.sequencing_enabled {
        anyhow::ensure!(
            config.sequence_buffer_max_count > 0 && config.sequence_buffer_max_bytes > 0,
            "sequenced reorder-buffer limits must be positive"
        );
    }
    info!(
        queue = %config.queue_name,
        dlq = %config.dlq_name,
        "starting ledger-core single-writer engine"
    );

    let pool = PgPoolOptions::new()
        .max_connections(5)
        .acquire_timeout(Duration::from_secs(5))
        .connect(&config.database_url)
        .await?;

    let repo = LedgerRepository::new_fenced(pool, Duration::from_millis(config.writer_lease_ms));
    repo.run_migrations().await?;
    info!("database migrations applied");
    let operational_metrics = Arc::new(OperationalMetrics::default());
    let circuit_breaker = CircuitBreaker::new(
        config.circuit_breaker_threshold,
        Duration::from_millis(config.circuit_breaker_reset_ms),
    );
    let writer_control = WriterControl::default();
    let relay_config = config.clone();
    let relay_repo = repo.clone();
    let relay_control = writer_control.clone();
    let relay_breaker = circuit_breaker.clone();
    tokio::spawn(async move {
        outbox::run_relay(relay_config, relay_repo, relay_control, relay_breaker).await;
    });
    if config.reconciliation_enabled {
        let reconciliation_repo = repo.clone();
        let reconciliation_control = writer_control.clone();
        let reconciliation_interval = Duration::from_millis(config.reconciliation_interval_ms);
        tokio::spawn(async move {
            reconciliation::run(
                reconciliation_repo,
                reconciliation_control,
                reconciliation_interval,
            )
            .await;
        });
    }

    if let Some(token) = config.api_token.clone() {
        let api_connection = match lapin::Connection::connect(
            &config.amqp_url,
            lapin::ConnectionProperties::default(),
        )
        .await
        {
            Ok(connection) => {
                let connection = Arc::new(connection);
                match connection.create_channel().await {
                    Ok(channel) => match queue::setup_topology(&channel, &config).await {
                        Ok(()) => Some(connection),
                        Err(err) => {
                            warn!(error = %err, "API topology initialization failed");
                            None
                        }
                    },
                    Err(err) => {
                        warn!(error = %err, "API channel creation failed");
                        None
                    }
                }
            }
            Err(err) => {
                warn!(error = %err, "API broker connection unavailable");
                None
            }
        };
        let api_context = api::AdminContext {
            connection: api_connection,
            replay_lock: Arc::new(tokio::sync::Mutex::new(())),
            metrics: Arc::clone(&operational_metrics),
            breaker: circuit_breaker.clone(),
            writer_control: writer_control.clone(),
            amqp_url: config.amqp_url.clone(),
            exchange: config.exchange_name.clone(),
            queue: config.queue_name.clone(),
            dlq: config.dlq_name.clone(),
            sequencing_enabled: config.sequencing_enabled,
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
            circuit_breaker,
            writer_control,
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
