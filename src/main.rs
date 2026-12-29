mod admin;
mod api;
mod commands;
mod config;
mod db;
mod domain;
mod error;
mod metrics;
mod outbox;
mod queue;
mod reconciliation;
mod reports;
mod resilience;

use std::sync::Arc;
use std::time::Duration;

use sqlx::postgres::PgPoolOptions;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use crate::config::Config;
use crate::db::LedgerRepository;
use crate::metrics::OperationalMetrics;
use crate::resilience::{CircuitBreaker, WriterControl};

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

    let repo = LedgerRepository::new(pool);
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
        let api_metrics = Arc::clone(&operational_metrics);
        let api_breaker = circuit_breaker.clone();
        let api_writer_control = writer_control.clone();
        let api_repo = repo.clone();
        let addr = config.api_addr.clone();
        let exchange = config.exchange_name.clone();
        let queue_name = config.queue_name.clone();
        let dlq_name = config.dlq_name.clone();
        let amqp_url = config.amqp_url.clone();
        tokio::spawn(async move {
            if let Err(err) = api::run(
                &addr,
                token,
                api_repo,
                api_connection,
                api_metrics,
                api_breaker,
                api_writer_control,
                exchange,
                queue_name,
                dlq_name,
                amqp_url,
            )
            .await
            {
                warn!(error = %err, "API server exited with error");
            }
        });
        info!(addr = %config.api_addr, "API server started");
    } else {
        info!("API_TOKEN not set; API server disabled");
    }

    let writer_metrics = Arc::clone(&operational_metrics);
    tokio::select! {
        res = queue::run_single_writer(
            &config,
            repo,
            writer_metrics,
            circuit_breaker,
            writer_control,
        ) => {
            if let Err(err) = res {
                warn!(error = %err, "single-writer loop exited with error");
                return Err(err.into());
            }
        }
        _ = tokio::signal::ctrl_c() => {
            info!("shutdown signal received, exiting cleanly");
        }
    }

    Ok(())
}
