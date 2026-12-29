mod admin;
mod api;
mod config;
mod db;
mod domain;
mod error;
mod metrics;
mod queue;
mod reports;

use std::sync::Arc;
use std::time::Duration;

use sqlx::postgres::PgPoolOptions;
use tracing::{info, warn};
use tracing_subscriber::EnvFilter;

use crate::config::Config;
use crate::db::LedgerRepository;
use crate::metrics::OperationalMetrics;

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

    if let Some(token) = config.api_token.clone() {
        match lapin::Connection::connect(&config.amqp_url, lapin::ConnectionProperties::default())
            .await
        {
            Ok(connection) => {
                let connection = Arc::new(connection);
                let channel = connection.create_channel().await?;
                queue::setup_topology(&channel, &config).await?;
                let api_connection = Arc::clone(&connection);
                let api_metrics = Arc::clone(&operational_metrics);
                let api_repo = repo.clone();
                let addr = config.api_addr.clone();
                let exchange = config.exchange_name.clone();
                let queue_name = config.queue_name.clone();
                let dlq_name = config.dlq_name.clone();
                tokio::spawn(async move {
                    let _connection = connection;
                    if let Err(err) = api::run(
                        &addr,
                        token,
                        api_repo,
                        channel,
                        api_connection,
                        api_metrics,
                        exchange,
                        queue_name,
                        dlq_name,
                    )
                    .await
                    {
                        warn!(error = %err, "API server exited with error");
                    }
                });
                info!(addr = %config.api_addr, "API server started");
            }
            Err(err) => warn!(error = %err, "API server disabled: AMQP connection failed"),
        }
    } else {
        info!("API_TOKEN not set; API server disabled");
    }

    let writer_metrics = Arc::clone(&operational_metrics);
    tokio::select! {
        res = queue::run_single_writer(&config, repo, writer_metrics) => {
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
