use std::time::Duration;

use sqlx::Row;
use tracing::{error, warn};

use crate::db::LedgerRepository;
use crate::reports;

pub async fn run(repo: LedgerRepository, interval: Duration) {
    loop {
        tokio::time::sleep(interval).await;
        if let Err(err) = check_once(&repo).await {
            warn!(error = %err, "reconciliation check failed; writer paused");
        }
    }
}

pub async fn check_once(repo: &LedgerRepository) -> anyhow::Result<bool> {
    let result = check_once_inner(repo).await;
    if result.is_err() {
        pause_writer(repo, "reconciliation check failed").await;
    }
    result
}

async fn pause_writer(repo: &LedgerRepository, reason: &str) {
    if let Err(err) = repo.pause_writer(reason).await {
        error!(error = %err, "failed to persist writer pause");
    }
}

async fn check_once_inner(repo: &LedgerRepository) -> anyhow::Result<bool> {
    let rows = sqlx::query(
        r#"
        SELECT currency::text AS currency FROM (
            SELECT currency::text FROM accounts
            UNION
            SELECT currency::text FROM entries
        ) AS currencies
        ORDER BY currency
        "#,
    )
    .fetch_all(repo.pool())
    .await?;
    let mut clean = true;
    for row in rows {
        let currency: String = row.get("currency");
        let report = match tokio::time::timeout(
            Duration::from_secs(10),
            reports::trial_balance(repo.pool(), &currency),
        )
        .await
        {
            Ok(report) => report?,
            Err(_) => {
                pause_writer(repo, "reconciliation timed out").await;
                error!(currency = %currency, "reconciliation timed out; writer paused");
                clean = false;
                continue;
            }
        };
        if !report.reconciled {
            pause_writer(repo, "reconciliation drift detected").await;
            error!(currency = %currency, "reconciliation drift detected; writer paused");
            clean = false;
        }
    }
    Ok(clean)
}
