use std::time::Duration;

use sqlx::Row;
use tracing::{error, warn};

use crate::db::LedgerRepository;
use crate::reports;
use crate::resilience::WriterControl;

pub async fn run(repo: LedgerRepository, control: WriterControl, interval: Duration) {
    loop {
        tokio::time::sleep(interval).await;
        if let Err(err) = check_once(&repo, &control).await {
            control.pause();
            warn!(error = %err, "reconciliation check failed; writer paused");
        }
    }
}

pub async fn check_once(repo: &LedgerRepository, control: &WriterControl) -> anyhow::Result<bool> {
    let result = check_once_inner(repo, control).await;
    if result.is_err() {
        control.pause();
    }
    result
}

async fn check_once_inner(repo: &LedgerRepository, control: &WriterControl) -> anyhow::Result<bool> {
    let rows =
        sqlx::query("SELECT DISTINCT currency::text AS currency FROM accounts ORDER BY currency")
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
                control.pause();
                error!(currency = %currency, "reconciliation timed out; writer paused");
                clean = false;
                continue;
            }
        };
        if !report.reconciled {
            control.pause();
            error!(currency = %currency, "reconciliation drift detected; writer paused");
            clean = false;
        }
    }
    Ok(clean)
}
