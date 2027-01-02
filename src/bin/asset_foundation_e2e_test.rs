use std::time::Duration;

use sqlx::{postgres::PgPoolOptions, Row};
use uuid::Uuid;

use ledger_core::config::Config;
use ledger_core::db::LedgerRepository;
use ledger_core::domain::{CreateAccountCmd, EntryInput, PostTransactionCmd};

fn legacy_currency(run_id: Uuid, offset: usize) -> String {
    run_id.as_bytes()[offset..offset + 3]
        .iter()
        .map(|byte| char::from(b'A' + (*byte % 26)))
        .collect()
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

    let run_id = Uuid::now_v7();
    let run_key = run_id.simple().to_string();
    let currency = legacy_currency(run_id, 0);
    let direct_approval_currency = legacy_currency(run_id, 3);
    let asset_code = format!("asset-foundation:{run_key}");
    let account_a = format!("asset-foundation:a:{run_key}");
    let account_b = format!("asset-foundation:b:{run_key}");

    let mapping_exists: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM legacy_asset_mappings WHERE legacy_currency = $1)",
    )
    .bind(&currency)
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(!mapping_exists, "test currency mapping already exists");

    let asset_id: Uuid = sqlx::query_scalar(
        "INSERT INTO assets (code, asset_type, unit_exponent, status)
         VALUES ($1, 'currency', NULL, 'needs_review')
         RETURNING id",
    )
    .bind(&asset_code)
    .fetch_one(&pool)
    .await?;

    let asset_row = sqlx::query("SELECT status, unit_exponent FROM assets WHERE id = $1")
        .bind(asset_id)
        .fetch_one(&pool)
        .await?;
    let status: String = asset_row.get("status");
    let exponent: Option<i32> = asset_row.get("unit_exponent");
    anyhow::ensure!(status == "needs_review", "asset should start under review");
    anyhow::ensure!(exponent.is_none(), "asset precision must not be guessed");

    let activate_without_precision =
        sqlx::query("UPDATE assets SET status = 'active' WHERE id = $1")
            .bind(asset_id)
            .execute(&pool)
            .await;
    anyhow::ensure!(
        activate_without_precision.is_err(),
        "active asset without precision must be rejected"
    );

    let direct_approval = sqlx::query(
        "INSERT INTO legacy_asset_mappings
         (legacy_currency, asset_id, status, reviewed_by, reviewed_at, review_reason)
         VALUES ($1, $2, 'approved', 'asset-foundation-test', NOW(), 'test approval')",
    )
    .bind(&direct_approval_currency)
    .bind(asset_id)
    .execute(&pool)
    .await;
    anyhow::ensure!(
        direct_approval.is_err(),
        "direct approved mapping must require an active asset"
    );

    sqlx::query(
        "INSERT INTO legacy_asset_mappings (legacy_currency, asset_id, review_reason)
         VALUES ($1, $2, 'asset foundation test')",
    )
    .bind(&currency)
    .bind(asset_id)
    .execute(&pool)
    .await?;

    let mapping_row =
        sqlx::query("SELECT status, reviewed_by, reviewed_at FROM legacy_asset_mappings WHERE legacy_currency = $1")
            .bind(&currency)
            .fetch_one(&pool)
            .await?;
    let mapping_status: String = mapping_row.get("status");
    let reviewed_by: Option<String> = mapping_row.get("reviewed_by");
    let reviewed_at: Option<chrono::DateTime<chrono::Utc>> = mapping_row.get("reviewed_at");
    anyhow::ensure!(
        mapping_status == "needs_review",
        "mapping should start under review"
    );
    anyhow::ensure!(
        reviewed_by.is_none() && reviewed_at.is_none(),
        "unreviewed mapping must not have approval metadata"
    );

    let approve_before_active = sqlx::query(
        "UPDATE legacy_asset_mappings
         SET status = 'approved', reviewed_by = 'asset-foundation-test',
             reviewed_at = NOW(), review_reason = 'test approval'
         WHERE legacy_currency = $1",
    )
    .bind(&currency)
    .execute(&pool)
    .await;
    anyhow::ensure!(
        approve_before_active.is_err(),
        "unreviewed asset must not be approved for a legacy mapping"
    );

    let account_a_id = repo
        .create_account(&CreateAccountCmd {
            code: account_a.clone(),
            currency: currency.clone(),
            allow_negative: true,
        })
        .await?;
    let account_b_id = repo
        .create_account(&CreateAccountCmd {
            code: account_b.clone(),
            currency: currency.clone(),
            allow_negative: true,
        })
        .await?;
    let posted = repo
        .post_transaction(&PostTransactionCmd {
            idempotency_key: format!("asset-foundation:tx:{run_key}"),
            currency: currency.clone(),
            description: String::new(),
            metadata: serde_json::json!({}),
            expires_at: None,
            entries: vec![
                EntryInput {
                    account_code: account_a.clone(),
                    amount: 100,
                },
                EntryInput {
                    account_code: account_b.clone(),
                    amount: -100,
                },
            ],
        })
        .await?;
    let entry_ids: Vec<i64> =
        sqlx::query_scalar("SELECT id FROM entries WHERE transaction_id = $1 ORDER BY id")
            .bind(posted.transaction_id)
            .fetch_all(&pool)
            .await?;
    anyhow::ensure!(entry_ids.len() == 2, "expected two posted entries");

    let mapping_before_active =
        sqlx::query("INSERT INTO account_asset_mappings (account_id, asset_id) VALUES ($1, $2)")
            .bind(account_a_id)
            .bind(asset_id)
            .execute(&pool)
            .await;
    anyhow::ensure!(
        mapping_before_active.is_err(),
        "unreviewed asset must not be used in account mappings"
    );

    let entry_mapping_before_active = sqlx::query(
        "INSERT INTO entry_asset_mappings (entry_id, asset_id, balance_group)
         VALUES ($1, $2, 'legacy')",
    )
    .bind(entry_ids[0])
    .bind(asset_id)
    .execute(&pool)
    .await;
    anyhow::ensure!(
        entry_mapping_before_active.is_err(),
        "unreviewed asset must not be used in entry mappings"
    );

    sqlx::query("UPDATE assets SET unit_exponent = 2, status = 'active' WHERE id = $1")
        .bind(asset_id)
        .execute(&pool)
        .await?;

    let change_reviewed_precision =
        sqlx::query("UPDATE assets SET unit_exponent = 3 WHERE id = $1")
            .bind(asset_id)
            .execute(&pool)
            .await;
    anyhow::ensure!(
        change_reviewed_precision.is_err(),
        "reviewed asset precision must be immutable"
    );

    let change_asset_identity = sqlx::query("UPDATE assets SET code = $1 WHERE id = $2")
        .bind(format!("asset-foundation:changed:{run_key}"))
        .bind(asset_id)
        .execute(&pool)
        .await;
    anyhow::ensure!(
        change_asset_identity.is_err(),
        "asset identity must be immutable"
    );

    let mapping_without_approval =
        sqlx::query("INSERT INTO account_asset_mappings (account_id, asset_id) VALUES ($1, $2)")
            .bind(account_a_id)
            .bind(asset_id)
            .execute(&pool)
            .await;
    anyhow::ensure!(
        mapping_without_approval.is_err(),
        "active asset without an approved legacy mapping must not be used"
    );

    let entry_mapping_without_approval = sqlx::query(
        "INSERT INTO entry_asset_mappings (entry_id, asset_id, balance_group)
         VALUES ($1, $2, 'legacy')",
    )
    .bind(entry_ids[0])
    .bind(asset_id)
    .execute(&pool)
    .await;
    anyhow::ensure!(
        entry_mapping_without_approval.is_err(),
        "active asset without an approved legacy mapping must not be used in entries"
    );

    sqlx::query(
        "UPDATE legacy_asset_mappings
         SET status = 'approved', reviewed_by = 'asset-foundation-test',
             reviewed_at = NOW(), review_reason = 'test approval'
         WHERE legacy_currency = $1",
    )
    .bind(&currency)
    .execute(&pool)
    .await?;

    let change_approved_mapping = sqlx::query(
        "UPDATE legacy_asset_mappings SET review_reason = 'changed' WHERE legacy_currency = $1",
    )
    .bind(&currency)
    .execute(&pool)
    .await;
    anyhow::ensure!(
        change_approved_mapping.is_err(),
        "approved legacy mapping must be immutable"
    );

    sqlx::query("INSERT INTO account_asset_mappings (account_id, asset_id) VALUES ($1, $2)")
        .bind(account_a_id)
        .bind(asset_id)
        .execute(&pool)
        .await?;
    for entry_id in &entry_ids {
        sqlx::query(
            "INSERT INTO entry_asset_mappings (entry_id, asset_id, balance_group)
             VALUES ($1, $2, 'legacy')",
        )
        .bind(*entry_id)
        .bind(asset_id)
        .execute(&pool)
        .await?;
    }

    let change_entry_mapping = sqlx::query(
        "UPDATE entry_asset_mappings SET balance_group = 'changed' WHERE entry_id = $1",
    )
    .bind(entry_ids[0])
    .execute(&pool)
    .await;
    anyhow::ensure!(
        change_entry_mapping.is_err(),
        "entry asset mappings must be append-only"
    );

    let balance_a: i64 = sqlx::query_scalar("SELECT balance FROM accounts WHERE id = $1")
        .bind(account_a_id)
        .fetch_one(&pool)
        .await?;
    let balance_b: i64 = sqlx::query_scalar("SELECT balance FROM accounts WHERE id = $1")
        .bind(account_b_id)
        .fetch_one(&pool)
        .await?;
    anyhow::ensure!(
        balance_a == 100 && balance_b == -100,
        "legacy balances changed"
    );

    let entry_currency: String =
        sqlx::query_scalar("SELECT currency::text FROM entries WHERE id = $1")
            .bind(entry_ids[0])
            .fetch_one(&pool)
            .await?;
    anyhow::ensure!(entry_currency == currency, "legacy entry currency changed");

    let posted_asset_columns: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.columns
         WHERE table_schema = current_schema()
           AND table_name IN ('accounts', 'entries', 'transactions')
           AND column_name = 'asset_id'",
    )
    .fetch_one(&pool)
    .await?;
    anyhow::ensure!(
        posted_asset_columns == 0,
        "expand-only migration must not alter posted table columns"
    );

    println!("asset_foundation_e2e_test=ok");
    Ok(())
}
