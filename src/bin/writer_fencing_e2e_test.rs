use std::time::Duration;

use sqlx::{postgres::PgPoolOptions, PgPool};
use uuid::Uuid;

use ledger_core::config::Config;
use ledger_core::db::LedgerRepository;
use ledger_core::domain::{CreateAccountCmd, EntryInput, PostTransactionCmd};
use ledger_core::error::LedgerError;

fn account(code: String) -> CreateAccountCmd {
    CreateAccountCmd {
        code,
        currency: "USD".into(),
        allow_negative: true,
    }
}

async fn fence_token(pool: &PgPool) -> anyhow::Result<i64> {
    Ok(
        sqlx::query_scalar("SELECT fence_token FROM writer_leadership WHERE singleton = 1")
            .fetch_one(pool)
            .await?,
    )
}

async fn expire_lease(pool: &PgPool, owner: Uuid) -> anyhow::Result<()> {
    let updated = sqlx::query(
        "UPDATE writer_leadership SET expires_at = clock_timestamp() - INTERVAL '1 second' WHERE singleton = 1 AND owner_id = $1",
    )
    .bind(owner)
    .execute(pool)
    .await?;
    anyhow::ensure!(updated.rows_affected() == 1, "leadership row was not found");
    Ok(())
}

async fn wait_for_leadership_lock(pool: &PgPool) -> anyhow::Result<()> {
    for _ in 0..100 {
        match sqlx::query(
            "SELECT singleton FROM writer_leadership WHERE singleton = 1 FOR UPDATE NOWAIT",
        )
        .execute(pool)
        .await
        {
            Ok(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("55P03") => {
                return Ok(());
            }
            Err(error) => return Err(error.into()),
        }
    }
    Err(anyhow::anyhow!(
        "writer did not hold the leadership row lock"
    ))
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    let config = Config::from_env();
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .acquire_timeout(Duration::from_secs(5))
        .connect(&config.database_url)
        .await?;
    let repo = LedgerRepository::new_unfenced(pool.clone());
    repo.run_migrations().await?;
    anyhow::ensure!(
        LedgerRepository::new(pool.clone()).is_fenced(),
        "the default repository constructor must enable fencing"
    );
    anyhow::ensure!(!repo.is_fenced(), "explicit test mode must be unfenced");

    let run_id = Uuid::now_v7().simple().to_string();
    let first = LedgerRepository::new_fenced(pool.clone(), Duration::from_secs(2));
    let second = LedgerRepository::new_fenced(pool.clone(), Duration::from_secs(2));
    let first_owner = first.writer_owner_id().expect("first owner missing");
    let second_owner = second.writer_owner_id().expect("second owner missing");
    anyhow::ensure!(first_owner != second_owner, "writer identities must differ");

    let mut acquisition_attempts = 0;
    loop {
        match first.acquire_writer_leadership().await {
            Ok(()) => break,
            Err(LedgerError::WriterNotLeader) if acquisition_attempts < 100 => {
                acquisition_attempts += 1;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(error) => return Err(error.into()),
        }
    }
    let initial_token = fence_token(&pool).await?;
    let error = second
        .acquire_writer_leadership()
        .await
        .expect_err("a second writer must not acquire an unexpired lease");
    anyhow::ensure!(
        matches!(error, LedgerError::WriterNotLeader),
        "unexpected contender error: {error}"
    );
    println!("initial_leadership=ok");

    expire_lease(&pool, first_owner).await?;
    let stale_error = first
        .create_account(&account(format!("fencing:expired:{run_id}")))
        .await
        .expect_err("an expired owner must not write without election");
    anyhow::ensure!(
        matches!(stale_error, LedgerError::WriterFenced),
        "unexpected expired-owner error: {stale_error}"
    );
    println!("expired_owner_write_rejected=ok");

    second.acquire_writer_leadership().await?;
    let takeover_token = fence_token(&pool).await?;
    anyhow::ensure!(
        takeover_token > initial_token,
        "leadership takeover must advance the fencing token"
    );
    let fenced_error = first
        .create_account(&account(format!("fencing:stale:{run_id}")))
        .await
        .expect_err("a stale writer must not write after takeover");
    anyhow::ensure!(
        fenced_error.is_writer_leadership(),
        "unexpected stale-writer error: {fenced_error}"
    );
    let stale_accounts: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM accounts WHERE code = $1")
        .bind(format!("fencing:stale:{run_id}"))
        .fetch_one(&pool)
        .await?;
    anyhow::ensure!(stale_accounts == 0, "stale writer committed an account");
    println!("stale_writer_fenced=ok");

    second.release_writer_leadership().await?;
    first.acquire_writer_leadership().await?;
    let reacquired_token = fence_token(&pool).await?;
    anyhow::ensure!(
        reacquired_token > takeover_token,
        "release and reacquisition must advance the fencing token"
    );
    first.release_writer_leadership().await?;
    println!("release_and_reacquire=ok");

    let mut tasks = Vec::new();
    for _ in 0..6 {
        let candidate = LedgerRepository::new_fenced(pool.clone(), Duration::from_secs(5));
        tasks.push(tokio::spawn(async move {
            let result = candidate.acquire_writer_leadership().await;
            (candidate, result)
        }));
    }
    let mut leaders = Vec::new();
    let mut followers = Vec::new();
    for task in tasks {
        let (candidate, result) = task.await?;
        match result {
            Ok(()) => leaders.push(candidate),
            Err(error) => {
                anyhow::ensure!(
                    matches!(error, LedgerError::WriterNotLeader),
                    "unexpected simultaneous-start error: {error}"
                );
                followers.push(candidate);
            }
        }
    }
    anyhow::ensure!(leaders.len() == 1, "exactly one leader must win");
    let leader = &leaders[0];
    leader
        .create_account(&account(format!("fencing:leader:{run_id}")))
        .await?;
    for (index, follower) in followers.iter().enumerate() {
        let error = follower
            .create_account(&account(format!("fencing:follower:{index}:{run_id}")))
            .await
            .expect_err("a follower must not mutate the ledger");
        anyhow::ensure!(
            error.is_writer_leadership(),
            "unexpected follower write error: {error}"
        );
    }
    leaders[0].release_writer_leadership().await?;
    println!("simultaneous_startup=ok");

    let commit_a = format!("fencing:commit:a:{run_id}");
    let commit_b = format!("fencing:commit:b:{run_id}");
    for code in [&commit_a, &commit_b] {
        repo.create_account(&account(code.clone())).await?;
    }
    let commit_writer = LedgerRepository::new_fenced(pool.clone(), Duration::from_secs(5));
    commit_writer.acquire_writer_leadership().await?;
    let mut blocker = pool.begin().await?;
    sqlx::query("SELECT id FROM accounts WHERE code = $1 FOR UPDATE")
        .bind(&commit_a)
        .fetch_one(&mut *blocker)
        .await?;
    let commit_key = format!("fencing:commit:tx:{run_id}");
    let command = PostTransactionCmd {
        idempotency_key: commit_key.clone(),
        currency: "USD".into(),
        description: String::new(),
        metadata: serde_json::json!({}),
        expires_at: None,
        entries: vec![
            EntryInput {
                account_code: commit_a.clone(),
                amount: 100,
            },
            EntryInput {
                account_code: commit_b.clone(),
                amount: -100,
            },
        ],
    };
    let task_writer = commit_writer.clone();
    let task = tokio::spawn(async move { task_writer.post_transaction(&command).await });
    wait_for_leadership_lock(&pool).await?;
    tokio::time::sleep(Duration::from_millis(5_500)).await;
    blocker.commit().await?;
    let result = tokio::time::timeout(Duration::from_secs(5), task).await??;
    commit_writer.release_writer_leadership().await?;
    let error = result.expect_err("an expired write must not commit");
    anyhow::ensure!(
        matches!(error, LedgerError::WriterFenced),
        "unexpected commit-time fencing error: {error}"
    );
    let committed: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM transactions WHERE idempotency_key = $1")
            .bind(&commit_key)
            .fetch_one(&pool)
            .await?;
    anyhow::ensure!(committed == 0, "expired write committed a transaction");
    println!("commit_time_lease_expiry=ok");
    println!("writer_fencing_e2e_test=ok");

    Ok(())
}
