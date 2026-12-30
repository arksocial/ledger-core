use ledger_core::config::Config;
use ledger_core::outbox::try_acquire_relay_guard;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    let config = Config::from_env();

    let first = try_acquire_relay_guard(&config.database_url).await?;
    anyhow::ensure!(first.is_some(), "first relay guard acquisition must succeed");

    let second = try_acquire_relay_guard(&config.database_url).await?;
    anyhow::ensure!(
        second.is_none(),
        "second relay guard must stand by while the first holds the lock"
    );

    drop(first);

    let third = try_acquire_relay_guard(&config.database_url).await?;
    anyhow::ensure!(
        third.is_some(),
        "guard acquisition must succeed after the leader disconnects"
    );

    println!("relay_guard_exclusive=ok");
    println!("relay_guard_release_on_disconnect=ok");
    Ok(())
}
