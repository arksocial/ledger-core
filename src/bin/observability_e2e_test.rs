#[path = "../admin.rs"]
mod admin;
#[path = "../config.rs"]
mod config;
#[path = "../metrics.rs"]
mod metrics;

use lapin::{
    options::{
        BasicAckOptions, BasicGetOptions, BasicPublishOptions, ConfirmSelectOptions,
        QueueDeclareOptions, QueueDeleteOptions,
    },
    types::{AMQPValue, FieldTable},
    BasicProperties, Connection, ConnectionProperties,
};

use crate::config::Config;
use crate::metrics::OperationalMetrics;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    let config = Config::from_env();
    let connection = Connection::connect(&config.amqp_url, ConnectionProperties::default()).await?;
    let channel = connection.create_channel().await?;
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await?;

    let run_id = uuid::Uuid::now_v7().simple().to_string();
    let queue = format!("ledger.test.observability.{run_id}");
    let dlq = format!("{queue}.dlq");
    for name in [&queue, &dlq] {
        channel
            .queue_declare(
                name,
                QueueDeclareOptions {
                    auto_delete: true,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await?;
    }

    let _health = admin::check_broker_health(&config.amqp_url, &queue, &dlq).await?;
    let unavailable = admin::check_broker_health(
        "amqp://guest:guest@127.0.0.1:1/%2f",
        &queue,
        &dlq,
    )
    .await;
    anyhow::ensure!(
        unavailable.is_err(),
        "unavailable broker health check should fail"
    );

    let payload = b"observability-test";
    channel
        .basic_publish(
            "",
            &dlq,
            BasicPublishOptions::default(),
            payload,
            BasicProperties::default().with_delivery_mode(2),
        )
        .await?
        .await?;

    let before = admin::metrics(&channel, &queue, &dlq).await?;
    anyhow::ensure!(before.queue.messages == 0, "main queue should start empty");
    anyhow::ensure!(
        before.dlq.messages == 1,
        "DLQ should contain one test message"
    );

    let operational = OperationalMetrics::default();
    let replayed = admin::replay_dlq_with_callback(&channel, "", &queue, &dlq, 10, |count| {
        operational.command_replayed(count);
    })
    .await?;
    anyhow::ensure!(replayed == 1, "expected one replayed message");
    anyhow::ensure!(
        operational.snapshot().dlq_replayed == 1,
        "operational metrics should count the confirmed replay"
    );

    let after = admin::metrics(&channel, &queue, &dlq).await?;
    anyhow::ensure!(
        after.queue.messages == 1,
        "main queue should contain the replay"
    );
    anyhow::ensure!(after.dlq.messages == 0, "DLQ should be empty after replay");

    let message = channel
        .basic_get(&queue, BasicGetOptions::default())
        .await?
        .expect("replayed message should be available");
    let replay_marker = message
        .properties
        .headers()
        .as_ref()
        .and_then(|headers| headers.inner().get("x-ledger-replay"));
    anyhow::ensure!(
        matches!(replay_marker, Some(AMQPValue::Boolean(true))),
        "replayed message should carry the explicit replay marker"
    );
    anyhow::ensure!(message.data == payload, "replayed payload changed");
    message.ack(BasicAckOptions::default()).await?;

    let missing_queue = format!("{queue}.missing");
    channel
        .basic_publish(
            "",
            &dlq,
            BasicPublishOptions::default(),
            payload,
            BasicProperties::default().with_delivery_mode(2),
        )
        .await?
        .await?;
    let unroutable = admin::replay_dlq(&channel, "", &missing_queue, &dlq, 1).await;
    anyhow::ensure!(
        unroutable.is_err(),
        "unroutable replay should return an error"
    );

    let check_channel = connection.create_channel().await?;
    let after_unroutable = admin::metrics(&check_channel, &queue, &dlq).await?;
    anyhow::ensure!(
        after_unroutable.dlq.messages == 1,
        "unroutable replay should leave the original message in the DLQ"
    );

    check_channel
        .queue_delete(&queue, QueueDeleteOptions::default())
        .await?;
    check_channel
        .queue_delete(&dlq, QueueDeleteOptions::default())
        .await?;

    println!("queue_metrics=ok");
    println!("broker_health_check=ok");
    println!("confirmed_dlq_replay=ok");
    println!("replay_marker=ok");
    println!("operational_replay_metrics=ok");
    println!("unroutable_replay_preserves_dlq=ok");
    Ok(())
}
