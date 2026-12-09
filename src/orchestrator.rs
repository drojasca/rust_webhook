use lapin::{
    options::{
        BasicPublishOptions, ExchangeDeclareOptions, QueueBindOptions,
        QueueDeclareOptions,
    },
    types::{AMQPValue, FieldTable},
    BasicProperties, Channel, ExchangeKind,
};
use sqlx::{postgres::PgListener, Pool, Postgres};
use std::error::Error;
use std::time::Duration;
use tokio::time::{self, MissedTickBehavior};

use crate::{db_queries::get_new_deliveries, request_processor_util};

#[derive(serde::Serialize)]
pub(crate) struct EventMessage {
    #[serde(rename = "deliveryId")]
    delivery_id: String,
}

pub(crate) async fn run(
    pool: Pool<Postgres>,
    db_url: &str,
) -> Result<(), Box<dyn Error>> {
    let channel = initialize_rabbitmq().await?;
    let mut listener = PgListener::connect(db_url).await?;
    println!("Producer Ready!");
    // Subscribe to one or more channels
    listener.listen("outbox_change").await?;
    let mut ticker = time::interval(Duration::from_secs(2));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);

    loop {
        ticker.tick().await;
        let deliveries = get_new_deliveries(&pool).await?;
        for delivery in deliveries {
            println!(
                "deliveryId: {}, lock_id: {}",
                delivery.delivery_id, delivery.lock_id
            );

            let mut headers = FieldTable::default();
            headers.insert("x-attempt".into(), AMQPValue::LongInt(1));

            let properties = BasicProperties::default().with_headers(headers);
            let message = EventMessage {
                delivery_id: delivery.delivery_id.to_string(),
            };

            let payload = serde_json::to_vec(&message)?;
            channel
                .basic_publish(
                    "events.exchange".into(),
                    "event".into(),
                    BasicPublishOptions::default(),
                    &payload,
                    properties,
                )
                .await?; // TODO: error handling, update db
        }
    }
}

async fn initialize_rabbitmq() -> Result<Channel, Box<dyn Error>> {
    let channel = request_processor_util::initialize_rabbitmq().await?;
    // TODO: cleanup
    // 1. Declare the Dead Letter Exchange (DLX)
    channel
        .exchange_declare(
            "events.dlx".into(),
            ExchangeKind::Direct,
            ExchangeDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;

    // 2. Declare the Dead Letter Queue (DLQ) and bind it to the DLX
    channel
        .queue_declare(
            "events.dlq".into(),
            QueueDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;

    channel
        .queue_bind(
            "events.dlq".into(),
            "events.dlx".into(),
            "event.failed".into(), // Routing key for dead-lettered messages
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await?;

    let mut event_queue_args = FieldTable::default();
    event_queue_args.insert(
        "x-dead-letter-exchange".into(),
        AMQPValue::LongString("events.dlx".into()),
    );
    // Optional: overrides the original routing key when dead-lettered
    event_queue_args.insert(
        "x-dead-letter-routing-key".into(),
        AMQPValue::LongString("event.failed".into()),
    );

    let mut event_retry_queue_args = FieldTable::default();
    event_retry_queue_args.insert(
        "x-dead-letter-exchange".into(),
        AMQPValue::LongString("events.exchange".into()),
    );

    event_retry_queue_args.insert(
        "x-dead-letter-routing-key".into(),
        AMQPValue::LongString("event".into()),
    );

    event_retry_queue_args
        .insert("x-message-ttl".into(), AMQPValue::LongUInt(1_000));

    channel
        .exchange_declare(
            "events.exchange".into(),
            ExchangeKind::Direct,
            ExchangeDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;

    let _event_queue = channel
        .queue_declare(
            "events.queue".into(),
            QueueDeclareOptions::durable(),
            event_queue_args,
        )
        .await?;

    channel
        .queue_bind(
            "events.queue".into(),
            "events.exchange".into(),
            "event".into(),
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await?;

    let _event_retry_queue = channel
        .queue_declare(
            "events.retry.queue".into(),
            QueueDeclareOptions::durable(),
            event_retry_queue_args,
        )
        .await?;

    channel
        .queue_bind(
            "events.retry.queue".into(),
            "events.exchange".into(),
            "events.retry".into(),
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await?;
    Ok(channel)
}
