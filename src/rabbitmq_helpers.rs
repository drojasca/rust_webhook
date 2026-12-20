use lapin::{
    message::Delivery,
    options::{
        BasicAckOptions, BasicConsumeOptions, BasicNackOptions,
        BasicPublishOptions, ConfirmSelectOptions, ExchangeDeclareOptions,
        QueueBindOptions, QueueDeclareOptions,
    },
    types::{AMQPValue, FieldTable},
    BasicProperties, Channel, Connection, ConnectionProperties, Consumer,
    ExchangeKind,
};
use std::error::Error;
use std::io;

pub(crate) const EVENTS_DLX: &str = "events.dlx";
pub(crate) const EVENTS_EXCHANGE: &str = "events.exchange";

pub(crate) const MAX_ATTEMPTS: i32 = 3;

const EVENTS_DLQ: &str = "events.dlq";
pub(crate) const EVENTS_QUEUE: &str = "events.queue";
const EVENTS_RETRY_QUEUE: &str = "events.retry.queue";

pub(crate) const EVENT_ROUTING_KEY: &str = "event";
const EVENT_FAILED_ROUTING_KEY: &str = "event.failed";
pub(crate) const EVENTS_RETRY_ROUTING_KEY: &str = "events.retry";

pub(crate) async fn nack_delivery(delivery: &Delivery, context: &str) {
    if let Err(err) = delivery.nack(BasicNackOptions::default()).await {
        tracing::error!("Failed to reject message after {context}: {err}");
    }
}

pub(crate) async fn ack_delivery(delivery: &Delivery, context: &str) {
    if let Err(err) = delivery.ack(BasicAckOptions::default()).await {
        tracing::error!("Failed to acknowledge message after {context}: {err}");
    }
}

pub(crate) async fn create_event_consumer(
    channel: &Channel,
    consumer_tag: String,
) -> Result<Consumer, Box<dyn Error>> {
    let consumer = channel
        .basic_consume(
            EVENTS_QUEUE.into(),
            consumer_tag.into(),
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
        .await?;

    Ok(consumer)
}

pub(crate) fn get_attempt(headers: Option<&FieldTable>) -> Option<i32> {
    let headers = headers?;

    match headers.inner().get("x-attempt") {
        Some(AMQPValue::LongInt(attempt)) => {
            tracing::info!("Attempt: {attempt}");
            Some(*attempt)
        }
        Some(other) => {
            tracing::warn!("Unexpected x-attempt header value: {other:?}");
            None
        }
        None => {
            tracing::warn!("Message has no x-attempt header");
            None
        }
    }
}

pub(crate) async fn initialize_rabbitmq() -> Result<Channel, Box<dyn Error>> {
    let connection = Connection::connect(
        "amqp://guest:guest@rabbitmq:5672",
        ConnectionProperties::default(),
    )
    .await?;
    let channel = connection.create_channel().await?;
    setup_queues(&channel).await?;
    channel
        .confirm_select(ConfirmSelectOptions::default())
        .await?;
    println!("Initialized rabbitmq!");
    Ok(channel)
}

pub(crate) async fn publish_to_exchange(
    channel: &Channel,
    exchange_name: &str,
    routing_key: &str,
    attempt: i32,
    payload: &[u8],
) -> Result<(), Box<dyn Error>> {
    let mut headers = FieldTable::default();
    headers.insert("x-attempt".into(), AMQPValue::LongInt(attempt));
    let properties = BasicProperties::default().with_headers(headers);

    let confirmation = channel
        .basic_publish(
            exchange_name.into(),
            routing_key.into(),
            BasicPublishOptions::default(),
            payload,
            properties,
        )
        .await?
        .await?;

    match confirmation {
        lapin::Confirmation::Ack(_) => Ok(()),
        lapin::Confirmation::Nack(_) => Err(io::Error::other(format!(
            "RabbitMQ negatively acknowledged publish to exchange {exchange_name:?} with routing key {routing_key:?}"
        ))
        .into()),
        lapin::Confirmation::NotRequested => Err(io::Error::other(
            "RabbitMQ publisher confirmation was not requested",
        )
        .into()),
    }
}

pub(crate) enum EventPublishMode {
    New,
    Retry,
}

pub(crate) async fn publish_event_message(
    channel: &Channel,
    mode: EventPublishMode,
    attempt: i32,
    payload: &[u8],
) -> Result<(), Box<dyn Error>> {
    let routing_key = match mode {
        EventPublishMode::New => EVENT_ROUTING_KEY,
        EventPublishMode::Retry => EVENTS_RETRY_ROUTING_KEY,
    };

    publish_to_exchange(channel, EVENTS_EXCHANGE, routing_key, attempt, payload)
        .await
}

pub(crate) async fn publish_retry_message(
    channel: &Channel,
    delivery: &Delivery,
    attempt: i32,
) -> () {
    match publish_event_message(
        channel,
        EventPublishMode::Retry,
        attempt + 1,
        &delivery.data,
    )
    .await
    .map_err(|err| err.to_string())
    {
        Ok(()) => ack_delivery(delivery, "retry publish").await,
        Err(err) => {
            tracing::error!("Failed to write message back: {err}");
            nack_delivery(delivery, "retry publish failed").await;
        }
    }
}

pub(crate) async fn setup_queues(
    channel: &Channel,
) -> Result<(), Box<dyn Error>> {
    setup_exchanges(channel).await?;
    setup_dead_letter_queue(channel).await?;
    setup_event_queue(channel).await?;
    setup_retry_queue(channel).await?;
    Ok(())
}

async fn setup_exchanges(channel: &Channel) -> Result<(), Box<dyn Error>> {
    create_exchange(channel, EVENTS_DLX).await?;
    create_exchange(channel, EVENTS_EXCHANGE).await?;

    Ok(())
}

async fn setup_dead_letter_queue(
    channel: &Channel,
) -> Result<(), Box<dyn Error>> {
    create_queue(
        channel,
        EVENTS_DLQ,
        QueueDeclareOptions {
            durable: true,
            ..Default::default()
        },
        FieldTable::default(),
    )
    .await?;
    bind_queue(channel, EVENTS_DLX, EVENTS_DLQ, EVENT_FAILED_ROUTING_KEY)
        .await?;
    Ok(())
}

async fn setup_event_queue(channel: &Channel) -> Result<(), Box<dyn Error>> {
    let mut event_queue_args = FieldTable::default();
    event_queue_args.insert(
        "x-dead-letter-exchange".into(),
        AMQPValue::LongString(EVENTS_DLX.into()),
    );
    event_queue_args.insert(
        "x-dead-letter-routing-key".into(),
        AMQPValue::LongString(EVENT_FAILED_ROUTING_KEY.into()),
    );

    create_queue(
        channel,
        EVENTS_QUEUE,
        QueueDeclareOptions::durable(),
        event_queue_args,
    )
    .await?;
    bind_queue(channel, EVENTS_EXCHANGE, EVENTS_QUEUE, EVENT_ROUTING_KEY)
        .await?;
    Ok(())
}

async fn setup_retry_queue(channel: &Channel) -> Result<(), Box<dyn Error>> {
    let mut event_retry_queue_args = FieldTable::default();
    event_retry_queue_args.insert(
        "x-dead-letter-exchange".into(),
        AMQPValue::LongString(EVENTS_EXCHANGE.into()),
    );
    event_retry_queue_args.insert(
        "x-dead-letter-routing-key".into(),
        AMQPValue::LongString(EVENT_ROUTING_KEY.into()),
    );
    event_retry_queue_args
        .insert("x-message-ttl".into(), AMQPValue::LongUInt(1_000));

    create_queue(
        channel,
        EVENTS_RETRY_QUEUE,
        QueueDeclareOptions::durable(),
        event_retry_queue_args,
    )
    .await?;
    bind_queue(
        channel,
        EVENTS_EXCHANGE,
        EVENTS_RETRY_QUEUE,
        EVENTS_RETRY_ROUTING_KEY,
    )
    .await?;
    Ok(())
}

async fn create_exchange(
    channel: &Channel,
    exchange_name: &str,
) -> Result<(), Box<dyn Error>> {
    channel
        .exchange_declare(
            exchange_name.into(),
            ExchangeKind::Direct,
            ExchangeDeclareOptions {
                durable: true,
                ..Default::default()
            },
            FieldTable::default(),
        )
        .await?;
    Ok(())
}

async fn create_queue(
    channel: &Channel,
    queue_name: &str,
    options: QueueDeclareOptions,
    field_table: FieldTable,
) -> Result<(), Box<dyn Error>> {
    channel
        .queue_declare(queue_name.into(), options, field_table)
        .await?;
    Ok(())
}

async fn bind_queue(
    channel: &Channel,
    exchange_name: &str,
    queue_name: &str,
    routing_key: &str,
) -> Result<(), Box<dyn Error>> {
    channel
        .queue_bind(
            queue_name.into(),
            exchange_name.into(),
            routing_key.into(),
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await?;
    Ok(())
}
