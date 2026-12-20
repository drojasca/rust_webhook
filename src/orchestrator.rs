use sqlx::{Pool, Postgres};
use std::error::Error;
use std::time::Duration;
use tokio::time::{self, MissedTickBehavior};

use crate::{
    db_queries::{get_new_deliveries, set_delivery_status},
    rabbitmq_helpers,
};

#[derive(serde::Serialize, serde::Deserialize)]
pub(crate) struct EventMessage {
    #[serde(rename = "deliveryId")]
    pub(crate) delivery_id: String,
    #[serde(rename = "lockId")]
    pub(crate) lock_id: String,
}

pub(crate) async fn run(pool: Pool<Postgres>) -> Result<(), Box<dyn Error>> {
    let channel = rabbitmq_helpers::initialize_rabbitmq().await?;
    println!("Producer Ready!");
    let mut ticker = time::interval(Duration::from_secs(2));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    // TODO: MULTITHREAD
    loop {
        ticker.tick().await;
        let deliveries = get_new_deliveries(&pool).await?;
        for delivery in deliveries {
            println!(
                "deliveryId: {}, lock_id: {}",
                delivery.delivery_id, delivery.lock_id
            );

            let message = EventMessage {
                delivery_id: delivery.delivery_id.to_string(),
                lock_id: delivery.lock_id.to_string(),
            };

            let payload = serde_json::to_vec(&message)?;
            let event_status = match rabbitmq_helpers::publish_event_message(
                &channel,
                rabbitmq_helpers::EventPublishMode::New,
                1,
                &payload,
            )
            .await
            {
                Ok(()) => "Published",
                Err(err) => {
                    tracing::error!(
                        "Delivery {:?} failed to publish: {:?}",
                        delivery.delivery_id,
                        err
                    );
                    "Failed"
                }
            };
            let db_result = set_delivery_status(
                &pool,
                delivery.delivery_id,
                delivery.lock_id,
                event_status,
            )
            .await
            .map_err(|err| err);

            match db_result {
                Ok(rows_updated) => {
                    if rows_updated == 0 {
                        tracing::error!(
                            "Delivery {:?} failed to update status due to lock changing",
                            delivery.delivery_id,
                        );
                    }
                }
                Err(err) => {
                    tracing::error!(
                        "Delivery {:?} failed to update status: {:?}",
                        delivery.delivery_id,
                        err
                    );
                }
            }
        }
    }
}
