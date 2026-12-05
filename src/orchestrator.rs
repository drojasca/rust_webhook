use lapin::Channel;
use sqlx::{postgres::PgListener, Pool, Postgres};
use std::error::Error;
use std::time::Duration;
use tokio::time::{self, MissedTickBehavior};

use crate::{db_queries::get_new_deliveries, request_processor_util};

pub(crate) async fn run(
    pool: Pool<Postgres>,
    db_url: &str,
) -> Result<(), Box<dyn Error>> {
    let channel = request_processor_util::initialize_rabbitmq().await?;
    let mut listener = PgListener::connect(db_url).await?;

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
        }
    }
}
