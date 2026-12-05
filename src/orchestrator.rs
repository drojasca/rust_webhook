use lapin::Channel;
use sqlx::{postgres::PgListener, Pool, Postgres};
use std::error::Error;

use crate::{db_queries::get_sub_info, request_processor_util};

use serde::Deserialize;

pub(crate) async fn run(
    pool: Pool<Postgres>,
    db_url: &str,
) -> Result<(), Box<dyn Error>> {
    let channel = request_processor_util::initialize_rabbitmq().await?;
    let mut listener = PgListener::connect(db_url).await?;

    // Subscribe to one or more channels
    listener.listen("outbox_change").await?;

    loop {
        let notification = listener.recv().await?;
        let event_id = sqlx::types::Uuid::parse_str(notification.payload())?;
        let temp_pool = &pool.clone();
        let urls = get_sub_info(temp_pool, event_id).await?; // TODO: error handling
        println!("number of urls: {}", urls.len());
    }
}
