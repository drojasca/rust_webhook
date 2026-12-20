use sqlx::{types::Uuid, Executor, Pool, Postgres, Transaction};

#[derive(sqlx::FromRow)]
pub(crate) struct ApiKeyRecord {
    pub(crate) key_id: Uuid,
    pub(crate) permission: String,
}

#[derive(sqlx::FromRow)]
pub(crate) struct SubscriptionIdRecord {
    pub(crate) sub_id: Uuid,
}

#[derive(sqlx::FromRow)]
pub(crate) struct EventIdRecord {
    pub(crate) event_id: Uuid,
}

#[derive(sqlx::FromRow)]
pub(crate) struct DeliveryInfo {
    pub(crate) delivery_id: Uuid,
    pub(crate) lock_id: Uuid,
}

pub(crate) struct DeliveryPost {
    pub(crate) delivery_id: Uuid,
    pub(crate) post_url: String,
}

pub(crate) async fn begin_transaction(
    pool: &Pool<Postgres>,
) -> Result<Transaction<'_, Postgres>, sqlx::Error> {
    pool.begin().await
}

pub(crate) async fn delete_subscription<'e, E>(
    executor: E,
    sub_id: Uuid,
) -> Result<(), sqlx::Error>
where
    E: Executor<'e, Database = Postgres>,
{
    sqlx::query!("DELETE FROM subscriptions WHERE sub_id = $1", sub_id)
        .execute(executor)
        .await?;
    Ok(())
}

pub(crate) async fn delete_subscription_urls<'e, E>(
    executor: E,
    sub_id: Uuid,
) -> Result<(), sqlx::Error>
where
    E: Executor<'e, Database = Postgres>,
{
    sqlx::query!("DELETE FROM subscription_urls WHERE sub_id = $1", sub_id)
        .execute(executor)
        .await?;
    Ok(())
}

pub(crate) async fn insert_subscription_url<'e, E>(
    executor: E,
    sub_id: Uuid,
    post_url: &str,
) -> Result<(), sqlx::Error>
where
    E: Executor<'e, Database = Postgres>,
{
    sqlx::query!(
        "INSERT INTO subscription_urls (sub_id, post_url)
        VALUES ($1, $2)",
        sub_id,
        post_url
    )
    .execute(executor)
    .await?;
    Ok(())
}

pub(crate) async fn insert_subscription<'e, E>(
    executor: E,
    key_id: Uuid,
    event_type: &str,
) -> Result<SubscriptionIdRecord, sqlx::Error>
where
    E: Executor<'e, Database = Postgres>,
{
    let row = sqlx::query!(
        "INSERT INTO subscriptions (key_id, event_type)
        VALUES ($1, $2)
        RETURNING sub_id AS \"sub_id!\"",
        key_id,
        event_type
    )
    .fetch_one(executor)
    .await?;
    Ok(SubscriptionIdRecord { sub_id: row.sub_id })
}

pub(crate) async fn insert_api_key<'e, E>(
    executor: E,
    key_hash: &str,
    permission: &str,
) -> Result<(), sqlx::Error>
where
    E: Executor<'e, Database = Postgres>,
{
    sqlx::query!(
        "INSERT INTO api_keys (key_hash, permission)
        VALUES ($1, $2)",
        key_hash,
        permission
    )
    .execute(executor)
    .await?;
    Ok(())
}

pub(crate) async fn get_api_key<'e, E>(
    executor: E,
    key_hash: &str,
) -> Result<Option<ApiKeyRecord>, sqlx::Error>
where
    E: Executor<'e, Database = Postgres>,
{
    let row = sqlx::query!(
        "SELECT key_id, permission
        FROM api_keys
        WHERE key_hash = $1",
        key_hash
    )
    .fetch_optional(executor)
    .await?;
    Ok(row.map(|row| ApiKeyRecord {
        key_id: row.key_id,
        permission: row.permission,
    }))
}

pub(crate) async fn get_subscription_key_id<'e, E>(
    executor: E,
    sub_id: Uuid,
) -> Result<Option<Uuid>, sqlx::Error>
where
    E: Executor<'e, Database = Postgres>,
{
    let row = sqlx::query!(
        "SELECT key_id FROM subscriptions WHERE sub_id = $1",
        sub_id
    )
    .fetch_optional(executor)
    .await?;
    Ok(row.map(|row| row.key_id))
}

pub(crate) async fn create_event<'e, E>(
    executor: E,
    key_id: Uuid,
    event_name: String,
    event: serde_json::Value,
) -> Result<EventIdRecord, sqlx::Error>
where
    E: Executor<'e, Database = Postgres>,
{
    let row = sqlx::query!(
        "INSERT INTO events (event_type, event_date, key_id, payload)
        VALUES ($1, CURRENT_TIMESTAMP, $2, $3)
        RETURNING event_id AS \"event_id!\"",
        event_name,
        key_id,
        event
    )
    .fetch_one(executor)
    .await?;
    Ok(EventIdRecord {
        event_id: row.event_id,
    })
}

pub(crate) async fn create_event_with_deliveries(
    pool: &Pool<Postgres>,
    key_id: Uuid,
    event_type: &str,
    payload: serde_json::Value,
) -> Result<EventIdRecord, sqlx::Error> {
    let mut tx = begin_transaction(pool).await?;
    let event =
        create_event(&mut *tx, key_id, event_type.to_owned(), payload).await?;
    create_deliveries(&mut *tx, event_type, event.event_id).await?;
    tx.commit().await?;
    Ok(event)
}

async fn create_deliveries<'e, E>(
    executor: E,
    event_type: &str,
    event_id: Uuid,
) -> Result<(), sqlx::Error>
where
    E: Executor<'e, Database = Postgres>,
{
    let _ = sqlx::query!(
        "INSERT INTO deliveries (event_id, post_url)
        SELECT $1, subscription_urls.post_url
        FROM subscriptions
        INNER JOIN subscription_urls ON subscriptions.sub_id = subscription_urls.sub_id
        WHERE subscriptions.event_type = $2",
        event_id,
        event_type,
    )
    .execute(executor)
    .await?;
    Ok(())
}

pub(crate) async fn create_subscription_with_urls(
    pool: &Pool<Postgres>,
    key_id: Uuid,
    event_type: &str,
    post_urls: &[String],
) -> Result<SubscriptionIdRecord, sqlx::Error> {
    let mut tx = begin_transaction(pool).await?;
    let subscription =
        insert_subscription(&mut *tx, key_id, event_type).await?;

    for url in post_urls {
        insert_subscription_url(&mut *tx, subscription.sub_id, url).await?;
    }

    tx.commit().await?;
    Ok(subscription)
}

pub(crate) async fn replace_subscription_urls(
    pool: &Pool<Postgres>,
    sub_id: Uuid,
    post_urls: &[String],
) -> Result<(), sqlx::Error> {
    let mut tx = begin_transaction(pool).await?;
    delete_subscription_urls(&mut *tx, sub_id).await?;

    for url in post_urls {
        insert_subscription_url(&mut *tx, sub_id, url).await?;
    }

    tx.commit().await
}

pub(crate) async fn get_sub_info<'e, E>(
    executor: E,
    event_id: Uuid,
) -> Result<Vec<String>, sqlx::Error>
where
    E: Executor<'e, Database = Postgres>,
{
    let rows = sqlx::query!(
        "SELECT DISTINCT subscription_urls.post_url as url
        FROM events
        JOIN subscriptions ON subscriptions.event_type = events.event_type
        JOIN subscription_urls ON subscriptions.sub_id = subscription_urls.sub_id
        WHERE events.event_id = $1",
        event_id,
    )
    .fetch_all(executor)
    .await?;
    Ok(rows.into_iter().map(|row| row.url).collect())
}

pub(crate) async fn get_new_deliveries<'e, E>(
    executor: E,
) -> Result<Vec<DeliveryInfo>, sqlx::Error>
where
    E: Executor<'e, Database = Postgres>,
{
    let rows = sqlx::query!(
        "WITH pending AS (
            SELECT delivery_id
            FROM deliveries
            WHERE event_status = 'Unpublished'
            OR (
                event_status = 'Publishing'
                AND lock_expire < NOW()
            )
            LIMIT 100
            FOR UPDATE SKIP LOCKED
        )
        UPDATE deliveries
        SET lock_id = gen_random_uuid(),
        lock_expire = NOW() + INTERVAL '1 minute',
        event_status = 'Publishing'
        FROM pending
        WHERE deliveries.delivery_id = pending.delivery_id
        RETURNING deliveries.delivery_id, deliveries.lock_id as \"lock_id!\""
    )
    .fetch_all(executor)
    .await?;
    Ok(rows
        .into_iter()
        .map(|row| DeliveryInfo {
            delivery_id: row.delivery_id,
            lock_id: row.lock_id,
        })
        .collect())
}

pub(crate) async fn set_delivery_status<'e, E>(
    executor: E,
    delivery_id: Uuid,
    lock_id: Uuid,
    event_status: &str,
) -> Result<u64, sqlx::Error>
where
    E: Executor<'e, Database = Postgres>,
{
    let result = sqlx::query!(
        "UPDATE deliveries
        SET event_status = $1
        WHERE delivery_id = $2
        AND lock_id = $3",
        event_status,
        delivery_id,
        lock_id
    )
    .execute(executor)
    .await?;
    Ok(result.rows_affected())
}

pub(crate) async fn get_delivery_info<'e, E>(
    executor: E,
    delivery_id: &str,
    lock_id: &str,
) -> Result<Option<DeliveryPost>, sqlx::Error>
where
    E: Executor<'e, Database = Postgres>,
{
    let delivery_id = Uuid::parse_str(delivery_id)
        .map_err(|err| sqlx::Error::Decode(Box::new(err)))?;
    let lock_id = Uuid::parse_str(lock_id)
        .map_err(|err| sqlx::Error::Decode(Box::new(err)))?;

    let row = sqlx::query!(
        "SELECT post_url, delivery_id
        FROM deliveries
        WHERE delivery_id = $1
        AND lock_id = $2
        AND event_status != 'Complete'",
        delivery_id,
        lock_id
    )
    .fetch_optional(executor)
    .await?;

    Ok(row.map(|row| DeliveryPost {
        delivery_id: row.delivery_id,
        post_url: row.post_url,
    }))
}

pub(crate) async fn fail_delivery<'e, E>(
    executor: E,
    delivery_id: &str,
    lock_id: &str,
) -> Result<u64, sqlx::Error>
where
    E: Executor<'e, Database = Postgres>,
{
    let delivery_id = Uuid::parse_str(delivery_id)
        .map_err(|err| sqlx::Error::Decode(Box::new(err)))?;
    let lock_id = Uuid::parse_str(lock_id)
        .map_err(|err| sqlx::Error::Decode(Box::new(err)))?;

    let result = sqlx::query!(
        "UPDATE deliveries
        SET event_status = 'Failed'
        WHERE delivery_id = $1
        AND lock_id = $2",
        delivery_id,
        lock_id
    )
    .execute(executor)
    .await?;

    Ok(result.rows_affected())
}
