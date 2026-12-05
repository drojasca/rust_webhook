use sqlx::{types::Uuid, Executor, Postgres};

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
