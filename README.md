# rust_webhook
## Testing

Admin API key: `admin_test_key`

```sh
docker compose up -d db --build
DATABASE_URL='postgres://user:password@localhost:5433/my_database' cargo sqlx prepare
docker compose up --build
```

In another terminal, send requests to exercise the `/event` handler:

To open a shell in the running app container:

```sh
docker compose exec server sh
```

From inside the container, send a request with `curl`:

```sh
curl -i -X POST http://localhost:3000/event \
  -H 'bearer: YOUR_PUBLISHER_API_KEY' \
  -H 'Content-Type: application/json' \
  -d '{"event_type":"does.not.exist","payload":{}}'
```

The same `curl` command works from your host by using `http://localhost:3000/event`.
The image installs curl, so rebuild with `docker compose up --build` after changing the Dockerfile.

Create a subscriber API key (returns the generated key as JSON):

```sh
curl -i -X POST http://localhost:3000/create/subscriber
```

Create a publisher API key using the local testing admin key:

```sh
curl -i -X POST http://localhost:3000/create/publisher \
  -H 'bearer: admin_test_key'
```

Subscribe a subscriber API key to an event and one or more webhook URLs:

```sh
curl -i -X POST http://localhost:3000/subscribe \
  -H 'bearer: YOUR_SUBSCRIBER_API_KEY' \
  -H 'Content-Type: application/json' \
  -d '{"post_urls":["https://example.com/webhooks/post-created", "https://example.com/webhooks/post-created"],"event":"post.created"}'
```

The response includes the subscription's `sub_id`. Use that ID and the same
subscriber API key to replace the subscription's webhook URLs:

```sh
curl -i -X PUT http://localhost:3000/subscription/YOUR_SUBSCRIPTION_ID \
  -H 'bearer: YOUR_SUBSCRIBER_API_KEY' \
  -H 'Content-Type: application/json' \
  -d '{"post_urls":["https://example.com/webhooks/post-created","https://example.com/webhooks/post-updated"]}'
```

Delete the subscription (returns `204 No Content`):

```sh
curl -i -X DELETE http://localhost:3000/subscription/YOUR_SUBSCRIPTION_ID \
  -H 'bearer: YOUR_SUBSCRIBER_API_KEY'
```

Use the publisher API key returned by `/create/publisher` in the `bearer`
header for event requests:

Valid `post.created` payload (`200 OK`):

```sh
curl -i -X POST http://localhost:3000/event \
  -H 'bearer: YOUR_PUBLISHER_API_KEY' \
  -H 'Content-Type: application/json' \
  -d '{"event_type":"post.created","payload":{"occurred_at":"2026-11-15T01:00:00Z","post_id":"pst_123","author_id":"usr_123","text":"Hello world"}}'
```

Known event type with an invalid payload (`400 Bad Request`):

```sh
curl -i -X POST http://localhost:3000/event \
  -H 'bearer: YOUR_PUBLISHER_API_KEY' \
  -H 'Content-Type: application/json' \
  -d '{"event_type":"post.created","payload":{"post_id":"pst_123"}}'
```

Unknown event type (`404 Not Found`):

```sh
curl -i -X POST http://localhost:3000/event \
  -H 'bearer: YOUR_PUBLISHER_API_KEY' \
  -H 'Content-Type: application/json' \
  -d '{"event_type":"does.not.exist","payload":{}}'
```
