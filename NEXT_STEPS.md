# Next Steps

## Multi-thread the notification orchestrator

The notification processor is currently single-threaded and processes one
delivery batch at a time. Replace the sequential `for` loop with bounded
concurrency so multiple deliveries can be published concurrently.

- Add a configurable worker count and batch size.
- Use `JoinSet` or another bounded async task pattern.
- Clone the RabbitMQ channel and database pool for each task.
- Preserve lock ownership by passing `delivery_id` and `lock_id` together.
- Limit concurrent database lookups and publishing to avoid exhausting
  PostgreSQL or RabbitMQ resources.
- Continue using lock-expiration handling to prevent duplicate processing.
- Define shutdown behavior so tasks finish or are cancelled safely.

## Clean up delivery processing

- Centralize delivery status transitions in typed helpers: `Published`,
  `Failed`, and `Publishing`.
- Move common delivery retry and terminal-failure logic into clearly named
  worker helpers.
- Ensure the maximum-attempt check is applied consistently, including failures
  that occur while looking up delivery information.
- Re-evaluate `nack` behavior for terminal and transient failures.
- Avoid nacking before database state is successfully updated where possible.
- Add delivery-processing metrics: attempts, publishes, retries, failures,
  and queue depth.
- Improve structured logs with delivery ID, lock ID, attempt, post URL, and
  failure reason.

## Clean up worker code

- Remove the current comment placeholder and replace it with a meaningful
  worker configuration explanation.
- Extract the delivery lookup and `post_url` handling into a helper that
  returns `Option<String>`.
- Keep database and RabbitMQ concerns in separate helpers.
- Simplify nested `match` expressions in the worker loop.
- Make worker count and retry limits configuration rather than constants or
  hardcoded values.
- Replace one-off status strings with an enum or constants.
- Validate deserialized queue messages before processing.
- Add tests for missing headers, invalid headers, maximum attempts, publish
  failures, lock mismatches, missing deliveries, and successful deliveries.

## General code cleanup

- Split large modules when responsibilities are no longer cohesive.
- Make SQL helpers return domain types rather than exposing query details.
- Remove generic executor parameters where a pool or transaction is already
  the actual requirement.
- Remove unused fields and functions, such as fields that are not consumed.
- Replace broad `Box<dyn Error>` boundaries with application-specific error
  types at public boundaries.
- Convert repeated string and enum constants into typed values.
- Consolidate logging format and error wording.
- Remove debug output and replace it with structured tracing.
- Audit all `continue` paths to confirm that deliveries are always acknowledged,
  rejected, retried, or marked failed.

## RabbitMQ cleanup

- Standardize queue and exchange helper names.
- Keep low-level publish/consumer operations in the RabbitMQ utility module.
- Keep delivery retry policy in the worker or a dedicated delivery policy
  module.
- Confirm that publisher confirmation is enabled and handled consistently.
- Document exchange, routing-key, retry TTL, and dead-letter behavior.
- Add integration tests for queue setup, retry publishing, max attempts,
  acknowledgements, and negative acknowledgements.

## Database cleanup

- Review delivery status transitions and lock ownership rules.
- Add database constraints or enums for valid delivery statuses.
- Confirm that lock updates and status updates are atomic.
- Add indexes for pending-delivery selection and lock-expiration queries.
- Remove duplicate or unused query helpers.
- Add SQLx tests or integration tests against PostgreSQL.

## Testing and validation

- Run targeted unit tests, then full integration tests.
- Run `cargo fmt --check`, `cargo check`, and `cargo test`.
- Test a 200-message burst and larger sustained loads.
- Verify queue depth reaches zero after processing.
- Verify delivery totals are consistent across `Published`, `Failed`, and
  in-progress states.
- Verify retry counts and terminal-failure transitions over repeated runs.
- Add container startup and API smoke tests for Docker Compose.

## Environment and credentials

- Move database credentials out of Rust source and Docker Compose defaults.
- Add environment variables for at minimum:
  - `DATABASE_URL`
  - `RABBITMQ_URL`
  - `ADMIN_API_KEY`
  - `TEST_PUBLISHER_API_KEY`
  - `TEST_SUBSCRIBER_API_KEY`
- Use a `.env.example` file for discoverable local defaults.
- Add `.env` to `.gitignore` and never commit real credentials.
- Reference secrets through Docker Compose environment or secret mechanisms.
- Keep distinct credentials for local development, CI, and production.
- Fail startup with a clear error when required environment variables are
  missing or invalid.
- Restrict the admin testing key to development and test environments.

## Containerized stress test script

- Add a dedicated `stress-test` container or an executable script that runs
  through Docker Compose from outside the application containers.
- The test container should create or replace a subscriber, publisher, and
  event subscription through the API.
- Read API base URL and credentials from environment variables rather than
  hardcoding them.
- Add a script that sends a configurable number of concurrent events, for
  example:
  - `STRESS_EVENT_COUNT`
  - `STRESS_CONCURRENT_REQUESTS`
  - `STRESS_EVENT_TYPE`
  - `STRESS_POST_URL`
- Report HTTP status counts, throughput, elapsed time, and failures.
- After submitting events, poll RabbitMQ or delivery status until the queue
  drains or a timeout is reached.
- Assert expected terminal delivery states and detect unexpected stuck or
  missing deliveries.
- Capture application, notification processor, worker, RabbitMQ, and database
  logs for failed test runs.
- Expose the test container in a Compose profile such as `stress-test` so it
  is not started during normal development:

  ```sh
  docker compose --profile stress-test run --rm stress-test
  ```
