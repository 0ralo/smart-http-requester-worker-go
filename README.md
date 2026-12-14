# Smart HTTP Requester · Go Worker

The Go worker for [Smart HTTP Requester](https://github.com/0ralo/smart-http-requester) consumes tasks from RabbitMQ, sends HTTP requests, and stores the results in PostgreSQL.

**Go and Rust workers can share `tasks.queue`.** Either worker can pick up a retry, even if the other handled the first attempt.

## Prerequisites

1. Apply migrations `0001` through `0004` from the main project. This version requires no additional migrations.
2. Run the Python API's RabbitMQ initialization routine. It creates `tasks.exchange`, `tasks.queue`, `tasks.dlx`, and seven retry queues with message expiration (TTL).
3. Point the API and both workers at the same PostgreSQL database and RabbitMQ virtual host (vhost). The worker needs permission to consume from `tasks.queue`, publish to `tasks.dlx`, declare `tasks.dlq`, and bind it to the exchange.

### Upgrading an existing deployment

1. Pause task creation. Let the old workers drain the main queue and all retry queues.
2. Review tasks still in `running` or `BEFORE RMQ`, then stop all old workers.
3. Deploy the updated workers and resume task creation. Upgrade any Go instances that already use atomic claims as well.

Two changes matter during an upgrade.

- **Retry messages** now include `expected_count`. A legacy retry arriving from a TTL queue without this field goes to `tasks.dlq` for manual review. Its database row may remain in `pending`.
- **Timestamps** in `updated_at` have no time zone in the API schema. Both workers now write and compare these values in UTC. Existing timestamps are left unchanged.

## Configuration and startup

Tested with Go 1.26.5. Run the commands from the directory containing `go.mod`. Set the environment variables below or copy [.env.example](.env.example) to `.env` and edit it. Environment variables take precedence over values in the file.

| Variable | Purpose |
| --- | --- |
| `DATABASE_URL` | PostgreSQL connection string |
| `RMQ_URL` | AMQP URI including the vhost |
| `RMQ_QUEUE` | Main queue. Use `tasks.queue` with the default topology so the worker receives retries. |
| `RMQ_CONSUMER` | RabbitMQ consumer tag. Defaults to `go-consumer`. |

```sh
go mod download
go build -o worker .
go run .
```

The build command creates the `worker` binary. Use `./worker` to run that binary or `go run .` to run from source.

For containers, pass configuration through environment variables and use service addresses reachable from the container. Keep production credentials out of the image and repository.

### Code layout

| File | Responsibility |
| --- | --- |
| [main.go](main.go) | `consume` manages handlers, `processMessage` claims tasks, `execute` sends requests, and `handleMiss` handles unsuccessful claims. |
| [db/db.go](db/db.go) | `ClaimTask`, `CompleteTask`, and `FailAttempt` check the task status and attempt number before updating the row. |
| [rmq/rmq.go](rmq/rmq.go) | Consumer setup, publisher confirms, retries, and dead-letter routing. |
| [config/config.go](config/config.go) | Configuration from the environment and `.env`. |

## How the worker processes a task

The API sends only the task ID for the first attempt. Each retry includes `expected_count`, the number of attempts that have already started. For a task with `max_attempts = 2`, the worker can claim either of these messages when the row matches the corresponding condition.

| Delivery | Message body | Required row state |
| --- | --- | --- |
| First attempt | `{"task_id":"0886a968-178e-46ae-ba5b-ee763be00605"}` | `pending` and `attempt_count = 0` |
| Retry | `{"task_id":"0886a968-178e-46ae-ba5b-ee763be00605","expected_count":1}` | `pending` and `attempt_count = 1` |

1. **Claim the task.** A conditional `UPDATE … RETURNING` changes `pending` to `running` and increments `attempt_count` if the count matches the message and the task has attempts left. If two consumers receive duplicates, only the one that gets the row back sends the HTTP request.
2. **Send the request.** The claim transaction finishes before HTTP starts. The worker can save the outcome only if the task ID, `running` status, and attempt number still match. Saving the outcome leaves the counter unchanged.
3. **Record the outcome.** A valid 2xx response sets the status to `done` and stores `{"result":"response text"}`. On failure, the worker stores `{"error":"reason"}` and sets the status to `pending` for a retry or `failed` for a permanent error or an exhausted attempt limit. Duplicate deliveries for completed, failed, or canceled tasks never trigger another HTTP request.
4. **Acknowledge the delivery.** When a retry or dead-letter message is needed, the worker publishes it with persistent delivery and mandatory routing, checks for a returned message, and waits for broker confirmation before acknowledging the original delivery. If a database operation or publication fails, the worker waits one second and sends a NACK with `requeue=true`.

## HTTP behavior

| Setting | Behavior |
| --- | --- |
| Methods | GET, POST, PUT, PATCH, DELETE |
| Request data | Headers and body may be `NULL`. Headers must be a JSON object with string values. |
| Timeouts | 30 seconds for the request, including up to 10 seconds to connect |
| Successful responses | Up to 4 MiB of UTF-8 text with no NUL bytes |
| Retry policy | GET, PUT, and DELETE can retry after network or read errors, HTTP 408, HTTP 429, or 5xx responses. |
| Attempt limit | The initial attempt counts toward `max_attempts`. A limit below 1 fails the task before any HTTP request. |

The worker never schedules automatic retries for POST or PATCH. The remote service may have completed the operation even if the response was lost. Safe retries for these methods require the receiving service to support idempotency.

The client disables automatic redirects and ignores proxy settings from the environment. It blocks loopback, private, and link-local addresses as well as the shared address range `100.64.0.0/10`. If external users supply URLs, also restrict outbound traffic at the network level.

## RabbitMQ routing

| Purpose | Exchange | Routing key | Queue |
| --- | --- | --- | --- |
| Initial delivery from the API | `tasks.exchange` | `tasks.queue` | `tasks.queue` |
| Delayed retry | `tasks.dlx` | `tasks.retry.Ns` | `tasks.retry.Ns` |
| Return after TTL expires | `tasks.dlx` | `tasks.queue` | `tasks.queue` |
| Terminal failure or manual review | `tasks.dlx` | `failed` | `tasks.dlq` |

`N` is the delay in seconds. The sequence is 1, 2, 4, 8, 16, 32, and 64. The delay stays at 64 seconds from the seventh retry onward. The worker uses the attempt number to select the delay and currently ignores `Retry-After`.

Messages in `tasks.dlq` contain the JSON fields `task_id`, `attempts`, and `error`.

## Recovery and shutdown

- **Early delivery.** The API may publish a message before the row is visible or before its status changes from `BEFORE RMQ` to `pending`. The worker checks again with delays totaling 6.35 seconds. If the task is still unavailable, the message goes to `tasks.dlq`.
- **Interrupted attempts.** If a process stops after a database update but before ACK, redelivery can restore a missing retry or failure notification. On a matching redelivery, the worker treats a `running` attempt older than 60 seconds as interrupted. GET, PUT, and DELETE can retry within the attempt limit. For POST and PATCH, the worker records `failed` and reports that the remote outcome is unknown.
- **Shutdown.** Each instance allows up to five unacknowledged deliveries. On Unix, SIGINT or SIGTERM stops intake and gives active handlers up to 50 seconds to finish. Allow at least one minute for container shutdown. Configure a restart policy because the process exits with an error if it loses its RabbitMQ connection.

**Delivery guarantees.** PostgreSQL makes the row claim atomic. HTTP requests, database updates, and RabbitMQ publications happen separately, so duplicate messages and repeated external actions remain possible. Recovery depends on redelivery. There is no transactional outbox or background scan for stalled tasks. A lost message can leave a task in `running` indefinitely.

## Tests

Leave `TEST_DATABASE_URL` and `TEST_RMQ_URL` unset to run checks without external services.

```sh
go test ./...
go vet ./...
```

For the full suite, set both variables. Use a dedicated test database with the migrations applied and an empty RabbitMQ vhost with the API topology and no other consumers. The tests create and delete their own database rows and consume messages from `tasks.queue` and `tasks.dlq`. The race detector requires a supported platform and a C compiler.

```sh
go test -count=1 -tags integration -race ./...
go vet -tags integration ./...
```

The suite covers ten concurrent claims on one task, different database session time zones, stale deliveries, RabbitMQ retries, attempt limits, cancellation, and shutdown during an HTTP request. A test client connects to a local HTTP server. The production client blocks loopback addresses.
