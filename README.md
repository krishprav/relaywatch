# RelayWatch

RelayWatch queues webhook events and shows what happened to each delivery attempt. Run the stack locally, choose a receiver response, and watch a delivery succeed, recover from two temporary failures, or stop after a permanent rejection.

**Stack** · Python, FastAPI, PostgreSQL, React, TypeScript, Docker Compose

## Run it

```sh
docker compose up --build -d
```

Open [the dashboard](http://localhost:8088), choose a receiver response, and click **Queue demo event**. The delivery panel shows when each attempt started, how long it took, and what the receiver returned. [OpenAPI docs](http://localhost:8088/docs) are available on the same port.

| Receiver response | Attempt history |
| --- | --- |
| Immediate success | HTTP 200 on the first attempt |
| Temporary outage | HTTP 503, then HTTP 503 after 2 seconds, then HTTP 200 after another 5 seconds |
| Permanent rejection | HTTP 422 on the first attempt, with no retry |

The status filter queries the latest events with that status. If you lose the response while queueing an event, submitting again with the same scenario in the open tab reuses the idempotency key and recovers the original event.

To queue an event directly and test ingestion idempotency, run this command twice with the same body and key. The responses share an event ID. Reusing that key for a different request returns HTTP 409.

```sh
curl -i http://localhost:8088/api/events \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: invoice-42' \
  -d '{"topic":"invoice.paid","payload":{"invoice":"INV-42"},"scenario":"ok"}'
```

## How it works

```mermaid
flowchart LR
    UI[React dashboard] --> API[FastAPI]
    API --> DB[(PostgreSQL)]
    Worker[Delivery worker] --> DB
    Worker -->|Signed HTTP request| Receiver[Demo receiver]
    Receiver --> DB
```

- **Durable queue.** The API inserts an event under a unique idempotency key. A partial index supports finding due events by their scheduled time. Workers lock one due row at a time with `FOR UPDATE SKIP LOCKED`, so another worker can pick up a different event.
- **Attempt history.** The worker records the HTTP status or transport error, duration, and next retry time in the same transaction as the event status. It retries transport errors, 408, 429, and 5xx after 2, 5, and 15 seconds. Other non-2xx responses end the delivery immediately.
- **Delivery totals.** The dashboard groups events, attempts, and failed attempts by status and date range. A PostgreSQL left join keeps events with zero attempts in the count.
- **Delivery semantics.** The worker sends an HMAC-SHA256 signature over the event body. If the worker crashes after the receiver commits but before the delivery transaction commits, the event can be redelivered. The receiver records the stable event UUID under a unique constraint and acknowledges duplicate requests without creating a second receipt.
- **Transaction trade-off.** The worker holds a row lock while attempting delivery to the configured receiver. That keeps the queue implementation small, with a two-second per-operation HTTP timeout in this demo. A service that handles slow customer endpoints could move delivery outside the transaction using a lease and fencing token.

The bundled receiver uses simulated responses, and Docker Compose publishes the dashboard on localhost with development credentials.

## Host the public demo

Deploy the Dockerfile as one web service with a dedicated PostgreSQL database. Set `RELAYWATCH_PUBLIC_DEMO=1`, provide the database connection string through `DATABASE_URL`, and set `RELAY_SIGNING_SECRET` to a randomly generated secret of at least 32 bytes. Use `/healthz` for the host's HTTP health check. The container listens on the host's `PORT` and initializes the demo schema at startup.

The hosted dashboard accepts the sample invoice and keeps each browser's events in its own session. The worker wakes when an event is queued or a retry is due and sends signed HTTP requests to the bundled receiver. Demo events are rate limited and old completed deliveries are cleared during worker maintenance.

## Tests

The integration tests run against a disposable PostgreSQL database and exercise concurrent ingestion, SQL row locking, validation, retries, signature verification, and receiver deduplication. The Docker build also type-checks and bundles the dashboard.

```sh
docker compose -p relaywatch-test up -d --wait db
docker compose -p relaywatch-test build api
docker compose -p relaywatch-test run --rm --no-deps api ruff check relaywatch tests
docker compose -p relaywatch-test run --rm --no-deps -e RELAYWATCH_TEST_DATABASE=1 api python -m pytest -q
docker compose -p relaywatch-test down -v
```
