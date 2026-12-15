# high-throughput-signup

A Go service that accepts **write-heavy signup bursts** (designed around 50k/s normal, 100k/s peaks) and still answers every request **synchronously**: the client gets its result in the same HTTP response, with no "we're processing your request".

Spikes are absorbed by **bounded in-memory queues** (Go channels), one per Postgres shard. Workers turn queued signups into **batched INSERTs**, a **retry scheduler** re-attempts failed batches with backoff, and a **circuit breaker** per shard stops hammering a database that is down.

## Architecture

```text
POST /signup ──► Gin handler ──► SignupService
                                    │
                                    │ userId = HMAC(secret, "google:" + googleSub)
                                    │ bucket = hash(userId) % 1024 → shard
                                    ▼
             ┌──────────────── one per shard ─────────────────┐
             │                                                │
 Enqueue ──► │ MainJobChannel ──► workers (1 per pool conn) ──┼──► Postgres shard
 (non-       │                      │      ▲                  │    (one INSERT per batch,
  blocking)  │                      │      │                  │     ON CONFLICT DO NOTHING)
             │  circuit breaker ◄───┘      │                  │
             │                      │      │                  │
             │  RetryJobChannel ◄───┘      │                  │
             │        │                    │                  │
             │        ▼                    │                  │
             │  RetryScheduler (min-heap) ─┴► ReadyRetryChannel
             └────────────────────────────────────────────────┘
                                    │
            job.Result ◄────────────┘  the handler is blocked on this
```

### One signup, step by step

1. The handler validates the body and gives the request a deadline (`SERVER_REQUEST_TIMEOUT`).
2. `userId` is derived from the Google account, so the same account always gets the same id and lands on the same shard, from any server.
3. The job goes into that shard's queue **without blocking**. A full queue answers `503` with `Retry-After`.
4. A worker collects jobs into a batch. It sends the batch when it holds `QUEUE_BATCH_SIZE` jobs, or `QUEUE_BATCH_WAIT` after the batch's **first** job.
5. One multi-row `INSERT ... ON CONFLICT DO NOTHING` writes the batch.
6. Every job's buffered `Result` channel receives the outcome, and the handler answers `201`, `500` or `504`.

## Design decisions

| Decision | Why |
|---|---|
| **In-memory queue per shard, not Kafka or SSE** | The user waits for the answer, so a broker adds hops without adding capacity. A queued job is only useful while its HTTP request is still open. |
| **Deterministic `userId` = HMAC of the Google `sub`** | A double-click that hits two servers computes the same id and the same shard, and the primary key keeps a single row. A random id would create two users on two shards. |
| **Fixed virtual buckets (`hash % 1024`)** | A user's bucket never changes. Adding a shard means moving chosen buckets, not rehashing everyone. |
| **One queue, breaker and set of workers per shard** | A failing shard only affects its own users. Healthy shards keep draining at full speed. |
| **Batching (size *or* time)** | Commits are the bottleneck, so many signups share one commit. Under light load a batch leaves after `BATCH_WAIT`. Under heavy load it fills up in milliseconds. |
| **Failed batch → retry scheduler, never back into the main queue** | It is the oldest work in the system, and behind a long queue it would miss its deadline. |
| **Retry attempts counted only on real DB failures** | A batch rejected by the open breaker never reached the database, so it doesn't use up an attempt. |
| **Circuit breaker: sliding window, single HALF-OPEN probe** | Stops all workers from hitting an unhealthy shard. One probe tests recovery. Backoff doubles only when a probe fails. |
| **`Result` channel buffered (cap 1)** | The worker can always deliver the result, even if the handler already timed out. |

## Graceful shutdown

On `SIGINT`/`SIGTERM`, within `SERVER_SHUTDOWN_TIMEOUT`:

1. **Queues start draining.** New jobs are rejected (`503`). Workers flush their partial batches immediately, without waiting for `BATCH_WAIT`. The retry scheduler releases every pending batch at once for one last attempt.
2. **The HTTP server stops** accepting connections and waits for in-flight handlers. They receive their results from the draining workers.
3. **Wait** until every queue has finished draining.
4. **Close** the database pools.

While draining nothing is re-queued, so every job gets a final result.

## Getting started

### Requirements

- Go 1.24+
- PostgreSQL (one database per shard)

### Run locally

```bash
# Two shard databases on one local Postgres (example)
createdb signup_0
createdb signup_1

cp .env.example .env
# set AUTH_USER_ID_SECRET (openssl rand -base64 32) and DB_SHARD_DSNS

go run ./cmd/server
```

The `users` table is created on every shard at startup (`AutoMigrate`). That's fine for v1. In production, run migrations as a separate deploy step.

### Try it

```bash
curl -X POST http://localhost:8080/signup \
  -H 'Content-Type: application/json' \
  -d '{"google_sub":"1001","email":"a@example.com","name":"A"}'
```

## API

### `POST /signup`

Request:

```json
{ "google_sub": "1001", "email": "a@example.com", "name": "A" }
```

| Status | Meaning |
|---|---|
| `201` | Saved: `{"message":"Signup successful","user_id":"<64-char hex>"}`. A repeated signup for the same account also returns `201` with the same `user_id`. |
| `400` | Invalid body (`google_sub` required, `email` must be valid) |
| `503` | Queue full or shutting down. `Retry-After: 1`, so retrying is safe. |
| `504` | No result within `SERVER_REQUEST_TIMEOUT` |
| `500` | The batch failed after all retries |

## Configuration

All settings come from environment variables (a `.env` file is loaded if present). See [`.env.example`](.env.example).

| Variable | Default | Meaning |
|---|---|---|
| `SERVER_PORT` | `8080` | HTTP port |
| `SERVER_REQUEST_TIMEOUT` | `7s` | How long a request waits for its result |
| `SERVER_SHUTDOWN_TIMEOUT` | `15s` | Total budget for graceful shutdown |
| `AUTH_USER_ID_SECRET` | required | HMAC key for `userId`, at least 32 characters. **Never rotate it** (see [`future.md`](future.md)). |
| `DB_SHARD_DSNS` | required | One DSN per shard, separated by `\|`. **The order is the shard ID: never reorder.** |
| `DB_BUCKET_COUNT` | `1024` | Fixed number of virtual buckets. Choose it once. |
| `DB_POOL_SIZE` | `7` | Connections per shard on this instance. It is also the number of workers. |
| `QUEUE_CAPACITY` | `10000` | Slots per shard queue |
| `QUEUE_BATCH_SIZE` | `500` | Rows per INSERT |
| `QUEUE_BATCH_WAIT` | `100ms` | Max wait after a batch's first job |
| `QUEUE_BREAKER_MAX_ERRORS` | `5` | Errors in the window that open the breaker |
| `QUEUE_BREAKER_ERROR_WINDOW` | `30s` | Sliding error window |
| `QUEUE_BREAKER_INITIAL_BACKOFF` | `2s` | First open duration |
| `QUEUE_BREAKER_MAX_BACKOFF` | `30s` | Cap on the open duration |
| `QUEUE_RETRY_BASE_BACKOFF` | `1s` | First retry delay |
| `QUEUE_RETRY_MAX_BACKOFF` | `16s` | Cap on the retry delay |
| `QUEUE_RETRY_MAX_ATTEMPTS` | `5` | DB failures before a batch is failed |

## Project layout

```text
cmd/server/main.go           wiring, HTTP server, graceful shutdown
internal/config/             env-based configuration
internal/domain/             User, SignupJob (with Result channel), JobsBatch
internal/shard/              HMAC userId, fixed buckets, ShardRegistry
internal/database/           per-shard GORM pool, users migration
internal/queue/              queue, workers + batching, retry scheduler, circuit breaker, batch INSERT
internal/service/            signup use case: route, enqueue, wait for the result
internal/handler/            Gin handler
test/integration/            integration + end-to-end HTTP tests (testcontainers, build tag "integration")
future.md                    deferred work (HMAC key migration)
```

## Testing

```bash
go test -race ./...                                # unit tests (no Docker)
go test -race -tags=integration ./test/...         # integration tests (needs Docker)
```

- **Unit tests** live next to the code in `internal/`. They cover config loading and validation, the HMAC `userId`, buckets and shard routing, `Result` delivery, every circuit-breaker transition, retry delay and heap order, non-blocking `Enqueue`, and drain-mode `processBatch`.
- **Integration tests** live in [`test/integration/`](test/integration) behind the `integration` build tag. They start a real **Postgres 17** with [testcontainers-go](https://golang.testcontainers.org/), and every test gets its own fresh databases. They use only the public API.
  - `queue_test.go`: the pipeline (every job saved and answered, duplicates skipped, a full batch sent without waiting), retries (success once the DB recovers, retries running out), and graceful shutdown (partial batch flushed immediately, pending retry gets a last attempt, late jobs rejected).
  - `signup_api_test.go`: **end to end through HTTP** (Gin handler → service → shard queue → worker → Postgres, on two shard databases). It checks `201` with the user on the right shard, 100 concurrent signups spread across both shards, a double-click giving the same `user_id` and a single row, `400` for a bad body, `504` when no result comes in time, and `503` with `Retry-After` when the queue is full or shutting down.

The first run pulls the `postgres:17-alpine` image, so it takes longer.

## Known limitations (v1)

- **No Google ID-token verification.** The endpoint trusts `google_sub` from the body.
- **HALF-OPEN probe identification.** A batch that started before the breaker opened can finish during HALF-OPEN and be counted as the probe's result.
- **No dead-letter path.** A batch with permanently bad data is retried until `QUEUE_RETRY_MAX_ATTEMPTS`, then failed.
- **While the breaker stays open**, rejected batches cycle through the scheduler without using up attempts. Their users still get `504` at the request timeout, and the rows are written once the shard recovers.
- **Shutdown budget.** Work that doesn't finish draining within `SERVER_SHUTDOWN_TIMEOUT` is abandoned (and logged).
- **No benchmarks yet.** Throughput numbers come from a load test, not from this README.
