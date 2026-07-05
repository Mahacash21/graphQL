# GraphQL + Kafka + Redis — event-driven task API

[![CI](https://github.com/YOUR-USERNAME/graphql_redis_kafka_testing/actions/workflows/ci.yml/badge.svg)](https://github.com/YOUR-USERNAME/graphql_redis_kafka_testing/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.12-blue)
![License](https://img.shields.io/badge/license-MIT-green)

A small but complete event-driven system built for learning. A GraphQL API (Strawberry + FastAPI) serves reads through a Redis cache-aside layer, while all writes flow as events through Kafka to a consumer worker — the only component that touches PostgreSQL. CQRS-lite, fully containerized, zero paid tools.

## Architecture

```mermaid
flowchart TB
    client["Client (GraphiQL / any HTTP client)"]
    api["GraphQL API\nStrawberry + FastAPI"]
    kafka[("Kafka\ntopic: task-events")]
    redis[("Redis\nquery cache")]
    pg[("PostgreSQL\nsource of truth")]
    consumer["Consumer worker"]

    client --> api
    api -- "mutations publish events" --> kafka
    api -- "queries: cache first" --> redis
    api -- "on cache miss" --> pg
    kafka --> consumer
    consumer -- "writes" --> pg
    consumer -- "invalidates keys" --> redis
```

- **Read path:** query → Redis (`tasks:all`, `tasks:TODO`, `task:{id}`) → on miss, PostgreSQL → result cached with a 60s TTL. Every response reports `source` (`redis-cache` or `postgres`) and `elapsedMs` so caching is observable.
- **Write path:** mutation → JSON event on Kafka (keyed by task id for per-task ordering) → consumer applies it to PostgreSQL and deletes the affected cache keys. Reads are eventually consistent by design.

## Stack

| Component | Technology | Why |
|---|---|---|
| GraphQL server | [Strawberry](https://strawberry.rocks/) + FastAPI + Uvicorn | Type-hint-driven schema, async resolvers, built-in GraphiQL |
| Message queue | Apache Kafka 3.9 (KRaft mode, no ZooKeeper) | Durable, ordered, replayable event log |
| Cache | Redis 7 (cache-aside pattern) | Sub-millisecond reads; failures degrade gracefully to DB |
| Database | PostgreSQL 16 | Source of truth; written only by the consumer |
| Clients | aiokafka, asyncpg, redis-py (all async) | Single-threaded async throughout |
| Observability | Kafka UI (provectuslabs) | Inspect topics, messages, consumer groups |

## Quick start

Prerequisites: Docker Desktop (or Docker Engine + Compose v2).

```bash
git clone https://github.com/YOUR-USERNAME/graphql_redis_kafka_testing.git
cd graphql_redis_kafka_testing
docker compose up --build
```

Ready when the api logs `Uvicorn running` and the consumer logs `Consumer running — waiting for events...` (Kafka takes ~20–30s on first boot; the Python services retry until it's up).

| Service | URL |
|---|---|
| GraphiQL playground | http://localhost:8000/graphql |
| Kafka UI | http://localhost:8080 |
| API health | http://localhost:8000/health |
| PostgreSQL | `localhost:5433` — user/pass/db: `graphql`/`graphql`/`tasksdb` (5433 avoids clashing with a locally installed Postgres) |
| Redis | `localhost:6379` |
| Kafka (external listener) | `localhost:9094` |

## Try it

Open GraphiQL and run this twice — watch `source` flip from `postgres` to `redis-cache`:

```graphql
query AllTasks {
  tasks {
    source
    elapsedMs
    items { id title status createdAt }
  }
}
```

Then create a task and watch the event travel (tail the consumer with `docker compose logs -f consumer`):

```graphql
mutation {
  createTask(title: "Learn Kafka", description: "Watch the event in Kafka UI") {
    accepted
    taskId
    message
  }
}
```

More operations (filters, variables, aliases, fragments, error cases) live in [`test-queries.graphql`](test-queries.graphql).

## Project layout

```
api/
  app/
    main.py      FastAPI + Strawberry wiring, service lifecycles
    schema.py    GraphQL types, queries (cache-aside), mutations (event publishing)
    db.py        read-only asyncpg access
    cache.py     Redis helpers — cache failures never break a request
    events.py    Kafka producer, events keyed by task id
consumer/
  worker.py      the ONLY writer: consumes events, updates Postgres, invalidates Redis
db/
  init.sql       schema + seed rows, auto-applied on first start
docker-compose.yml
test-queries.graphql
.github/workflows/ci.yml
```

## CI

Every push and pull request runs two jobs (see [`.github/workflows/ci.yml`](.github/workflows/ci.yml)):

1. **Lint** — `ruff` checks both Python services.
2. **Integration smoke test** — boots the entire stack with Docker Compose inside the runner, waits for health, queries the seeded data, then exercises the full async write path: publishes a `createTask` mutation and asserts the task appears in query results after the event flows through Kafka → consumer → PostgreSQL → cache invalidation. Service logs are dumped automatically on failure.

## Experiments worth running

- **Stale cache, live:** comment out the `invalidate_cache` call in `consumer/worker.py`, rebuild, update a task, and query within 60s — you'll be served outdated data until the TTL saves you.
- **Durability:** `docker compose stop consumer`, create tasks (they queue in Kafka), `docker compose start consumer` — it replays the backlog from its committed offset. Nothing lost.
- **Graceful degradation:** `docker compose stop redis` — queries keep working straight from Postgres.
- **Fan-out:** add a second consumer service with a different `group_id` (e.g. an audit logger). Same events, zero API changes.

## Roadmap / exercise ideas

Priority field end to end · full-text search query · GraphQL subscriptions (Kafka → Redis pub/sub → websocket) · DataLoader for N+1 · dead-letter topic for poison events · multi-partition topic + scaled consumers.

## License

MIT — use it, break it, learn from it.
