"""Kafka consumer worker (the ONLY writer to Postgres).

Loop:
  1. Read an event from the `task-events` topic.
  2. Apply it to Postgres (insert / update / delete).
  3. Invalidate the affected Redis keys so the next query is fresh.

Run `docker compose logs -f consumer` in a terminal while you send
mutations from GraphiQL — watching events arrive here is the whole point.
"""

import asyncio
import json
import logging
import os

import asyncpg
import redis.asyncio as aioredis
from aiokafka import AIOKafkaConsumer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("consumer")

TOPIC = os.getenv("KAFKA_TOPIC", "task-events")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
GROUP_ID = "task-workers"


def _pg_dsn() -> str:
    return (
        f"postgresql://{os.getenv('POSTGRES_USER', 'graphql')}:"
        f"{os.getenv('POSTGRES_PASSWORD', 'graphql')}@"
        f"{os.getenv('POSTGRES_HOST', 'postgres')}:"
        f"{os.getenv('POSTGRES_PORT', '5432')}/"
        f"{os.getenv('POSTGRES_DB', 'tasksdb')}"
    )


async def wait_for_postgres() -> asyncpg.Pool:
    while True:
        try:
            pool = await asyncpg.create_pool(_pg_dsn(), min_size=1, max_size=3)
            log.info("Connected to Postgres")
            return pool
        except Exception as exc:  # noqa: BLE001
            log.warning("Postgres not ready: %s", exc)
            await asyncio.sleep(3)


async def wait_for_kafka() -> AIOKafkaConsumer:
    while True:
        try:
            consumer = AIOKafkaConsumer(
                TOPIC,
                bootstrap_servers=BOOTSTRAP,
                group_id=GROUP_ID,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                value_deserializer=lambda v: json.loads(v.decode()),
            )
            await consumer.start()
            log.info("Kafka consumer joined group %r on topic %r", GROUP_ID, TOPIC)
            return consumer
        except Exception as exc:  # noqa: BLE001
            log.warning("Kafka not ready: %s", exc)
            await asyncio.sleep(3)


async def invalidate_cache(r: aioredis.Redis, task_id: str | None) -> None:
    """Delete every cached list plus the single-task key.

    SCAN (not KEYS) so we never block Redis — a good habit even in a toy.
    """
    keys = [k async for k in r.scan_iter("tasks:*")]
    if task_id:
        keys.append(f"task:{task_id}")
    if keys:
        await r.delete(*keys)
    log.info("Invalidated %d cache key(s)", len(keys))


async def handle(pool: asyncpg.Pool, r: aioredis.Redis, event: dict) -> None:
    etype = event.get("type")
    payload = event.get("payload", {})

    if etype == "TASK_CREATED":
        await pool.execute(
            """INSERT INTO tasks (id, title, description, status)
               VALUES ($1::uuid, $2, $3, $4)
               ON CONFLICT (id) DO NOTHING""",
            payload["id"],
            payload["title"],
            payload.get("description", ""),
            payload.get("status", "TODO"),
        )
    elif etype == "TASK_STATUS_UPDATED":
        await pool.execute(
            "UPDATE tasks SET status = $2, updated_at = now() WHERE id = $1::uuid",
            payload["id"],
            payload["status"],
        )
    elif etype == "TASK_DELETED":
        await pool.execute("DELETE FROM tasks WHERE id = $1::uuid", payload["id"])
    else:
        log.warning("Unknown event type %r — skipping", etype)
        return

    await invalidate_cache(r, payload.get("id"))
    log.info("Processed %s for task %s", etype, payload.get("id"))


async def main() -> None:
    pool = await wait_for_postgres()
    r = aioredis.from_url(REDIS_URL, decode_responses=True)
    consumer = await wait_for_kafka()

    log.info("Consumer running — waiting for events...")
    try:
        async for msg in consumer:
            try:
                await handle(pool, r, msg.value)
            except Exception:  # noqa: BLE001 - never let one bad message kill the loop
                log.exception("Failed to process message: %s", msg.value)
    finally:
        await consumer.stop()
        await r.aclose()
        await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
