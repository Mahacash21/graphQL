"""Kafka producer (write side of the API).

Mutations never touch Postgres — they publish events here and return
immediately. The consumer service turns events into DB writes.
"""

import asyncio
import json
import logging
import os

from aiokafka import AIOKafkaProducer

log = logging.getLogger("api.events")

TOPIC = os.getenv("KAFKA_TOPIC", "task-events")
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")

_producer: AIOKafkaProducer | None = None


async def start_producer(retries: int = 30, delay: float = 2.0) -> None:
    global _producer
    for attempt in range(1, retries + 1):
        try:
            producer = AIOKafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode(),
                key_serializer=lambda k: k.encode(),
            )
            await producer.start()
            _producer = producer
            log.info("Kafka producer connected to %s (topic %r)", BOOTSTRAP, TOPIC)
            return
        except Exception as exc:  # noqa: BLE001 - Kafka can take ~20s to boot
            log.warning("Kafka not ready (attempt %s/%s): %s", attempt, retries, exc)
            await asyncio.sleep(delay)
    raise RuntimeError("Could not connect to Kafka")


async def stop_producer() -> None:
    if _producer is not None:
        await _producer.stop()


async def publish(event: dict, key: str) -> None:
    """Publish an event, keyed by task id.

    Keying by task id means all events for the same task land on the
    same partition, so they are processed in order — an important
    Kafka concept even in this single-partition learning setup.
    """
    await _producer.send_and_wait(TOPIC, value=event, key=key)
    log.info("Published %s for task %s", event.get("type"), key)
