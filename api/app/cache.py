"""Redis cache-aside helpers.

Design decision worth noticing: cache failures NEVER break a request.
If Redis is down, get_json returns None (treated as a miss) and
set_json silently skips — the API degrades to plain Postgres reads.
"""

import json
import logging
import os

import redis.asyncio as redis

log = logging.getLogger("api.cache")

_client: redis.Redis | None = None

TTL = int(os.getenv("CACHE_TTL_SECONDS", "60"))


async def connect() -> None:
    global _client
    _client = redis.from_url(
        os.getenv("REDIS_URL", "redis://redis:6379/0"), decode_responses=True
    )
    await _client.ping()
    log.info("Connected to Redis (default TTL %ss)", TTL)


async def close() -> None:
    if _client is not None:
        await _client.aclose()


async def get_json(key: str):
    try:
        raw = await _client.get(key)
        return json.loads(raw) if raw is not None else None
    except Exception as exc:  # noqa: BLE001
        log.warning("Cache read failed for %r: %s", key, exc)
        return None


async def set_json(key: str, value, ttl: int = TTL) -> None:
    try:
        await _client.set(key, json.dumps(value), ex=ttl)
    except Exception as exc:  # noqa: BLE001
        log.warning("Cache write failed for %r: %s", key, exc)
