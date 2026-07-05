"""Read-side Postgres access.

The API only ever READS from Postgres. All writes happen in the
consumer worker, driven by Kafka events (see consumer/worker.py).
"""

import asyncio
import logging
import os
import uuid

import asyncpg

log = logging.getLogger("api.db")

_pool: asyncpg.Pool | None = None


def _dsn() -> str:
    return (
        f"postgresql://{os.getenv('POSTGRES_USER', 'graphql')}:"
        f"{os.getenv('POSTGRES_PASSWORD', 'graphql')}@"
        f"{os.getenv('POSTGRES_HOST', 'postgres')}:"
        f"{os.getenv('POSTGRES_PORT', '5432')}/"
        f"{os.getenv('POSTGRES_DB', 'tasksdb')}"
    )


async def connect(retries: int = 30, delay: float = 2.0) -> None:
    global _pool
    for attempt in range(1, retries + 1):
        try:
            _pool = await asyncpg.create_pool(_dsn(), min_size=1, max_size=5)
            log.info("Connected to Postgres")
            return
        except Exception as exc:  # noqa: BLE001 - retry on anything during boot
            log.warning("Postgres not ready (attempt %s/%s): %s", attempt, retries, exc)
            await asyncio.sleep(delay)
    raise RuntimeError("Could not connect to Postgres")


async def close() -> None:
    if _pool is not None:
        await _pool.close()


def _row_to_dict(row: asyncpg.Record) -> dict:
    """Convert a DB row to a plain JSON-serializable dict (cache-friendly)."""
    return {
        "id": str(row["id"]),
        "title": row["title"],
        "description": row["description"],
        "status": row["status"],
        "created_at": row["created_at"].isoformat(),
        "updated_at": row["updated_at"].isoformat(),
    }


async def fetch_tasks(status: str | None = None) -> list[dict]:
    if status is not None:
        rows = await _pool.fetch(
            "SELECT * FROM tasks WHERE status = $1 ORDER BY created_at DESC", status
        )
    else:
        rows = await _pool.fetch("SELECT * FROM tasks ORDER BY created_at DESC")
    return [_row_to_dict(r) for r in rows]


async def fetch_task(task_id: str) -> dict | None:
    try:
        uuid.UUID(task_id)  # reject malformed ids before hitting the DB
    except ValueError:
        return None
    row = await _pool.fetchrow("SELECT * FROM tasks WHERE id = $1::uuid", task_id)
    return _row_to_dict(row) if row else None
