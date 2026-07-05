"""GraphQL schema (Strawberry).

Queries   -> Redis first, Postgres on a miss (cache-aside).
Mutations -> publish events to Kafka and return an acknowledgment.

Every query result carries `source` ("redis-cache" or "postgres") and
`elapsedMs` so you can SEE the cache working from GraphiQL.
"""

import time
import uuid
from datetime import datetime, timezone
from enum import Enum
from typing import Optional

import strawberry

from . import cache, db, events


@strawberry.enum
class TaskStatus(Enum):
    TODO = "TODO"
    IN_PROGRESS = "IN_PROGRESS"
    DONE = "DONE"


@strawberry.type
class Task:
    id: str
    title: str
    description: str
    status: TaskStatus
    created_at: str
    updated_at: str


def _to_task(d: dict) -> Task:
    return Task(
        id=d["id"],
        title=d["title"],
        description=d["description"],
        status=TaskStatus(d["status"]),
        created_at=d["created_at"],
        updated_at=d["updated_at"],
    )


@strawberry.type
class TasksResult:
    items: list[Task]
    source: str = strawberry.field(description="'redis-cache' or 'postgres'")
    elapsed_ms: float


@strawberry.type
class TaskResult:
    item: Optional[Task]
    source: str
    elapsed_ms: float


@strawberry.type
class MutationAck:
    accepted: bool
    task_id: str
    message: str


def _ms(start: float) -> float:
    return round((time.perf_counter() - start) * 1000, 3)


def _event(event_type: str, payload: dict) -> dict:
    return {
        "type": event_type,
        "payload": payload,
        "produced_at": datetime.now(timezone.utc).isoformat(),
    }


@strawberry.type
class Query:
    @strawberry.field(description="List tasks, optionally filtered by status.")
    async def tasks(self, status: Optional[TaskStatus] = None) -> TasksResult:
        key = f"tasks:{status.value if status else 'all'}"
        start = time.perf_counter()

        cached = await cache.get_json(key)
        if cached is not None:
            return TasksResult(
                items=[_to_task(d) for d in cached],
                source="redis-cache",
                elapsed_ms=_ms(start),
            )

        rows = await db.fetch_tasks(status.value if status else None)
        await cache.set_json(key, rows)
        return TasksResult(
            items=[_to_task(d) for d in rows],
            source="postgres",
            elapsed_ms=_ms(start),
        )

    @strawberry.field(description="Fetch a single task by id.")
    async def task(self, id: str) -> TaskResult:
        key = f"task:{id}"
        start = time.perf_counter()

        cached = await cache.get_json(key)
        if cached is not None:
            return TaskResult(item=_to_task(cached), source="redis-cache", elapsed_ms=_ms(start))

        row = await db.fetch_task(id)
        if row is not None:
            await cache.set_json(key, row)
        return TaskResult(
            item=_to_task(row) if row else None,
            source="postgres",
            elapsed_ms=_ms(start),
        )


@strawberry.type
class Mutation:
    @strawberry.mutation(
        description="Publishes TASK_CREATED to Kafka. The consumer writes it to Postgres."
    )
    async def create_task(self, title: str, description: str = "") -> MutationAck:
        task_id = str(uuid.uuid4())
        await events.publish(
            _event(
                "TASK_CREATED",
                {"id": task_id, "title": title, "description": description, "status": "TODO"},
            ),
            key=task_id,
        )
        return MutationAck(
            accepted=True,
            task_id=task_id,
            message="Event published — the task will appear once the consumer processes it.",
        )

    @strawberry.mutation(description="Publishes TASK_STATUS_UPDATED to Kafka.")
    async def update_task_status(self, id: str, status: TaskStatus) -> MutationAck:
        await events.publish(
            _event("TASK_STATUS_UPDATED", {"id": id, "status": status.value}), key=id
        )
        return MutationAck(accepted=True, task_id=id, message="Status update event published.")

    @strawberry.mutation(description="Publishes TASK_DELETED to Kafka.")
    async def delete_task(self, id: str) -> MutationAck:
        await events.publish(_event("TASK_DELETED", {"id": id}), key=id)
        return MutationAck(accepted=True, task_id=id, message="Delete event published.")


schema = strawberry.Schema(query=Query, mutation=Mutation)
