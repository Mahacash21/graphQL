"""API entrypoint.

Wires together:
  - FastAPI (HTTP server)
  - Strawberry (GraphQL schema, served with the GraphiQL playground)
  - Postgres pool, Redis client, and Kafka producer (started on boot)
"""

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from strawberry.fastapi import GraphQLRouter

from . import cache, db, events
from .schema import schema

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)


@asynccontextmanager
async def lifespan(_: FastAPI):
    # Each of these retries until its backing service is reachable,
    # so the API survives Kafka/Postgres taking a while to boot.
    await db.connect()
    await cache.connect()
    await events.start_producer()
    yield
    await events.stop_producer()
    await cache.close()
    await db.close()


app = FastAPI(title="GraphQL + Kafka + Redis learning API", lifespan=lifespan)

# GET /graphql serves the GraphiQL playground; POST /graphql executes operations.
app.include_router(GraphQLRouter(schema), prefix="/graphql")


@app.get("/health")
async def health() -> dict:
    return {"status": "ok"}
