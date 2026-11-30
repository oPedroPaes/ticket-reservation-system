"""Endpoint de prontidão do Reservation Service."""

from fastapi import APIRouter, Depends
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncEngine

from app.dependencies import (
    get_database_engine,
    get_redis_client,
)

from app.infrastructure.database.health import (
    check_database_health,
)

from app.infrastructure.redis.connection import (
    check_redis_health,
)


router = APIRouter()


@router.get("/health")
async def health(
    engine: AsyncEngine = Depends(get_database_engine),
    redis_client: Redis = Depends(get_redis_client),
) -> dict[str, str]:
    await check_database_health(engine)
    await check_redis_health(redis_client)

    return {"status": "healthy"}
