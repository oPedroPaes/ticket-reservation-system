"""Endpoint de prontidão da aplicação HTTP."""

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncEngine

from app.dependencies import get_database_engine

from app.infrastructure.database.health import (
    check_database_health,
)


router = APIRouter()


@router.get("/health")
async def health(
    engine: AsyncEngine = Depends(get_database_engine),
) -> dict[str, str]:
    await check_database_health(engine)

    return {"status": "healthy"}
