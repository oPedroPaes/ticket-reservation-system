"""Verificação de prontidão do PostgreSQL."""

import asyncio

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine

from shared.api.errors import APIError, ErrorCode, ErrorReason


async def check_database_health(
    engine: AsyncEngine,
) -> None:
    try:
        async with asyncio.timeout(3):
            async with engine.connect() as connection:
                result = await connection.execute(
                    text("SELECT 1")
                )

                if result.scalar_one() != 1:
                    raise APIError(
                        ErrorCode.SERVICE_UNAVAILABLE,
                        reason=ErrorReason.DB_UNAVAILABLE,
                    )

    except (SQLAlchemyError, OSError, TimeoutError) as exc:
        raise APIError(
            ErrorCode.SERVICE_UNAVAILABLE,
            reason=ErrorReason.DB_UNAVAILABLE,
        ) from exc
