# Repositorios auxiliares de persistencia transacional.

from typing import Any
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.infrastructure.database.models import (
    ProcessedEventModel,
)


class PostgresInboxRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def try_register(self, message_id: UUID) -> bool:
        statement = (
            insert(ProcessedEventModel)
            .values(message_id=message_id)
            .on_conflict_do_nothing(
                index_elements=[ProcessedEventModel.message_id]
            )
            .returning(ProcessedEventModel.message_id)
        )

        result = await self._session.execute(statement)

        return result.scalar_one_or_none() is not None
