# Repositorios auxiliares de persistencia transacional.

from typing import Any
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.infrastructure.database.models import (
    ProcessedEventModel,
)

from app.infrastructure.database.models import OutboxEventModel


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


class PostgresOutboxRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def has_event(
        self,
        *,
        aggregate_id: UUID,
        routing_key: str,
    ) -> bool:
        statement = (
            select(OutboxEventModel.message_id)
            .where(
                OutboxEventModel.aggregate_id == aggregate_id,
                OutboxEventModel.routing_key == routing_key,
            )
            .limit(1)
        )

        result = await self._session.execute(statement)

        return result.scalar_one_or_none() is not None

    async def add(
        self,
        *,
        message_id: UUID,
        routing_key: str,
        aggregate_id: UUID,
        payload: dict[str, Any],
    ) -> None:
        model = OutboxEventModel(
            message_id=message_id,
            routing_key=routing_key,
            aggregate_id=aggregate_id,
            payload=payload,
        )

        self._session.add(model)
        await self._session.flush()

    async def list_pending(
        self,
        *,
        limit: int,
    ) -> list[OutboxEventModel]:
        statement = (
            select(OutboxEventModel)
            .where(OutboxEventModel.published_at.is_(None))
            .order_by(
                OutboxEventModel.created_at.asc(),
                OutboxEventModel.message_id.asc(),
            )
            .limit(limit)
        )

        result = await self._session.scalars(statement)

        return list(result.all())


    async def get_pending_for_update(
        self,
    ) -> OutboxEventModel | None:
        statement = (
            select(OutboxEventModel)
            .where(OutboxEventModel.published_at.is_(None))
            .order_by(
                OutboxEventModel.created_at.asc(),
                OutboxEventModel.message_id.asc(),
            )
            .limit(1)
            .with_for_update(skip_locked=True)
        )

        result = await self._session.execute(statement)

        return result.scalar_one_or_none()

    async def mark_published(self, message_id: UUID) -> bool:
        statement = (
            update(OutboxEventModel)
            .where(
                OutboxEventModel.message_id == message_id,
                OutboxEventModel.published_at.is_(None),
            )
            .values(published_at=func.clock_timestamp())
            .returning(OutboxEventModel.message_id)
        )

        result = await self._session.execute(statement)

        return result.scalar_one_or_none() is not None
