# Contratos de persistencia de mensageria.

from datetime import datetime
from typing import Any, Protocol, Sequence
from uuid import UUID


class InboxRepository(Protocol):
    async def exists(self, message_id: UUID) -> bool:
        ...

    async def try_register(
        self,
        message_id: UUID,
    ) -> bool:
        ...


class OutboxRecord(Protocol):
    @property
    def message_id(self) -> UUID:
        ...

    @property
    def routing_key(self) -> str:
        ...

    @property
    def aggregate_id(self) -> UUID:
        ...

    @property
    def payload(self) -> dict[str, Any]:
        ...

    @property
    def created_at(self) -> datetime:
        ...

    @property
    def published_at(self) -> datetime | None:
        ...


class OutboxRepository(Protocol):
    async def add(
        self,
        *,
        message_id: UUID,
        routing_key: str,
        aggregate_id: UUID,
        payload: dict[str, Any],
    ) -> None:
        ...

    async def list_pending(
        self,
        *,
        limit: int,
    ) -> Sequence[OutboxRecord]:
        ...


    async def get_pending_for_update(
        self,
    ) -> OutboxRecord | None:
        ...

    async def mark_published(
        self,
        message_id: UUID,
    ) -> bool:
        ...


class CancelledReservationRepository(Protocol):
    async def register(
        self,
        *,
        reservation_id: UUID,
        cancel_reason: str,
    ) -> bool:
        ...

    async def get_reason(
        self,
        reservation_id: UUID,
    ) -> str | None:
        ...
