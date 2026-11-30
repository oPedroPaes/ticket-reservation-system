from typing import Protocol
from uuid import UUID

from app.modules.reservation.domain.entities import IdempotencyRecord


class IdempotencyRepository(Protocol):
    async def try_lock(
        self,
        key: str,
    ) -> bool:
        ...

    async def get_by_key(
        self,
        key: str,
    ) -> IdempotencyRecord | None:
        ...

    async def create(
        self,
        *,
        key: str,
        request_hash: str,
        reservation_id: UUID,
    ) -> None:
        ...