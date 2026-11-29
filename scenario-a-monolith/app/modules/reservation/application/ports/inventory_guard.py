from decimal import Decimal
from typing import Protocol
from uuid import UUID


class InventoryGuard(Protocol):
    async def reserve(
        self,
        *,
        event_id: UUID,
        quantity: int,
    ) -> Decimal:
        ...

    async def release(
        self,
        *,
        event_id: UUID,
        quantity: int,
    ) -> None:
        ...
