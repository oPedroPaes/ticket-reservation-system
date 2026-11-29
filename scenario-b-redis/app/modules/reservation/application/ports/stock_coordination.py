# Porta de coordenação transacional das operações de estoque.

from typing import Protocol
from uuid import UUID


class StockCoordination(Protocol):
    async def acquire_shared(
        self,
        event_id: UUID,
    ) -> None:
        ...

    async def try_acquire_exclusive(
        self,
        event_id: UUID,
    ) -> bool:
        ...