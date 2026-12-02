# Interface de controle operacional de estoque Redis.

from typing import Protocol
from uuid import UUID

from shared.redis.results import (
    AuthorizeReleaseResult,
    CompensateStockResult,
    FinalizeHoldResult,
    InitializeStockResult,
    InspectStockResult,
    ReserveStockResult,
    RollbackStockResult,
)

from shared.redis.types import (
    CompensationAttempt,
    ReservationAttempt,
    StockGeneration,
)


class RedisInventoryGuard(Protocol):
    async def get_stock_generation(
        self,
        event_id: UUID,
    ) -> StockGeneration | None:
        ...

    async def initialize(
        self,
        *,
        event_id: UUID,
        capacity: int,
    ) -> InitializeStockResult:
        ...

    async def reserve(
        self,
        attempt: ReservationAttempt,
        *,
        capacity: int,
    ) -> ReserveStockResult:
        ...

    async def finalize(
        self,
        attempt: ReservationAttempt,
    ) -> FinalizeHoldResult:
        ...

    async def rollback(
        self,
        attempt: ReservationAttempt,
        *,
        capacity: int,
    ) -> RollbackStockResult:
        ...

    async def authorize_release(
        self,
        attempt: CompensationAttempt,
        *,
        capacity: int,
    ) -> AuthorizeReleaseResult:
        ...

    async def compensate(
        self,
        attempt: CompensationAttempt,
        *,
        capacity: int,
    ) -> CompensateStockResult:
        ...

    async def inspect_stock(
        self,
        event_id: UUID,
        *,
        capacity: int,
    ) -> tuple[
        InspectStockResult,
        StockGeneration | None,
    ]:
        ...
