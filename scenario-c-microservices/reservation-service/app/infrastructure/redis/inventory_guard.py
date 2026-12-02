# Adaptador de controle de estoque Redis do Reservation Service.

import logging

from collections.abc import Awaitable
from typing import TypeVar
from uuid import UUID

from app.infrastructure.redis.connection import (
    translate_redis_error,
)

from shared.redis.inventory import RedisInventory

from shared.redis.results import (
    AuthorizeReleaseResult,
    CompensateStockResult,
    FinalizeHoldResult,
    InitializeStockResult,
    InspectStockResult,
    ReserveStockResult,
    RollbackStockResult,
)

from shared.redis.scripts import ScriptProtocolError

from shared.redis.types import (
    CompensationAttempt,
    ReservationAttempt,
    StockGeneration,
)

from redis.exceptions import ResponseError


logger = logging.getLogger(__name__)

ResultT = TypeVar("ResultT")


class RedisInventoryGuardAdapter:
    def __init__(
        self,
        inventory: RedisInventory,
    ) -> None:
        self._inventory = inventory

    async def _execute(
        self,
        operation: Awaitable[ResultT],
    ) -> ResultT:
        try:
            return await operation

        except Exception as exc:
            mapped = translate_redis_error(exc)

            if mapped is not None:
                raise mapped from exc

            if isinstance(
                exc,
                (ResponseError, ScriptProtocolError),
            ):
                logger.exception(
                    "Redis inventory operation failed"
                )

            raise

    async def get_stock_generation(
        self,
        event_id: UUID,
    ) -> StockGeneration | None:
        return await self._execute(
            self._inventory.get_stock_generation(
                event_id
            )
        )

    async def initialize(
        self,
        *,
        event_id: UUID,
        capacity: int,
    ) -> InitializeStockResult:
        return await self._execute(
            self._inventory.initialize(
                event_id=event_id,
                capacity=capacity,
            )
        )

    async def reserve(
        self,
        attempt: ReservationAttempt,
        *,
        capacity: int,
    ) -> ReserveStockResult:
        return await self._execute(
            self._inventory.reserve(
                attempt,
                capacity=capacity,
            )
        )

    async def finalize(
        self,
        attempt: ReservationAttempt,
    ) -> FinalizeHoldResult:
        return await self._execute(
            self._inventory.finalize(attempt)
        )

    async def rollback(
        self,
        attempt: ReservationAttempt,
        *,
        capacity: int,
    ) -> RollbackStockResult:
        return await self._execute(
            self._inventory.rollback(
                attempt,
                capacity=capacity,
            )
        )

    async def authorize_release(
        self,
        attempt: CompensationAttempt,
        *,
        capacity: int,
    ) -> AuthorizeReleaseResult:
        return await self._execute(
            self._inventory.authorize_release(
                attempt,
                capacity=capacity,
            )
        )

    async def compensate(
        self,
        attempt: CompensationAttempt,
        *,
        capacity: int,
    ) -> CompensateStockResult:
        return await self._execute(
            self._inventory.compensate(
                attempt,
                capacity=capacity,
            )
        )

    async def inspect_stock(
        self,
        event_id: UUID,
        *,
        capacity: int,
    ) -> tuple[
        InspectStockResult,
        StockGeneration | None,
    ]:
        return await self._execute(
            self._inventory.inspect_stock(
                event_id,
                capacity=capacity,
            )
        )
