from typing import Protocol
from uuid import UUID

from shared.redis.reconciliation import (
    EventReconciliationResult,
)


class StockRebuilder(Protocol):
    async def rebuild_event(
        self,
        event_id: UUID,
    ) -> EventReconciliationResult:
        ...
