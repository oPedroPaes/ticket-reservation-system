# Contratos de persistencia de mensageria.

from datetime import datetime
from typing import Any, Protocol, Sequence
from uuid import UUID


class InboxRepository(Protocol):
    async def try_register(
        self,
        message_id: UUID,
    ) -> bool:
        ...
