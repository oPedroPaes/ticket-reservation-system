# Interfaces das dependências externas utilizadas pelos casos de uso.

from collections.abc import Sequence
from types import TracebackType
from typing import Protocol, Self
from uuid import UUID

from app.application.dto import CreateTicketData
from app.domain.entities import Ticket


from app.application.ports.messaging import InboxRepository


class TicketRepository(Protocol):
    async def create_many(
        self,
        tickets: Sequence[CreateTicketData],
    ) -> list[Ticket]:
        ...

    async def get_by_id(
        self,
        ticket_id: UUID,
    ) -> Ticket | None:
        ...

    async def list_by_reservation_id(
        self,
        reservation_id: UUID,
    ) -> list[Ticket]:
        ...


class TicketUnitOfWork(Protocol):
    @property
    def inbox(self) -> InboxRepository:
        ...

    @property
    def tickets(self) -> TicketRepository:
        ...

    async def lock_reservation(
        self,
        reservation_id: UUID,
    ) -> None:
        ...

    async def commit(self) -> None:
        ...

    async def __aenter__(self) -> Self:
        ...

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        ...
