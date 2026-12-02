# Caso de uso para consulta dos dados de um evento.

from collections.abc import Callable
from uuid import UUID

from app.application.ports.unit_of_work import EventUnitOfWork
from app.domain.entities import Event
from app.domain.exceptions import (
    EventNotFoundError,
)


async def get_event(
    event_id: UUID,
    uow_factory: Callable[[], EventUnitOfWork],
) -> Event:
    async with uow_factory() as uow:
        event = await uow.events.get_by_id(event_id)

        if event is None:
            raise EventNotFoundError()

    return event