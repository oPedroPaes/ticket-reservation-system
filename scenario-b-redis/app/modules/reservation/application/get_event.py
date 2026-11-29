# Caso de uso para consulta dos dados de um evento.

from collections.abc import Callable
from uuid import UUID

from app.modules.reservation.application.ports import EventUnitOfWork
from app.modules.reservation.domain.entities import Event
from app.modules.reservation.domain.exceptions import (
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