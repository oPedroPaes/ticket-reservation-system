# Caso de uso para listagem paginada dos eventos disponíveis no sistema.

from collections.abc import Callable

from app.modules.reservation.application.ports import EventUnitOfWork
from app.modules.reservation.domain.entities import Event


async def list_events(
    *,
    limit: int,
    offset: int,
    uow_factory: Callable[[], EventUnitOfWork],
) -> list[Event]:
    async with uow_factory() as uow:
        events = await uow.events.list(
            limit=limit,
            offset=offset,
        )

    return events