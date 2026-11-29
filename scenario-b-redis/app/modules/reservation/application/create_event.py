# Caso de uso para criação de eventos e inicialização do estoque de ingressos.

from collections.abc import Callable
from uuid import uuid4

from app.modules.reservation.application.dto import CreateEventData
from app.modules.reservation.application.ports import EventUnitOfWork
from app.modules.reservation.domain.entities import Event
from shared.domain.validators import validate_event_pricing


async def create_event(
    data: CreateEventData,
    uow_factory: Callable[[], EventUnitOfWork],
) -> Event:
    validate_event_pricing(data.capacity, data.price)

    async with uow_factory() as uow:
        event = await uow.events.create(
            event_id=uuid4(),
            name=data.name,
            description=data.description,
            event_date=data.event_date,
            capacity=data.capacity,
            price=data.price,
        )

        await uow.commit()

    return event