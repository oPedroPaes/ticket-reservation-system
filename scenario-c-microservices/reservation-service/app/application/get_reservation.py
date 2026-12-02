# Caso de uso para consulta dos dados de uma reserva.

from collections.abc import Callable
from uuid import UUID

from app.application.ports.unit_of_work import (
    ReservationUnitOfWork,
)
from app.domain.entities import Reservation
from app.domain.exceptions import (
    ReservationNotFoundError,
)


async def get_reservation(
    reservation_id: UUID,
    uow_factory: Callable[[], ReservationUnitOfWork],
) -> Reservation:
    async with uow_factory() as uow:
        reservation = await uow.reservations.get_by_id(
            reservation_id,
        )

        if reservation is None:
            raise ReservationNotFoundError()

    return reservation
