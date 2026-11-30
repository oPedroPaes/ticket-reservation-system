# Caso de uso para consulta dos dados de uma reserva.

from collections.abc import Callable
from uuid import UUID

from app.modules.reservation.application.ports import (
    ReservationUnitOfWork,
)
from app.modules.reservation.domain.entities import Reservation
from app.modules.reservation.domain.exceptions import (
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
