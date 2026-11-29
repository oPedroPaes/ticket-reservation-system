# Caso de uso que coordena a reserva, o pagamento e a emissão de ingressos.

from collections.abc import Callable

from app.modules.reservation.application.confirm_reservation import (
    complete_payment,
)
from app.modules.reservation.application.create_reservation import (
    create_reservation,
)
from app.modules.reservation.application.dto import (
    CreateReservationData,
    CreateReservationResult,
)
from app.modules.reservation.application.ports.unit_of_work import (
    PurchaseUnitOfWork,
)
from shared.observability.context import bind_context
from shared.payment.simulator import PaymentConfig


async def purchase(
    data: CreateReservationData,
    uow_factory: Callable[[], PurchaseUnitOfWork],
    *,
    ttl_seconds: int,
    config: PaymentConfig,
) -> CreateReservationResult:
    bind_context(event_id=data.event_id)

    created = await create_reservation(
        data,
        uow_factory,
        ttl_seconds=ttl_seconds,
    )

    bind_context(reservation_id=created.reservation.id)

    if created.replayed:
        return created

    completed = await complete_payment(
        created.reservation.id,
        uow_factory,
        config=config,
    )

    return CreateReservationResult(
        reservation=completed.reservation,
        replayed=False,
    )
