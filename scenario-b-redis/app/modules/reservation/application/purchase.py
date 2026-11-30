# Caso de uso que coordena a reserva, o pagamento e a emissão de ingressos.

from collections.abc import Callable

from app.modules.reservation.application.ports.stock_rebuilder import (
    StockRebuilder,
)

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
from app.modules.reservation.application.get_reservation import (
    get_reservation,
)
from app.modules.reservation.application.ports.unit_of_work import (
    PurchaseUnitOfWork,
)
from app.modules.reservation.domain.enums import ReservationStatus
from app.modules.reservation.domain.exceptions import (
    InvalidStateTransitionError,
)
from shared.observability.context import bind_context
from shared.payment.simulator import PaymentConfig
from app.modules.reservation.application.ports import (
    RedisInventoryGuard,
)

async def purchase(
    data: CreateReservationData,
    uow_factory: Callable[[], PurchaseUnitOfWork],
    *,
    ttl_seconds: int,
    config: PaymentConfig,
    redis_inventory: RedisInventoryGuard,
    stock_rebuilder: StockRebuilder | None = None,
) -> CreateReservationResult:
    bind_context(event_id=data.event_id)

    created = await create_reservation(
        data,
        uow_factory,
        ttl_seconds=ttl_seconds,
        redis_inventory=redis_inventory,
        stock_rebuilder=stock_rebuilder,
    )

    bind_context(reservation_id=created.reservation.id)

    if created.replayed:
        return created

    try:
        completed = await complete_payment(
            created.reservation.id,
            uow_factory,
            config=config,
            redis_inventory=redis_inventory,
        )

    except InvalidStateTransitionError:
        # A reserva pode ter sido cancelada antes da simulação.
        reservation = await get_reservation(
            created.reservation.id,
            uow_factory,
        )

        if reservation.status != ReservationStatus.CANCELLED:
            raise

        return CreateReservationResult(
            reservation=reservation,
            replayed=False,
        )

    return CreateReservationResult(
        reservation=completed.reservation,
        replayed=False,
    )
