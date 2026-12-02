# Caso de uso para criação de reservas e comprometimento do estoque.

import logging

from collections.abc import Callable
from uuid import uuid4

from app.application.dto import (
    CreateReservationData,
    CreateReservationResult,
)
from app.application.ports.redis_inventory_guard import (
    RedisInventoryGuard,
)
from app.application.ports.unit_of_work import (
    ReservationUnitOfWork,
)
from app.application.reservation_recovery import (
    finalize_committed_reservation,
    recover_failed_reservation,
)
from app.domain.exceptions import (
    EventNotFoundError,
    IdempotencyKeyReusedError,
    InventoryConsistencyError,
    OutOfStockError,
    RequestInProgressError,
)

from shared.api.errors import (
    APIError,
    ErrorCode,
    ErrorReason,
)
from shared.domain.validators import (
    calculate_total_amount,
    validate_quantity,
)
from shared.idempotency.reservation_id import (
    calculate_request_hash,
    generate_reservation_id,
)
from shared.redis.results import (
    InspectStockResult,
    ReserveStockResult,
)
from app.application.ports.stock_rebuilder import (
    StockRebuilder,
)
from shared.redis.types import ReservationAttempt


from app.application.integration_events import (
    build_reservation_created,
)

from shared.messaging.routing import routing_key_for

from shared.observability.context import bind_context


logger = logging.getLogger(__name__)


def _validate_reserve_result(
    result: ReserveStockResult,
) -> None:
    if result is ReserveStockResult.RESERVED:
        return

    if result is ReserveStockResult.ALREADY_RESERVED:
        raise RequestInProgressError()

    if result is ReserveStockResult.OUT_OF_STOCK:
        raise OutOfStockError()

    if result is ReserveStockResult.STOCK_NOT_INITIALIZED:
        raise APIError(
            ErrorCode.SERVICE_UNAVAILABLE,
            reason=ErrorReason.STOCK_NOT_INITIALIZED,
        )

    if result in (
        ReserveStockResult.STOCK_RECONCILING,
        ReserveStockResult.STALE_GENERATION,
        ReserveStockResult.INCONSISTENT_STATE,
    ):
        raise APIError(
            ErrorCode.SERVICE_UNAVAILABLE,
            reason=ErrorReason.STOCK_RECONCILING,
        )

    if result is ReserveStockResult.MARKER_CONFLICT:
        raise InventoryConsistencyError(
            "Conflicting Redis reservation marker."
        )

    raise InventoryConsistencyError(
        f"Unexpected Redis reservation result: {result.name}."
    )


def _validate_inspection(
    result: InspectStockResult,
) -> None:
    if result is InspectStockResult.READY:
        return

    if result is InspectStockResult.STOCK_NOT_INITIALIZED:
        raise APIError(
            ErrorCode.SERVICE_UNAVAILABLE,
            reason=ErrorReason.STOCK_NOT_INITIALIZED,
        )

    if result in (
        InspectStockResult.STOCK_RECONCILING,
        InspectStockResult.INCONSISTENT_STATE,
    ):
        raise APIError(
            ErrorCode.SERVICE_UNAVAILABLE,
            reason=ErrorReason.STOCK_RECONCILING,
        )

    raise InventoryConsistencyError(
        f"Unexpected stock inspection: {result.name}."
    )


async def create_reservation(
    data: CreateReservationData,
    uow_factory: Callable[[], ReservationUnitOfWork],
    *,
    ttl_seconds: int,
    correlation_id: str,
    redis_inventory: RedisInventoryGuard,
    stock_rebuilder: StockRebuilder | None = None,
) -> CreateReservationResult:
    validate_quantity(data.quantity)

    reservation_id = generate_reservation_id(
        data.idempotency_key,
    )

    request_hash = calculate_request_hash(
        data.event_id,
        data.quantity,
    )

    bind_context(
        event_id=data.event_id,
        reservation_id=reservation_id,
    )

    attempt: ReservationAttempt | None = None
    capacity: int | None = None
    owns_redis_reservation = False
    committed = False

    try:
        async with uow_factory() as uow:
            acquired = await uow.idempotency.try_lock(
                data.idempotency_key,
            )

            if not acquired:
                raise RequestInProgressError()

            existing = await uow.idempotency.get_by_key(
                data.idempotency_key,
            )

            if existing is not None:
                if existing.request_hash != request_hash:
                    raise IdempotencyKeyReusedError()

                reservation = await uow.reservations.get_by_id(
                    existing.reservation_id,
                )

                if reservation is None:
                    raise InventoryConsistencyError(
                        "Idempotency record has no reservation."
                    )

                return CreateReservationResult(
                    reservation=reservation,
                    replayed=True,
                )

            event = await uow.events.get_by_id(
                data.event_id,
            )

            if event is None:
                raise EventNotFoundError()

            capacity = event.capacity

            # Detectar recuperacao ativa antes de aguardar
            # o advisory lock compartilhado.
            inspection, generation = (
                await redis_inventory.inspect_stock(
                    data.event_id,
                    capacity=capacity,
                )
            )

            _validate_inspection(inspection)

            await uow.stock_coordination.acquire_shared(
                data.event_id,
            )

            # A reserva Lua revalidara a geracao e as
            # leases, protegendo a janela entre inspeção
            # e aquisição do lock.

            if generation is None:
                raise InventoryConsistencyError(
                    "Ready stock has no generation."
                )

            # Ausencia de registro de idempotencia nao
            # basta se uma reserva inconsistente existir.
            existing_reservation = (
                await uow.reservations.get_by_id(
                    reservation_id
                )
            )

            if existing_reservation is not None:
                raise InventoryConsistencyError(
                    "Reservation exists without idempotency evidence."
                )

            attempt = ReservationAttempt(
                event_id=data.event_id,
                reservation_id=reservation_id,
                quantity=data.quantity,
                request_hash=request_hash,
                owner_token=uuid4(),
                stock_generation=generation,
            )

            redis_result = await redis_inventory.reserve(
                attempt,
                capacity=capacity,
            )

            _validate_reserve_result(redis_result)

            owns_redis_reservation = True

            unit_price = await uow.inventory.reserve(
                event_id=data.event_id,
                quantity=data.quantity,
            )

            total_amount = calculate_total_amount(
                unit_price,
                data.quantity,
            )

            reservation = await uow.reservations.create(
                reservation_id=reservation_id,
                event_id=data.event_id,
                quantity=data.quantity,
                total_amount=total_amount,
                ttl_seconds=ttl_seconds,
            )

            await uow.idempotency.create(
                key=data.idempotency_key,
                request_hash=request_hash,
                reservation_id=reservation.id,
            )

            integration_event = build_reservation_created(
                reservation,
                occurred_at=await uow.reservations.current_time(),
                correlation_id=correlation_id,
            )

            await uow.outbox.add(
                message_id=integration_event.message_id,
                routing_key=routing_key_for(integration_event),
                aggregate_id=integration_event.aggregate_id,
                payload=integration_event.model_dump(mode="json"),
            )

            await uow.commit()

            committed = True

    except Exception as exc:
        if (
            isinstance(exc, APIError)
            and exc.reason is ErrorReason.STOCK_NOT_INITIALIZED
            and stock_rebuilder is not None
        ):
            # O UoW original ja foi encerrado.
            # Nunca reconstruir mantendo seu lock compartilhado.
            try:
                await stock_rebuilder.rebuild_event(
                    data.event_id
                )

            except Exception:
                logger.exception(
                    "On-demand stock reconstruction failed",
                    extra={
                        "event_id": str(data.event_id),
                    },
                )

        if (
            owns_redis_reservation
            and not committed
            and attempt is not None
            and capacity is not None
        ):
            await recover_failed_reservation(
                data,
                attempt,
                capacity=capacity,
                uow_factory=uow_factory,
                redis_inventory=redis_inventory,
            )

        elif committed:
            logger.exception(
                "Reservation committed before SQL cleanup failure",
                extra={
                    "event_id": str(data.event_id),
                    "reservation_id": str(reservation_id),
                },
            )

        raise

    if attempt is not None:
        await finalize_committed_reservation(
            attempt,
            uow_factory,
            redis_inventory,
        )

    logger.info(
        "Reservation and outbox committed",
        extra={
            "event_id": str(reservation.event_id),
            "reservation_id": str(reservation.id),
            "correlation_id": correlation_id,
            "message_id": str(integration_event.message_id),
            "event_type": integration_event.event_type,
            "result": "COMMITTED",
        },
    )

    return CreateReservationResult(
        reservation=reservation,
        replayed=False,
    )
