"""Endpoints HTTP de compras assincronas e reservas."""

from collections.abc import Callable
from typing import Annotated
from uuid import UUID

from fastapi import (
    APIRouter,
    Depends,
    Response,
    status,
)

from app.config import Settings

from app.dependencies import (
    get_redis_inventory_guard,
    get_settings,
    get_stock_reconciler,
    get_uow_factory,
)

from app.application.dto import CreateReservationData

from app.application.get_reservation import get_reservation

from app.application.purchase import purchase

from app.application.cancel_reservation import cancel_reservation

from app.application.ports.unit_of_work import (
    ReservationUnitOfWork,
)

from app.application.ports.redis_inventory_guard import (
    RedisInventoryGuard,
)

from app.application.ports.stock_rebuilder import (
    StockRebuilder,
)

from app.domain.entities import Reservation

from app.domain.exceptions import (
    EventNotFoundError,
    IdempotencyKeyReusedError,
    InvalidStateTransitionError,
    OutOfStockError,
    RequestInProgressError,
    ReservationNotFoundError,
)

from app.presentation.correlation import (
    resolve_correlation_id,
)

from app.presentation.idempotency import (
    get_idempotency_key,
)

from shared.api.errors import APIError, ErrorCode

from shared.api.schemas import (
    PurchaseCreate,
    ReservationResponse,
)

from shared.observability.context import bind_context


router = APIRouter()


UowFactory = Annotated[
    Callable[[], ReservationUnitOfWork],
    Depends(get_uow_factory),
]

AppSettings = Annotated[
    Settings,
    Depends(get_settings),
]

IdempotencyKey = Annotated[
    str,
    Depends(get_idempotency_key),
]

RedisInventoryDependency = Annotated[
    RedisInventoryGuard,
    Depends(get_redis_inventory_guard),
]

StockRebuilderDependency = Annotated[
    StockRebuilder,
    Depends(get_stock_reconciler),
]


def _reservation_response(
    reservation: Reservation,
) -> ReservationResponse:
    return ReservationResponse(
        reservation_id=reservation.id,
        event_id=reservation.event_id,
        quantity=reservation.quantity,
        total_amount=reservation.total_amount,
        status=reservation.status.value,
        cancel_reason=(
            reservation.cancel_reason.value
            if reservation.cancel_reason is not None
            else None
        ),
        expires_at=reservation.expires_at,
        created_at=reservation.created_at,
    )


@router.post(
    "/purchases",
    response_model=ReservationResponse,
    status_code=status.HTTP_202_ACCEPTED,
    responses={
        200: {"model": ReservationResponse},
    },
    tags=["Purchases"],
)
async def purchase_endpoint(
    payload: PurchaseCreate,
    idempotency_key: IdempotencyKey,
    response: Response,
    uow_factory: UowFactory,
    settings: AppSettings,
    redis_inventory: RedisInventoryDependency,
    stock_rebuilder: StockRebuilderDependency,
) -> ReservationResponse:
    bind_context(event_id=payload.event_id)

    correlation_id = resolve_correlation_id()

    try:
        result = await purchase(
            CreateReservationData(
                event_id=payload.event_id,
                quantity=payload.quantity,
                idempotency_key=idempotency_key,
            ),
            uow_factory,
            ttl_seconds=settings.reservation_ttl_seconds,
            correlation_id=correlation_id,
            redis_inventory=redis_inventory,
            stock_rebuilder=stock_rebuilder,
        )

    except EventNotFoundError as exc:
        raise APIError(
            ErrorCode.EVENT_NOT_FOUND
        ) from exc

    except OutOfStockError as exc:
        raise APIError(
            ErrorCode.OUT_OF_STOCK
        ) from exc

    except IdempotencyKeyReusedError as exc:
        raise APIError(
            ErrorCode.IDEMPOTENCY_KEY_REUSED
        ) from exc

    except RequestInProgressError as exc:
        raise APIError(
            ErrorCode.REQUEST_IN_PROGRESS
        ) from exc

    if result.replayed:
        response.status_code = status.HTTP_200_OK
        response.headers["Idempotent-Replayed"] = "true"

    return _reservation_response(
        result.reservation
    )


@router.get(
    "/reservations/{reservation_id}",
    response_model=ReservationResponse,
    tags=["Reservations"],
)
async def get_reservation_endpoint(
    reservation_id: UUID,
    uow_factory: UowFactory,
) -> ReservationResponse:
    bind_context(
        reservation_id=reservation_id,
    )

    try:
        reservation = await get_reservation(
            reservation_id,
            uow_factory,
        )

    except ReservationNotFoundError as exc:
        raise APIError(
            ErrorCode.RESERVATION_NOT_FOUND
        ) from exc

    bind_context(
        event_id=reservation.event_id,
    )

    return _reservation_response(
        reservation
    )


@router.post(
    "/reservations/{reservation_id}/cancel",
    response_model=ReservationResponse,
    status_code=status.HTTP_200_OK,
    tags=["Reservations"],
)
async def cancel_reservation_endpoint(
    reservation_id: UUID,
    uow_factory: UowFactory,
    redis_inventory: RedisInventoryDependency,
) -> ReservationResponse:
    bind_context(reservation_id=reservation_id)

    correlation_id = resolve_correlation_id()

    try:
        reservation = await cancel_reservation(
            reservation_id,
            uow_factory,
            redis_inventory=redis_inventory,
            correlation_id=correlation_id,
        )

    except ReservationNotFoundError as exc:
        raise APIError(
            ErrorCode.RESERVATION_NOT_FOUND
        ) from exc

    except InvalidStateTransitionError as exc:
        raise APIError(
            ErrorCode.INVALID_STATE_TRANSITION
        ) from exc

    return _reservation_response(reservation)
