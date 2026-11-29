# Definição dos endpoints HTTP relacionados às reservas.

from collections.abc import Callable
from typing import Annotated, TypeAlias
from uuid import UUID

from fastapi import (
    APIRouter,
    Depends,
    Query,
    Response,
    status,
)

from app.config import Settings
from app.dependencies import (
    get_redis_inventory_guard,
    get_stock_reconciler,
    get_settings,
    get_uow_factory,
)
from app.infrastructure.database.unit_of_work import UnitOfWork
from app.modules.reservation.application.cancel_reservation import (
    cancel_reservation,
)
from app.modules.reservation.application.create_event import create_event
from app.modules.reservation.application.create_reservation import (
    create_reservation,
)
from app.modules.reservation.application.dto import (
    CreateEventData,
    CreateReservationData,
)
from app.modules.reservation.application.get_event import get_event
from app.modules.reservation.application.get_reservation import (
    get_reservation,
)
from app.modules.reservation.application.list_events import list_events
from app.modules.reservation.application.ports import (
    RedisInventoryGuard,
)
from app.modules.reservation.application.purchase import purchase
from app.modules.reservation.domain.entities import Reservation
from app.modules.reservation.domain.exceptions import (
    EventNotFoundError,
    IdempotencyKeyReusedError,
    InvalidStateTransitionError,
    OutOfStockError,
    RequestInProgressError,
    ReservationNotFoundError,
)
from app.modules.reservation.presentation.idempotency import (
    get_idempotency_key,
)
from shared.api.errors import APIError, ErrorCode
from app.modules.reservation.application.ports.stock_rebuilder import (
    StockRebuilder,
)
from shared.api.schemas import (
    EventCreate,
    EventListResponse,
    EventResponse,
    PaginationParams,
    PurchaseCreate,
    ReservationCreate,
    ReservationResponse,
)


router = APIRouter()

UowFactory = Annotated[
    Callable[[], UnitOfWork],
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

RedisInventoryDependency: TypeAlias = Annotated[
    RedisInventoryGuard,
    Depends(get_redis_inventory_guard),
]


StockRebuilderDependency: TypeAlias = Annotated[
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
    "/events",
    response_model=EventResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["Events"],
)
async def create_event_endpoint(
    payload: EventCreate,
    uow_factory: UowFactory,
    redis_inventory: RedisInventoryDependency,
) -> EventResponse:
    data = CreateEventData(
        name=payload.name,
        description=payload.description,
        event_date=payload.event_date,
        capacity=payload.capacity,
        price=payload.price,
    )

    event = await create_event(
        data,
        uow_factory,
        redis_inventory=redis_inventory,
    )

    return EventResponse.model_validate(event)


@router.get(
    "/events",
    response_model=EventListResponse,
    tags=["Events"],
)
async def list_events_endpoint(
    pagination: Annotated[PaginationParams, Query()],
    uow_factory: UowFactory,
) -> EventListResponse:
    events = await list_events(
        limit=pagination.limit,
        offset=pagination.offset,
        uow_factory=uow_factory,
    )

    return EventListResponse(
        items=[
            EventResponse.model_validate(event)
            for event in events
        ],
        limit=pagination.limit,
        offset=pagination.offset,
    )


@router.get(
    "/events/{event_id}",
    response_model=EventResponse,
    tags=["Events"],
)
async def get_event_endpoint(
    event_id: UUID,
    uow_factory: UowFactory,
) -> EventResponse:
    try:
        event = await get_event(event_id, uow_factory)

    except EventNotFoundError as exc:
        raise APIError(ErrorCode.EVENT_NOT_FOUND) from exc

    return EventResponse.model_validate(event)


@router.post(
    "/reservations",
    response_model=ReservationResponse,
    status_code=status.HTTP_201_CREATED,
    responses={200: {"model": ReservationResponse}},
    tags=["Reservations"],
)
async def create_reservation_endpoint(
    payload: ReservationCreate,
    idempotency_key: IdempotencyKey,
    response: Response,
    uow_factory: UowFactory,
    settings: AppSettings,
    redis_inventory: RedisInventoryDependency,
    stock_rebuilder: StockRebuilderDependency,
) -> ReservationResponse:
    try:
        result = await create_reservation(
            CreateReservationData(
                event_id=payload.event_id,
                quantity=payload.quantity,
                idempotency_key=idempotency_key,
            ),
            uow_factory,
            ttl_seconds=settings.reservation_ttl_seconds,
            redis_inventory=redis_inventory,
            stock_rebuilder=stock_rebuilder,
        )

    except EventNotFoundError as exc:
        raise APIError(ErrorCode.EVENT_NOT_FOUND) from exc

    except OutOfStockError as exc:
        raise APIError(ErrorCode.OUT_OF_STOCK) from exc

    except IdempotencyKeyReusedError as exc:
        raise APIError(ErrorCode.IDEMPOTENCY_KEY_REUSED) from exc

    except RequestInProgressError as exc:
        raise APIError(ErrorCode.REQUEST_IN_PROGRESS) from exc

    if result.replayed:
        response.status_code = status.HTTP_200_OK
        response.headers["Idempotent-Replayed"] = "true"

    return _reservation_response(result.reservation)


@router.get(
    "/reservations/{reservation_id}",
    response_model=ReservationResponse,
    tags=["Reservations"],
)
async def get_reservation_endpoint(
    reservation_id: UUID,
    uow_factory: UowFactory,
) -> ReservationResponse:
    try:
        reservation = await get_reservation(
            reservation_id,
            uow_factory,
        )

    except ReservationNotFoundError as exc:
        raise APIError(ErrorCode.RESERVATION_NOT_FOUND) from exc

    return _reservation_response(reservation)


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
    try:
        reservation = await cancel_reservation(
            reservation_id,
            uow_factory,
            redis_inventory=redis_inventory,
        )

    except ReservationNotFoundError as exc:
        raise APIError(ErrorCode.RESERVATION_NOT_FOUND) from exc

    except InvalidStateTransitionError as exc:
        raise APIError(ErrorCode.INVALID_STATE_TRANSITION) from exc

    return _reservation_response(reservation)


@router.post(
    "/purchases",
    response_model=ReservationResponse,
    status_code=status.HTTP_201_CREATED,
    responses={200: {"model": ReservationResponse}},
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
    try:
        result = await purchase(
            CreateReservationData(
                event_id=payload.event_id,
                quantity=payload.quantity,
                idempotency_key=idempotency_key,
            ),
            uow_factory,
            ttl_seconds=settings.reservation_ttl_seconds,
            config=settings.payment_config(),
            redis_inventory=redis_inventory,
            stock_rebuilder=stock_rebuilder,
        )

    except EventNotFoundError as exc:
        raise APIError(ErrorCode.EVENT_NOT_FOUND) from exc

    except OutOfStockError as exc:
        raise APIError(ErrorCode.OUT_OF_STOCK) from exc

    except IdempotencyKeyReusedError as exc:
        raise APIError(ErrorCode.IDEMPOTENCY_KEY_REUSED) from exc

    except RequestInProgressError as exc:
        raise APIError(ErrorCode.REQUEST_IN_PROGRESS) from exc

    except ReservationNotFoundError as exc:
        raise APIError(ErrorCode.RESERVATION_NOT_FOUND) from exc

    except InvalidStateTransitionError as exc:
        raise APIError(ErrorCode.INVALID_STATE_TRANSITION) from exc

    if result.replayed:
        response.status_code = status.HTTP_200_OK
        response.headers["Idempotent-Replayed"] = "true"

    return _reservation_response(result.reservation)
