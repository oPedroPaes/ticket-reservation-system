# Definição dos endpoints HTTP relacionados aos pagamentos.

from collections.abc import Callable
from typing import Annotated, TypeAlias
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
    get_uow_factory,
)
from app.infrastructure.database.unit_of_work import UnitOfWork
from app.modules.payment.application.get_payment import (
    get_payment,
    get_reservation_payment,
)
from app.modules.payment.domain.exceptions import PaymentNotFoundError
from app.modules.reservation.application.confirm_reservation import (
    complete_payment,
)
from app.modules.reservation.application.ports import (
    RedisInventoryGuard,
)
from app.modules.reservation.domain.exceptions import (
    InvalidStateTransitionError,
    ReservationNotFoundError,
)
from shared.api.errors import APIError, ErrorCode
from shared.api.schemas import (
    PaymentCreate,
    PaymentResponse,
)


router = APIRouter(tags=["Payments"])

UowFactory = Annotated[
    Callable[[], UnitOfWork],
    Depends(get_uow_factory),
]

AppSettings = Annotated[
    Settings,
    Depends(get_settings),
]

RedisInventoryDependency: TypeAlias = Annotated[
    RedisInventoryGuard,
    Depends(get_redis_inventory_guard),
]


@router.post(
    "/payments",
    response_model=PaymentResponse,
    status_code=status.HTTP_201_CREATED,
    responses={200: {"model": PaymentResponse}},
)
async def create_payment_endpoint(
    payload: PaymentCreate,
    response: Response,
    uow_factory: UowFactory,
    settings: AppSettings,
    redis_inventory: RedisInventoryDependency,
) -> PaymentResponse:
    try:
        result = await complete_payment(
            payload.reservation_id,
            uow_factory,
            config=settings.payment_config(),
            redis_inventory=redis_inventory,
        )

    except ReservationNotFoundError as exc:
        raise APIError(ErrorCode.RESERVATION_NOT_FOUND) from exc

    except InvalidStateTransitionError as exc:
        raise APIError(ErrorCode.INVALID_STATE_TRANSITION) from exc

    if result.replayed:
        response.status_code = status.HTTP_200_OK

    return PaymentResponse.model_validate(result.payment)


@router.get(
    "/payments/{payment_id}",
    response_model=PaymentResponse,
)
async def get_payment_endpoint(
    payment_id: UUID,
    uow_factory: UowFactory,
) -> PaymentResponse:
    try:
        payment = await get_payment(
            payment_id,
            uow_factory,
        )

    except PaymentNotFoundError as exc:
        raise APIError(ErrorCode.PAYMENT_NOT_FOUND) from exc

    return PaymentResponse.model_validate(payment)


@router.get(
    "/reservations/{reservation_id}/payment",
    response_model=PaymentResponse,
)
async def get_reservation_payment_endpoint(
    reservation_id: UUID,
    uow_factory: UowFactory,
) -> PaymentResponse:
    try:
        payment = await get_reservation_payment(
            reservation_id,
            uow_factory,
        )

    except PaymentNotFoundError as exc:
        raise APIError(ErrorCode.PAYMENT_NOT_FOUND) from exc

    return PaymentResponse.model_validate(payment)
