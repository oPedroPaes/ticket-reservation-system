# Definição dos endpoints HTTP relacionados aos pagamentos.

from collections.abc import Callable
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends

from app.dependencies import get_uow_factory
from app.infrastructure.database.unit_of_work import UnitOfWork
from app.modules.payment.application.get_payment import (
    get_payment,
    get_reservation_payment,
)
from app.modules.payment.domain.exceptions import PaymentNotFoundError
from shared.api.errors import APIError, ErrorCode
from shared.api.schemas import PaymentResponse

router = APIRouter(tags=["Payments"])

UowFactory = Annotated[
    Callable[[], UnitOfWork],
    Depends(get_uow_factory),
]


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