"""Configuracao persistente do simulador."""

from collections.abc import Callable
from typing import Annotated

from fastapi import APIRouter, Depends

from app.dependencies import get_uow_factory
from app.infrastructure.database.unit_of_work import UnitOfWork
from app.application.set_payment_fault import set_payment_fault
from shared.api.schemas import PaymentFaultRequest
from shared.api.schemas import PaymentFaultResponse
from shared.payment.simulator import PaymentFaultMode

router = APIRouter(tags=["Test"])

UowFactory = Annotated[
    Callable[[], UnitOfWork],
    Depends(get_uow_factory),
]


@router.post(
    "/test/payment-fault",
    response_model=PaymentFaultResponse,
    tags=["Test"],
)
async def set_payment_fault_endpoint(
    payload: PaymentFaultRequest,
    factory: UowFactory,
) -> PaymentFaultResponse:
    mode = await set_payment_fault(
        PaymentFaultMode(payload.mode.value),
        factory,
    )

    return PaymentFaultResponse(mode=mode.value)
