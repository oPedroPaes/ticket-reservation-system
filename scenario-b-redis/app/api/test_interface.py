# Endpoints de saúde e injeção de falhas para testes.

from collections.abc import Callable
from typing import Annotated

from fastapi import APIRouter, Depends
from redis.asyncio.client import Redis
from sqlalchemy import text

from app.dependencies import (
    get_redis_client,
    get_uow_factory,
)
from app.infrastructure.database.unit_of_work import UnitOfWork
from app.infrastructure.redis.connection import check_redis_health

from app.modules.payment.application.set_payment_fault import (
    set_payment_fault,
)

from shared.api.schemas import (
    HealthResponse,
    PaymentFaultRequest,
    PaymentFaultResponse,
)
from shared.payment.simulator import PaymentFaultMode


router = APIRouter()


UowFactory = Annotated[
    Callable[[], UnitOfWork],
    Depends(get_uow_factory),
]

@router.get("/health", response_model=HealthResponse)
async def health(
    factory: UowFactory,
    redis_client: Annotated[Redis, Depends(get_redis_client)],
) -> HealthResponse:
    async with factory() as uow:
        await uow.session.execute(text("SELECT 1"))

    await check_redis_health(redis_client)

    return HealthResponse(status="healthy")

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
