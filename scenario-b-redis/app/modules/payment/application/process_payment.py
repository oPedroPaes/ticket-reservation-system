# Caso de uso para processar e registrar o resultado de um pagamento.

from collections.abc import Callable
from uuid import UUID

from app.modules.payment.application.dto import PaymentSimulationResult
from app.modules.payment.application.ports import PaymentUnitOfWork
from app.modules.payment.domain.enums import PaymentStatus
from shared.payment.simulator import (
    PaymentConfig,
    PaymentTimeoutError,
    PaymentUnavailableError,
    simulate_payment,
)


async def process_payment(
    reservation_id: UUID,
    uow_factory: Callable[[], PaymentUnitOfWork],
    *,
    config: PaymentConfig,
) -> PaymentSimulationResult:
    async with uow_factory() as uow:
        mode = await uow.payment_fault.get_mode()

    try:
        outcome = await simulate_payment(
            reservation_id,
            config,
            mode,
        )

    except (PaymentTimeoutError, PaymentUnavailableError):
        return PaymentSimulationResult(
            status=PaymentStatus.REJECTED,
            technical_failure=True,
        )

    return PaymentSimulationResult(
        status=PaymentStatus(outcome.value),
    )