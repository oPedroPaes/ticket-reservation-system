from collections.abc import Callable

from app.modules.payment.application.ports import PaymentUnitOfWork
from shared.payment.simulator import PaymentFaultMode


async def set_payment_fault(
    mode: PaymentFaultMode,
    uow_factory: Callable[[], PaymentUnitOfWork],
) -> PaymentFaultMode:
    async with uow_factory() as uow:
        await uow.payment_fault.set_mode(mode)

        await uow.commit()

    return mode