# Caso de uso para consultar os dados de um pagamento.

from collections.abc import Callable
from uuid import UUID

from app.application.ports.repositories import PaymentUnitOfWork
from app.domain.entities import Payment
from app.domain.exceptions import PaymentNotFoundError


async def get_payment(
    payment_id: UUID,
    uow_factory: Callable[[], PaymentUnitOfWork],
) -> Payment:
    async with uow_factory() as uow:
        payment = await uow.payments.get_by_id(payment_id)

        if payment is None:
            raise PaymentNotFoundError()

    return payment


async def get_reservation_payment(
    reservation_id: UUID,
    uow_factory: Callable[[], PaymentUnitOfWork],
) -> Payment:
    async with uow_factory() as uow:
        payment = await uow.payments.get_by_reservation_id(
            reservation_id,
        )

        if payment is None:
            raise PaymentNotFoundError()

    return payment