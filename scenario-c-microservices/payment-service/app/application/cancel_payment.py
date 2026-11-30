"""Compensacao idempotente de pagamentos simulados."""

import logging

from collections.abc import Callable
from time import perf_counter

from app.application.ports.repositories import (
    PaymentUnitOfWork,
)

from shared.messaging.envelope import ReservationCancelled


logger = logging.getLogger(__name__)


async def cancel_payment(
    event: ReservationCancelled,
    uow_factory: Callable[[], PaymentUnitOfWork],
) -> None:
    started = perf_counter()

    reservation_id = event.payload.reservation_id

    cancel_reason = event.payload.cancel_reason

    async with uow_factory() as uow:
        await uow.lock_reservation(reservation_id)

        registered = await uow.inbox.try_register(
            event.message_id
        )

        if not registered:
            await uow.commit()
            result = "DUPLICATE_MESSAGE"

        else:
            created = await uow.cancelled_reservations.register(
                reservation_id=reservation_id,
                cancel_reason=cancel_reason,
            )

            compensated = await uow.payments.reject_approved(
                reservation_id
            )

            await uow.commit()

            if compensated:
                result = "COMPENSATED"

            elif created:
                result = "TOMBSTONE_REGISTERED"

            else:
                result = "ALREADY_CANCELLED"

    logger.info(
        "Payment cancellation processed",
        extra={
            "message_id": str(event.message_id),
            "correlation_id": event.correlation_id,
            "reservation_id": str(reservation_id),
            "event_type": event.event_type,
            "result": result,
            "reason": cancel_reason,
            "duration_ms": round(
                (perf_counter() - started) * 1000,
                3,
            ),
        },
    )
