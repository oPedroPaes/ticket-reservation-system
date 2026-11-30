"""Despacho dos eventos consumidos pelo Payment Service."""

from collections.abc import Callable

from app.application.cancel_payment import cancel_payment
from app.application.process_payment import process_payment

from app.application.ports.repositories import (
    PaymentUnitOfWork,
)

from shared.messaging.envelope import (
    IntegrationEvent,
    ReservationCreated,
    ReservationCancelled,
)

from shared.messaging.exceptions import PermanentMessageError
from shared.payment.simulator import PaymentConfig


class PaymentEventHandler:
    def __init__(
        self,
        *,
        uow_factory: Callable[[], PaymentUnitOfWork],
        config: PaymentConfig,
    ) -> None:
        self._uow_factory = uow_factory
        self._config = config

    async def __call__(
        self,
        event: IntegrationEvent,
    ) -> None:
        if isinstance(event, ReservationCreated):
            await process_payment(
                event,
                self._uow_factory,
                config=self._config,
            )

        elif isinstance(event, ReservationCancelled):
            await cancel_payment(
                event,
                self._uow_factory,
            )

        else:
            raise PermanentMessageError(
                "Unsupported Payment Service event"
            )
