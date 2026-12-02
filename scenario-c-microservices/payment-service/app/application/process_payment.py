"""Processamento assincrono e idempotente de pagamentos."""

import logging

from collections.abc import Callable
from decimal import Decimal
from time import perf_counter
from uuid import uuid4

from app.application.integration_events import (
    build_payment_result,
)

from app.application.ports.repositories import (
    PaymentUnitOfWork,
)

from app.domain.enums import PaymentStatus

from shared.messaging.envelope import ReservationCreated
from shared.messaging.exceptions import PermanentMessageError
from shared.messaging.routing import routing_key_for

from shared.payment.simulator import (
    PaymentConfig,
    PaymentOutcome,
    PaymentTimeoutError,
    PaymentUnavailableError,
    simulate_payment,
)


logger = logging.getLogger(__name__)


async def process_payment(
    event: ReservationCreated,
    uow_factory: Callable[[], PaymentUnitOfWork],
    *,
    config: PaymentConfig,
) -> None:
    started = perf_counter()

    payload = event.payload
    reservation_id = payload.reservation_id
    amount = Decimal(payload.total_amount)

    def log_result(result, reason=None):
        logger.info(
            "Payment processing",
            extra={
                "message_id": str(event.message_id),
                "correlation_id": event.correlation_id,
                "reservation_id": str(reservation_id),
                "event_id": str(payload.event_id),
                "event_type": event.event_type,
                "result": result,
                "reason": reason,
                "duration_ms": round(
                    (perf_counter() - started) * 1000,
                    3,
                ),
            },
        )

    # Fase 1: admissao.
    async with uow_factory() as uow:
        await uow.lock_reservation(reservation_id)

        if await uow.inbox.exists(event.message_id):
            await uow.commit()
            log_result("DUPLICATE_MESSAGE")
            return

        existing = await uow.payments.get_by_reservation_id(
            reservation_id
        )

        if existing is not None:
            if existing.amount != amount:
                raise PermanentMessageError(
                    "Conflicting payment amount for reservation"
                )

            await uow.inbox.try_register(event.message_id)
            await uow.commit()

            log_result("DUPLICATE_RESERVATION")
            return

        tombstone = await uow.cancelled_reservations.get_reason(
            reservation_id
        )

        if tombstone is not None:
            await uow.inbox.try_register(event.message_id)
            await uow.commit()

            log_result("SKIPPED_CANCELLED", tombstone)
            return

        now = await uow.current_time()

        expired_at_admission = now >= payload.expires_at

        mode = (
            None
            if expired_at_admission
            else await uow.payment_fault.get_mode()
        )

    # A UoW de admissao ja foi encerrada.
    # Nenhuma sessao SQL ou advisory lock fica retido.
    rejection_reason = None

    if expired_at_admission:
        rejection_reason = "EXPIRED"

    else:
        log_result("SIMULATION_STARTED")

        try:
            outcome = await simulate_payment(
                reservation_id,
                config,
                mode,
            )

        except (
            PaymentTimeoutError,
            PaymentUnavailableError,
        ):
            rejection_reason = "PAYMENT_ERROR"

        else:
            if outcome == PaymentOutcome.REJECTED:
                rejection_reason = "PAYMENT_REJECTED"

    # Fase 2: conclusao transacional.
    async with uow_factory() as uow:
        await uow.lock_reservation(reservation_id)

        if await uow.inbox.exists(event.message_id):
            await uow.commit()
            log_result("DUPLICATE_MESSAGE")
            return

        existing = await uow.payments.get_by_reservation_id(
            reservation_id
        )

        if existing is not None:
            if existing.amount != amount:
                raise PermanentMessageError(
                    "Conflicting payment amount for reservation"
                )

            await uow.inbox.try_register(event.message_id)
            await uow.commit()

            log_result("DUPLICATE_RESERVATION")
            return

        tombstone = await uow.cancelled_reservations.get_reason(
            reservation_id
        )

        now = await uow.current_time()

        registered = await uow.inbox.try_register(
            event.message_id
        )

        if not registered:
            await uow.commit()
            log_result("DUPLICATE_MESSAGE")
            return

        # O cancelamento conhecido prevalece sobre
        # qualquer resultado do simulador.
        if tombstone is not None:
            status = PaymentStatus.REJECTED

        else:
            if now >= payload.expires_at:
                rejection_reason = "EXPIRED"

            status = (
                PaymentStatus.APPROVED
                if rejection_reason is None
                else PaymentStatus.REJECTED
            )

        payment = await uow.payments.create(
            payment_id=uuid4(),
            reservation_id=reservation_id,
            amount=amount,
            status=status,
            processed_at=now,
        )

        # Se o cancelamento ja e conhecido, Reservation
        # nao precisa receber outro resultado comercial.
        if tombstone is None:
            integration_event = build_payment_result(
                reservation_id=reservation_id,
                payment_id=payment.id,
                occurred_at=now,
                correlation_id=event.correlation_id,
                rejection_reason=rejection_reason,
            )

            await uow.outbox.add(
                message_id=integration_event.message_id,
                routing_key=routing_key_for(
                    integration_event
                ),
                aggregate_id=reservation_id,
                payload=integration_event.model_dump(
                    mode="json"
                ),
            )

        await uow.commit()

    log_result(
        payment.status.value,
        tombstone or rejection_reason,
    )
