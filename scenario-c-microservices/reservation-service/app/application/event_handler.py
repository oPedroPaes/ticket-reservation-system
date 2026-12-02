"""Processamento transacional dos resultados de pagamento."""

import logging

from collections.abc import Callable
from time import perf_counter

from app.application.cancellation import (
    cancel_locked_reservation,
)

from app.application.integration_events import (
    build_reservation_confirmed,
    persist_integration_event,
)

from app.application.ports.redis_inventory_guard import (
    RedisInventoryGuard,
)

from app.application.ports.unit_of_work import (
    ReservationUnitOfWork,
)

from app.application.stock_compensation import (
    AuthorizedCompensation,
    compensate_committed_reservation,
)

from app.application.transitions import confirm_pending

from app.domain.entities import Reservation

from app.domain.enums import (
    CancelReason,
    ReservationStatus,
)

from app.domain.exceptions import InventoryConsistencyError

from shared.messaging.envelope import (
    IntegrationEvent,
    PaymentApproved,
    PaymentRejected,
)

from shared.messaging.exceptions import PermanentMessageError


logger = logging.getLogger(__name__)


async def validate_terminal_result(
    event: PaymentApproved | PaymentRejected,
    reservation: Reservation,
    uow: ReservationUnitOfWork,
) -> None:
    if reservation.status == ReservationStatus.CONFIRMED:
        if isinstance(event, PaymentApproved):
            return

        raise PermanentMessageError(
            "PaymentRejected conflicts with confirmed reservation"
        )

    if reservation.status != ReservationStatus.CANCELLED:
        raise InventoryConsistencyError(
            "Expected a terminal reservation"
        )

    reason = reservation.cancel_reason

    if isinstance(event, PaymentApproved):
        if reason in (
            CancelReason.USER_REQUEST,
            CancelReason.EXPIRED,
        ):
            has_cancellation = await uow.outbox.has_event(
                aggregate_id=reservation.id,
                routing_key="reservation.cancelled",
            )

            if has_cancellation:
                return

            raise PermanentMessageError(
                "PaymentApproved conflicts with cancellation "
                "without a compensation event"
            )

        raise PermanentMessageError(
            "PaymentApproved conflicts with rejected reservation"
        )

    # Rejeicoes posteriores a cancelamento manual ou expiracao
    # nao podem substituir o motivo da transicao vencedora.
    if reason in (
        CancelReason.USER_REQUEST,
        CancelReason.EXPIRED,
    ):
        return

    if reason == CancelReason(event.payload.reason):
        return

    raise PermanentMessageError(
        "PaymentRejected conflicts with previous rejection reason"
    )


class ReservationEventHandler:
    def __init__(
        self,
        *,
        uow_factory: Callable[[], ReservationUnitOfWork],
        redis_inventory: RedisInventoryGuard,
    ) -> None:
        self._uow_factory = uow_factory
        self._redis_inventory = redis_inventory

    async def __call__(
        self,
        event: IntegrationEvent,
    ) -> None:
        if not isinstance(
            event,
            (PaymentApproved, PaymentRejected),
        ):
            raise PermanentMessageError(
                "Unsupported Reservation Service event"
            )

        started = perf_counter()

        context = {
            "message_id": str(event.message_id),
            "correlation_id": event.correlation_id,
            "reservation_id": str(event.aggregate_id),
            "event_type": event.event_type,
        }

        authorization: AuthorizedCompensation | None = None

        result = None
        reason = None

        try:
            async with self._uow_factory() as uow:
                registered = await uow.inbox.try_register(
                    event.message_id
                )

                if not registered:
                    result = "DUPLICATE_MESSAGE"

                else:
                    reservation = await uow.reservations.get_for_update(
                        event.aggregate_id
                    )

                    if reservation is None:
                        raise PermanentMessageError(
                            "Payment result references unknown reservation"
                        )

                    context["event_id"] = str(
                        reservation.event_id
                    )

                    decision_time = (
                        await uow.reservations.current_time()
                    )

                    if (
                        reservation.status
                        != ReservationStatus.PENDING_PAYMENT
                    ):
                        await validate_terminal_result(
                            event,
                            reservation,
                            uow,
                        )

                        result = "TERMINAL_NO_OP"

                    elif (
                        isinstance(event, PaymentApproved)
                        and decision_time < reservation.expires_at
                    ):
                        confirmed = await confirm_pending(
                            reservation,
                            uow.reservations,
                        )

                        if confirmed is None:
                            raise InventoryConsistencyError(
                                "Locked reservation could not be confirmed"
                            )

                        integration_event = (
                            build_reservation_confirmed(
                                confirmed,
                                occurred_at=decision_time,
                                correlation_id=event.correlation_id,
                            )
                        )

                        await persist_integration_event(
                            integration_event,
                            uow,
                        )

                        result = "CONFIRMED"

                    else:
                        late_approval = isinstance(
                            event,
                            PaymentApproved,
                        )

                        cancel_reason = (
                            CancelReason.EXPIRED
                            if late_approval
                            else CancelReason(event.payload.reason)
                        )

                        await uow.stock_coordination.acquire_shared(
                            reservation.event_id
                        )

                        cancellation = (
                            await cancel_locked_reservation(
                                reservation,
                                cancel_reason,
                                uow,
                                redis_inventory=self._redis_inventory,
                                occurred_at=(
                                    await uow.reservations.current_time()
                                ),
                                correlation_id=event.correlation_id,
                                publish_cancellation=late_approval,
                            )
                        )

                        authorization = cancellation.authorization

                        result = "CANCELLED"
                        reason = cancel_reason.value

                await uow.commit()

        except PermanentMessageError as exc:
            logger.error(
                "Reservation payment result rejected",
                extra={
                    **context,
                    "result": "INTEGRITY_CONFLICT",
                    "reason": str(exc),
                },
            )

            raise

        # Somente alcancado apos commit conhecido e
        # encerramento bem-sucedido da UoW comercial.
        if authorization is not None:
            await compensate_committed_reservation(
                authorization,
                self._uow_factory,
                self._redis_inventory,
            )

        logger.info(
            "Reservation payment result processed",
            extra={
                **context,
                "result": result,
                "reason": reason,
                "duration_ms": round(
                    (perf_counter() - started) * 1000,
                    3,
                ),
            },
        )
