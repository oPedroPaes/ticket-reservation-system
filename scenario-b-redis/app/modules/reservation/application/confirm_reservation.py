# Caso de uso para confirmação de reservas após aprovação do pagamento.

from collections.abc import Callable
from dataclasses import dataclass
from uuid import UUID, uuid4

from app.modules.payment.application.process_payment import process_payment
from app.modules.payment.domain.entities import Payment
from app.modules.payment.domain.enums import PaymentStatus
from app.modules.reservation.application.ports import (
    RedisInventoryGuard,
)
from app.modules.reservation.application.ports.unit_of_work import (
    PurchaseUnitOfWork,
)
from app.modules.reservation.application.stock_compensation import (
    AuthorizedCompensation,
    compensate_committed_reservation,
    prepare_stock_compensation,
)
from app.modules.reservation.application.transitions import (
    cancel_pending,
    confirm_pending,
)
from app.modules.reservation.domain.entities import Reservation
from app.modules.reservation.domain.enums import (
    CancelReason,
    ReservationStatus,
)
from app.modules.reservation.domain.exceptions import (
    InvalidStateTransitionError,
    ReservationNotFoundError,
)
from app.modules.ticket.application.dto import IssueTicketsData
from app.modules.ticket.application.issue_tickets import issue_tickets
from shared.observability.context import bind_context
from shared.payment.simulator import PaymentConfig


@dataclass(frozen=True, slots=True)
class CompletePaymentResult:
    reservation: Reservation
    payment: Payment
    replayed: bool


async def complete_payment(
    reservation_id: UUID,
    uow_factory: Callable[[], PurchaseUnitOfWork],
    *,
    config: PaymentConfig,
    redis_inventory: RedisInventoryGuard,
) -> CompletePaymentResult:
    bind_context(reservation_id=reservation_id)

    async with uow_factory() as uow:
        reservation = await uow.reservations.get_for_update(
            reservation_id,
        )

        if reservation is None:
            raise ReservationNotFoundError()

        bind_context(event_id=reservation.event_id)

        existing = await uow.payments.get_by_reservation_id(
            reservation_id,
        )

        if existing is not None:
            return CompletePaymentResult(
                reservation=reservation,
                payment=existing,
                replayed=True,
            )

        if reservation.status == ReservationStatus.CONFIRMED:
            raise InvalidStateTransitionError(
                "Confirmed reservation has no payment."
            )

        if reservation.status != ReservationStatus.PENDING_PAYMENT:
            raise InvalidStateTransitionError()

    simulation = await process_payment(
        reservation_id,
        uow_factory,
        config=config,
    )

    authorization: AuthorizedCompensation | None = None

    async with uow_factory() as uow:
        reservation = await uow.reservations.get_for_update(
            reservation_id,
        )

        if reservation is None:
            raise ReservationNotFoundError()

        existing = await uow.payments.get_by_reservation_id(
            reservation_id,
        )

        if existing is not None:
            return CompletePaymentResult(
                reservation=reservation,
                payment=existing,
                replayed=True,
            )

        if reservation.status == ReservationStatus.CONFIRMED:
            raise RuntimeError(
                "Confirmed reservation has no payment."
            )

        decision_time = await uow.reservations.current_time()

        if reservation.status == ReservationStatus.CANCELLED:
            payment_status = PaymentStatus.REJECTED

        elif reservation.status == ReservationStatus.PENDING_PAYMENT:
            reason = None

            if decision_time >= reservation.expires_at:
                reason = CancelReason.EXPIRED

            elif simulation.technical_failure:
                reason = CancelReason.PAYMENT_ERROR

            elif simulation.status == PaymentStatus.REJECTED:
                reason = CancelReason.PAYMENT_REJECTED

            elif simulation.status != PaymentStatus.APPROVED:
                raise RuntimeError(
                    "Unexpected payment simulation status."
                )

            if reason is not None:
                await uow.stock_coordination.acquire_shared(
                    reservation.event_id,
                )

                updated = await cancel_pending(
                    reservation,
                    reason,
                    uow.reservations,
                    uow.inventory,
                )

                if updated is None:
                    raise RuntimeError(
                        "Locked reservation could not be cancelled."
                    )

                reservation = updated

                authorization = await prepare_stock_compensation(
                    reservation,
                    uow,
                    redis_inventory,
                )

                payment_status = PaymentStatus.REJECTED

            else:
                updated = await confirm_pending(
                    reservation,
                    uow.reservations,
                )

                if updated is None:
                    raise RuntimeError(
                        "Locked reservation could not be confirmed."
                    )

                reservation = updated
                payment_status = PaymentStatus.APPROVED

        else:
            raise RuntimeError(
                "Unexpected reservation status."
            )

        payment = await uow.payments.create(
            payment_id=uuid4(),
            reservation_id=reservation.id,
            amount=reservation.total_amount,
            status=payment_status,
            processed_at=decision_time,
        )

        if payment_status == PaymentStatus.APPROVED:
            await issue_tickets(
                IssueTicketsData(
                    reservation_id=reservation.id,
                    event_id=reservation.event_id,
                    quantity=reservation.quantity,
                ),
                uow.tickets,
            )

        await uow.commit()

    if authorization is not None:
        await compensate_committed_reservation(
            authorization,
            uow_factory,
            redis_inventory,
        )

    return CompletePaymentResult(
        reservation=reservation,
        payment=payment,
        replayed=False,
    )
