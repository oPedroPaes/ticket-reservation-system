# Implementação da persistência e consulta dos pagamentos.

from datetime import datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.domain.entities import Payment
from app.domain.enums import PaymentStatus
from app.infrastructure.database.models import (
    PaymentFaultModel,
    PaymentModel,
)
from shared.domain.validators import (
    DomainValidationError,
    validate_price,
)
from shared.payment.simulator import PaymentFaultMode


class PostgresPaymentRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    @staticmethod
    def _to_entity(model: PaymentModel) -> Payment:
        return Payment(
            id=model.id,
            reservation_id=model.reservation_id,
            amount=model.amount,
            status=PaymentStatus(model.status),
            processed_at=model.processed_at,
        )

    async def create(
        self,
        *,
        payment_id: UUID,
        reservation_id: UUID,
        amount: Decimal,
        status: PaymentStatus,
        processed_at: datetime | None = None,
    ) -> Payment:
        validate_price(amount)

        if status == PaymentStatus.PENDING:
            if processed_at is not None:
                raise DomainValidationError(
                    "Pending payment cannot have a processing timestamp."
                )

        elif processed_at is not None:
            if processed_at.utcoffset() is None:
                raise DomainValidationError(
                    "Processing timestamp must have a timezone."
                )

        model = PaymentModel(
            id=payment_id,
            reservation_id=reservation_id,
            amount=amount,
            status=status.value,
            processed_at=(
                None
                if status == PaymentStatus.PENDING
                else (
                    processed_at
                    if processed_at is not None
                    else func.clock_timestamp()
                )
            ),
        )

        self._session.add(model)

        await self._session.flush()
        await self._session.refresh(model)

        return self._to_entity(model)

    async def get_by_id(
        self,
        payment_id: UUID,
    ) -> Payment | None:
        model = await self._session.get(
            PaymentModel,
            payment_id,
        )

        if model is None:
            return None

        return self._to_entity(model)

    async def get_by_reservation_id(
        self,
        reservation_id: UUID,
    ) -> Payment | None:
        statement = select(PaymentModel).where(
            PaymentModel.reservation_id == reservation_id,
        )

        result = await self._session.execute(statement)
        model = result.scalar_one_or_none()

        if model is None:
            return None

        return self._to_entity(model)


    async def reject_approved(self, reservation_id: UUID) -> bool:
        statement = (
            update(PaymentModel)
            .where(
                PaymentModel.reservation_id == reservation_id,
                PaymentModel.status == PaymentStatus.APPROVED.value,
            )
            .values(status=PaymentStatus.REJECTED.value)
            .returning(PaymentModel.id)
        )

        result = await self._session.execute(statement)

        return result.scalar_one_or_none() is not None


class PostgresPaymentFaultRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get_mode(self) -> PaymentFaultMode:
        result = await self._session.execute(
            select(PaymentFaultModel.mode).where(
                PaymentFaultModel.id == 1,
            )
        )

        mode = result.scalar_one_or_none()

        if mode is None:
            raise RuntimeError(
                "Payment fault configuration is missing."
            )

        return PaymentFaultMode(mode)

    async def set_mode(
        self,
        mode: PaymentFaultMode,
    ) -> None:
        statement = (
            update(PaymentFaultModel)
            .where(PaymentFaultModel.id == 1)
            .values(mode=mode.value)
            .returning(PaymentFaultModel.id)
        )

        result = await self._session.execute(statement)

        if result.scalar_one_or_none() is None:
            raise RuntimeError(
                "Payment fault configuration is missing."
            )
