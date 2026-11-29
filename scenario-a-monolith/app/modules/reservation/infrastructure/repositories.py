from datetime import datetime
from decimal import Decimal
from uuid import UUID

from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.modules.reservation.domain.entities import (
    Event,
    IdempotencyRecord,
    Reservation,
)
from app.modules.reservation.domain.enums import (
    CancelReason,
    ReservationStatus,
)
from app.modules.reservation.domain.exceptions import (
    InvalidStateTransitionError,
)
from app.modules.reservation.infrastructure.models import (
    EventModel,
    IdempotencyKeyModel,
    ReservationModel,
)


class PostgresEventRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    @staticmethod
    def _to_entity(model: EventModel) -> Event:
        return Event(
            id=model.id,
            name=model.name,
            description=model.description,
            event_date=model.event_date,
            capacity=model.capacity,
            available_quantity=model.available_quantity,
            price=model.price,
            created_at=model.created_at,
        )

    async def create(
        self,
        *,
        event_id: UUID,
        name: str,
        description: str,
        event_date: datetime,
        capacity: int,
        price: Decimal,
    ) -> Event:
        model = EventModel(
            id=event_id,
            name=name,
            description=description,
            event_date=event_date,
            capacity=capacity,
            available_quantity=capacity,
            price=price,
        )

        self._session.add(model)

        await self._session.flush()
        await self._session.refresh(model)

        return self._to_entity(model)

    async def get_by_id(
        self,
        event_id: UUID,
    ) -> Event | None:
        model = await self._session.get(
            EventModel,
            event_id,
        )

        if model is None:
            return None

        return self._to_entity(model)

    async def list(
        self,
        *,
        limit: int,
        offset: int,
    ) -> list[Event]:
        statement = (
            select(EventModel)
            .order_by(
                EventModel.created_at.asc(),
                EventModel.id.asc(),
            )
            .limit(limit)
            .offset(offset)
        )

        result = await self._session.scalars(statement)

        return [
            self._to_entity(model)
            for model in result.all()
        ]


class PostgresReservationRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    @staticmethod
    def _to_entity(model: ReservationModel) -> Reservation:
        return Reservation(
            id=model.id,
            event_id=model.event_id,
            quantity=model.quantity,
            total_amount=model.total_amount,
            status=ReservationStatus(model.status),
            cancel_reason=(
                CancelReason(model.cancel_reason)
                if model.cancel_reason is not None
                else None
            ),
            expires_at=model.expires_at,
            created_at=model.created_at,
        )

    async def create(
        self,
        *,
        reservation_id: UUID,
        event_id: UUID,
        quantity: int,
        total_amount: Decimal,
        ttl_seconds: int,
    ) -> Reservation:
        model = ReservationModel(
            id=reservation_id,
            event_id=event_id,
            quantity=quantity,
            total_amount=total_amount,
            status=ReservationStatus.PENDING_PAYMENT.value,
            cancel_reason=None,
            expires_at=(
                func.now()
                + func.make_interval(0, 0, 0, 0, 0, 0, ttl_seconds)
            ),
        )

        self._session.add(model)

        await self._session.flush()
        await self._session.refresh(model)

        return self._to_entity(model)

    async def get_by_id(
        self,
        reservation_id: UUID,
    ) -> Reservation | None:
        model = await self._session.get(
            ReservationModel,
            reservation_id,
        )

        if model is None:
            return None

        return self._to_entity(model)

    async def get_for_update(
        self,
        reservation_id: UUID,
    ) -> Reservation | None:
        statement = (
            select(ReservationModel)
            .where(
                ReservationModel.id == reservation_id,
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )

        result = await self._session.execute(statement)
        model = result.scalar_one_or_none()

        if model is None:
            return None

        return self._to_entity(model)

    async def current_time(self) -> datetime:
        result = await self._session.execute(
            select(func.clock_timestamp())
        )

        return result.scalar_one()

    async def list_expired_for_update(
        self,
        *,
        cutoff: datetime,
        limit: int,
    ) -> list[Reservation]:
        statement = (
            select(ReservationModel)
            .where(
                ReservationModel.status
                == ReservationStatus.PENDING_PAYMENT.value,
                ReservationModel.expires_at <= cutoff,
            )
            .order_by(
                ReservationModel.expires_at.asc(),
                ReservationModel.id.asc(),
            )
            .limit(limit)
            .with_for_update(skip_locked=True)
            .execution_options(populate_existing=True)
        )

        result = await self._session.scalars(statement)

        return [
            self._to_entity(model)
            for model in result.all()
        ]

    async def transition_pending(
        self,
        *,
        reservation_id: UUID,
        status: ReservationStatus,
        cancel_reason: CancelReason | None = None,
    ) -> Reservation | None:
        if status == ReservationStatus.CONFIRMED:
            if cancel_reason is not None:
                raise InvalidStateTransitionError()

        elif status == ReservationStatus.CANCELLED:
            if not isinstance(cancel_reason, CancelReason):
                raise InvalidStateTransitionError()

        else:
            raise InvalidStateTransitionError()

        statement = (
            update(ReservationModel)
            .where(
                ReservationModel.id == reservation_id,
                ReservationModel.status
                == ReservationStatus.PENDING_PAYMENT.value,
            )
            .values(
                status=status.value,
                cancel_reason=(
                    cancel_reason.value
                    if cancel_reason is not None
                    else None
                ),
            )
            .returning(ReservationModel)
            .execution_options(populate_existing=True)
        )

        result = await self._session.execute(statement)
        model = result.scalar_one_or_none()

        if model is None:
            return None

        return self._to_entity(model)


class PostgresIdempotencyRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def try_lock(
        self,
        key: str,
    ) -> bool:
        result = await self._session.execute(
            text("""
                SELECT pg_try_advisory_xact_lock(
                    hashtextextended(:key, 0)
                )
            """),
            {"key": key},
        )

        return result.scalar_one()

    async def get_by_key(
        self,
        key: str,
    ) -> IdempotencyRecord | None:
        model = await self._session.get(
            IdempotencyKeyModel,
            key,
        )

        if model is None:
            return None

        return IdempotencyRecord(
            key=model.key,
            request_hash=model.request_hash,
            reservation_id=model.reservation_id,
            created_at=model.created_at,
        )

    async def create(
        self,
        *,
        key: str,
        request_hash: str,
        reservation_id: UUID,
    ) -> None:
        model = IdempotencyKeyModel(
            key=key,
            request_hash=request_hash,
            reservation_id=reservation_id,
        )

        self._session.add(model)

        await self._session.flush()
