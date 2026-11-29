import logging
from types import TracebackType
from typing import Self

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings
from app.infrastructure.database.connection import (
    translate_database_error,
)
from app.modules.reservation.infrastructure.inventory_guard import (
    PostgresInventoryGuard,
)
from app.modules.reservation.infrastructure.repositories import (
    PostgresEventRepository,
    PostgresIdempotencyRepository,
    PostgresReservationRepository,
)
from app.modules.payment.infrastructure.repositories import (
    PostgresPaymentFaultRepository,
    PostgresPaymentRepository,
)
from app.modules.ticket.infrastructure.repositories import (
    PostgresTicketRepository,
)
from app.modules.reservation.infrastructure.stock_coordination import (
    PostgresStockCoordination,
)

logger = logging.getLogger(__name__)


class UnitOfWork:
    def __init__(
        self,
        factory: async_sessionmaker[AsyncSession],
        settings: Settings,
    ):
        self._factory = factory
        self._settings = settings
        self._session: AsyncSession | None = None
        self._finished = False

    @property
    def session(self) -> AsyncSession:
        if self._session is None or self._finished:
            raise RuntimeError(
                "UnitOfWork has no active transaction"
            )

        return self._session

    @property
    def events(self) -> PostgresEventRepository:
        return PostgresEventRepository(self.session)

    @property
    def reservations(self) -> PostgresReservationRepository:
        return PostgresReservationRepository(self.session)

    @property
    def payments(self) -> PostgresPaymentRepository:
        return PostgresPaymentRepository(self.session)

    @property
    def payment_fault(self) -> PostgresPaymentFaultRepository:
        return PostgresPaymentFaultRepository(self.session)

    @property
    def tickets(self) -> PostgresTicketRepository:
        return PostgresTicketRepository(self.session)

    @property
    def idempotency(self) -> PostgresIdempotencyRepository:
        return PostgresIdempotencyRepository(self.session)

    @property
    def inventory(self) -> PostgresInventoryGuard:
        return PostgresInventoryGuard(self.session)

    @property
    def stock_coordination(self) -> PostgresStockCoordination:
        return PostgresStockCoordination(self.session)

    async def __aenter__(self) -> Self:
        if self._session is not None:
            raise RuntimeError("UnitOfWork already active")

        self._finished = False

        session = self._factory()
        self._session = session

        try:
            await session.begin()

            # SET LOCAL não aceita bind parameters neste protocolo.
            await session.execute(
                text(
                    f"SET LOCAL lock_timeout = "
                    f"{self._settings.lock_timeout_ms}"
                )
            )

            await session.execute(
                text(
                    f"SET LOCAL statement_timeout = "
                    f"{self._settings.statement_timeout_ms}"
                )
            )

        except BaseException as exc:
            try:
                await self._cleanup()
            except Exception:
                logger.exception(
                    "UnitOfWork cleanup failed during entry"
                )

            mapped = translate_database_error(exc)

            if mapped is not None:
                raise mapped from exc

            raise

        return self

    async def commit(self) -> None:
        await self.session.commit()
        self._finished = True

    async def _cleanup(self) -> None:
        session = self._session
        self._session = None

        if session is not None:
            try:
                if session.in_transaction():
                    await session.rollback()
            finally:
                await session.close()

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        try:
            await self._cleanup()

        except Exception as cleanup_error:
            if exc is None:
                mapped = translate_database_error(cleanup_error)

                if mapped is not None:
                    raise mapped from cleanup_error

                raise

            logger.exception(
                "UnitOfWork cleanup failed during exit"
            )

        if exc is not None:
            mapped = translate_database_error(exc)

            if mapped is not None:
                raise mapped from exc