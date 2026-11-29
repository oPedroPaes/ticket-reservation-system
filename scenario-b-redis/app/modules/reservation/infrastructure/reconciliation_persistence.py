# Adaptador PostgreSQL para o reconciliador compartilhado.

from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from uuid import UUID

from sqlalchemy import bindparam, text

from app.infrastructure.database.unit_of_work import UnitOfWork

from shared.idempotency.reservation_id import (
    calculate_request_hash,
)
from shared.redis.reconciliation import (
    PersistentStock,
    ReconciliationTransaction,
)
from shared.redis.reconciliation_policy import (
    ReservationEvidence,
)


class PersistentEvidenceError(RuntimeError):
    """Persistent reconciliation evidence is inconsistent."""


class PostgresReconciliationTransaction:
    def __init__(self, uow: UnitOfWork) -> None:
        self._uow = uow
        self._locked_event: UUID | None = None
        self._lock_transaction = None

    def _require_lock(self) -> None:
        if self._locked_event is None:
            raise RuntimeError(
                "Reconciliation requires an exclusive event lock."
            )

    async def try_acquire_exclusive(
        self,
        event_id: UUID,
    ) -> bool:
        if self._locked_event is not None:
            raise RuntimeError(
                "Reconciliation transaction already owns an event."
            )

        acquired = (
            await self._uow.stock_coordination
            .try_acquire_exclusive(event_id)
        )

        if acquired:
            self._locked_event = event_id

            self._lock_transaction = (
                self._uow.session.sync_session.get_transaction()
            )

            if self._lock_transaction is None:
                raise RuntimeError(
                    "Exclusive lock has no active transaction."
                )

        return acquired

    async def verify_exclusive(
        self,
        event_id: UUID,
    ) -> bool:
        if self._locked_event != event_id:
            return False

        transaction = (
            self._uow.session.sync_session.get_transaction()
        )

        if (
            transaction is None
            or transaction is not self._lock_transaction
            or not transaction.is_active
        ):
            return False

        return await (
            self._uow.stock_coordination
            .owns_exclusive(event_id)
        )

    async def read_stock(
        self,
        event_id: UUID,
    ) -> PersistentStock | None:
        self._require_lock()

        if event_id != self._locked_event:
            raise RuntimeError(
                "Event differs from locked event."
            )

        result = await self._uow.session.execute(
            text("""
                SELECT
                    id,
                    capacity,
                    available_quantity
                FROM events
                WHERE id = :event_id
            """),
            {
                "event_id": event_id,
            },
        )

        row = result.mappings().one_or_none()

        if row is None:
            return None

        return PersistentStock(
            event_id=row["id"],
            capacity=row["capacity"],
            available=row["available_quantity"],
        )

    async def read_evidence(
        self,
        reservation_ids: tuple[UUID, ...],
    ) -> Mapping[
        UUID,
        ReservationEvidence | None,
    ]:
        self._require_lock()

        if not reservation_ids:
            return {}

        # None significa ausência efetivamente
        # verificada mediante consulta PostgreSQL.

        evidence: dict[
            UUID,
            ReservationEvidence | None,
        ] = {
            reservation_id: None
            for reservation_id in reservation_ids
        }

        statement = text("""
            SELECT
                r.id AS reservation_id,
                r.event_id,
                r.quantity,
                i.request_hash
            FROM reservations AS r
            LEFT JOIN idempotency_keys AS i
                ON i.reservation_id = r.id
            WHERE r.id IN :reservation_ids
        """).bindparams(
            bindparam(
                "reservation_ids",
                expanding=True,
            )
        )

        # Limitar a quantidade de parâmetros
        # de cada consulta.

        batch_size = 1000

        for offset in range(
            0,
            len(reservation_ids),
            batch_size,
        ):
            batch = reservation_ids[
                offset:offset + batch_size
            ]

            result = await self._uow.session.execute(
                statement,
                {
                    "reservation_ids": batch,
                },
            )

            for row in result.mappings():
                reservation_id = row["reservation_id"]

                if evidence[reservation_id] is not None:
                    raise PersistentEvidenceError(
                        "Multiple idempotency records "
                        "for the same reservation."
                    )

                request_hash = row["request_hash"]

                if request_hash is None:
                    raise PersistentEvidenceError(
                        "Persistent reservation has no "
                        "idempotency evidence."
                    )

                expected_hash = calculate_request_hash(
                    row["event_id"],
                    row["quantity"],
                )

                if request_hash != expected_hash:
                    raise PersistentEvidenceError(
                        "Persistent request hash is inconsistent."
                    )

                evidence[reservation_id] = (
                    ReservationEvidence(
                        reservation_id=reservation_id,
                        event_id=row["event_id"],
                        quantity=row["quantity"],
                        request_hash=request_hash,
                    )
                )

        return evidence


class PostgresReconciliationPersistence:
    def __init__(
        self,
        uow_factory: Callable[[], UnitOfWork],
    ) -> None:
        self._uow_factory = uow_factory

    async def list_event_ids(
        self,
    ) -> tuple[UUID, ...]:
        async with self._uow_factory() as uow:
            result = await uow.session.execute(
                text("""
                    SELECT id
                    FROM events
                    ORDER BY id
                """)
            )

            return tuple(result.scalars().all())

    @asynccontextmanager
    async def transaction(
        self,
    ) -> AsyncIterator[ReconciliationTransaction]:
        async with self._uow_factory() as uow:
            yield PostgresReconciliationTransaction(
                uow
            )
