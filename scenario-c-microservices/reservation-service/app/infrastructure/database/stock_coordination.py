# Coordenação de estoque por advisory locks transacionais PostgreSQL.

from uuid import UUID

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


from shared.postgres.stock_coordination import (
    STOCK_LOCK_NAMESPACE,
)


class PostgresStockCoordination:
    def __init__(
        self,
        session: AsyncSession,
    ) -> None:
        self._session = session

    async def acquire_shared(
        self,
        event_id: UUID,
    ) -> None:
        await self._session.execute(
            text("""
                SELECT pg_advisory_xact_lock_shared(
                    CAST(:namespace AS integer),
                    hashtext(:event_id)
                )
            """),
            {
                "namespace": STOCK_LOCK_NAMESPACE,
                "event_id": str(event_id),
            },
        )

    async def try_acquire_exclusive(
        self,
        event_id: UUID,
    ) -> bool:
        result = await self._session.execute(
            text("""
                SELECT pg_try_advisory_xact_lock(
                    CAST(:namespace AS integer),
                    hashtext(:event_id)
                )
            """),
            {
                "namespace": STOCK_LOCK_NAMESPACE,
                "event_id": str(event_id),
            },
        )

        return result.scalar_one()

    async def owns_exclusive(
        self,
        event_id: UUID,
    ) -> bool:
        result = await self._session.execute(
            text("""
                SELECT EXISTS (
                    SELECT 1
                    FROM pg_locks
                    WHERE locktype = 'advisory'
                      AND pid = pg_backend_pid()
                      AND granted
                      AND mode = 'ExclusiveLock'
                      AND classid::bigint = :namespace
                      AND objid::bigint = (
                          hashtext(:event_id)::bigint
                          & 4294967295::bigint
                      )
                      AND objsubid = 2
                )
            """),
            {
                "namespace": STOCK_LOCK_NAMESPACE,
                "event_id": str(event_id),
            },
        )

        return result.scalar_one()
