# conexão e engine do SQLAlchemy

import logging

from sqlalchemy.exc import DBAPIError, OperationalError, TimeoutError
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.config import Settings
from shared.api.errors import APIError, ErrorCode, ErrorReason

logger = logging.getLogger(__name__)


def create_engine(settings: Settings) -> AsyncEngine:
    return create_async_engine(
        settings.database_url.get_secret_value(),
        pool_size=settings.db_pool_size,
        max_overflow=settings.db_max_overflow,
        pool_timeout=settings.db_pool_timeout_s,
        pool_pre_ping=settings.db_pool_pre_ping,
        isolation_level=settings.db_isolation_level,
        hide_parameters=True,
    )


def create_session_factory(
    engine: AsyncEngine,
) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(
        engine,
        expire_on_commit=False,
        autoflush=False,
    )


def translate_database_error(
    exc: BaseException,
) -> APIError | None:
    reason = None
    cause = None

    if isinstance(exc, TimeoutError):
        reason = ErrorReason.DB_UNAVAILABLE
        cause = "pool_timeout"

    elif isinstance(exc, DBAPIError):
        state = getattr(exc.orig, "sqlstate", None)

        reason = {
            "55P03": ErrorReason.LOCK_TIMEOUT,
            "40P01": ErrorReason.DEADLOCK,
            "57014": ErrorReason.STATEMENT_TIMEOUT,
        }.get(state)

        if reason is None and (
            exc.connection_invalidated
            or (state and state.startswith("08"))
            or state in {"57P01", "57P02", "57P03", "53300"}
            or (isinstance(exc, OperationalError) and state is None)
        ):
            reason = ErrorReason.DB_UNAVAILABLE

        cause = state or "connection_failure"

    if reason is None:
        return None

    logger.warning(
        "Database failure: %s (%s)",
        reason.value,
        cause,
    )

    return APIError(
        ErrorCode.SERVICE_UNAVAILABLE,
        reason=reason,
    )