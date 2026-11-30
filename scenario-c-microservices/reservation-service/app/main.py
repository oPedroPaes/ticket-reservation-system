"""Aplicação HTTP do Reservation Service."""

from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.config import Settings

from app.infrastructure.database.connection import (
    create_engine,
    create_session_factory,
)

from app.infrastructure.redis.connection import (
    create_redis_client,
)

from app.infrastructure.database.unit_of_work import UnitOfWork

from app.infrastructure.redis.runtime import create_stock_runtime

from app.presentation.health import router as health_router
from app.presentation.events import router as events_router
from app.presentation.reservations import router as reservations_router

from shared.api.exception_handlers import (
    register_exception_handlers,
)

from app.observability import configure_scenario_logging

from shared.observability.middleware import (
    RequestContextMiddleware,
)


def create_app(
    settings: Settings | None = None,
) -> RequestContextMiddleware:
    settings = settings if settings is not None else Settings()

    if settings.process_role != "http":
        raise ValueError(
            "Reservation HTTP requires PROCESS_ROLE=http"
        )

    configure_scenario_logging(settings)

    @asynccontextmanager
    async def lifespan(api: FastAPI):
        engine = create_engine(settings)

        try:
            redis_client = create_redis_client(settings)

            try:
                api.state.database_engine = engine

                api.state.session_factory = (
                    create_session_factory(engine)
                )

                def uow_factory() -> UnitOfWork:
                    return UnitOfWork(
                        api.state.session_factory,
                        settings,
                    )

                stock = create_stock_runtime(
                    settings=settings,
                    redis_client=redis_client,
                    uow_factory=uow_factory,
                )

                api.state.uow_factory = uow_factory
                api.state.stock_reconciler = stock.reconciler
                api.state.redis_inventory_guard = stock.guard
                api.state.redis_client = redis_client

                yield

            finally:
                await redis_client.aclose()

        finally:
            await engine.dispose()

    api = FastAPI(
        title="Ticket Reservation - Reservation Service",
        debug=False,
        lifespan=lifespan,
    )

    api.state.settings = settings

    register_exception_handlers(api)

    api.include_router(health_router)
    api.include_router(events_router, prefix="/api")
    api.include_router(reservations_router, prefix="/api")

    return RequestContextMiddleware(api)


app = create_app()
