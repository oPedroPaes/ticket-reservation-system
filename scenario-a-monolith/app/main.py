# Inicialização do FastAPI

from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.router import router
from app.config import Settings
from app.infrastructure.database.connection import (
    create_engine,
    create_session_factory,
)
from app.infrastructure.database.unit_of_work import UnitOfWork
from shared.api.exception_handlers import register_exception_handlers
from shared.observability.logging import configure_logging
from shared.observability.middleware import RequestContextMiddleware


def create_app(
    settings: Settings | None = None,
) -> RequestContextMiddleware:
    settings = settings if settings is not None else Settings()

    configure_logging(settings.log_level)

    @asynccontextmanager
    async def lifespan(api: FastAPI):
        engine = create_engine(settings)

        try:
            factory = create_session_factory(engine)

            api.state.uow_factory = lambda: UnitOfWork(
                factory,
                settings,
            )

            yield

        finally:
            await engine.dispose()

    api = FastAPI(
        title="Ticket Reservation - Scenario A",
        debug=False,
        lifespan=lifespan,
    )

    api.state.settings = settings

    register_exception_handlers(api)

    api.include_router(router)

    return RequestContextMiddleware(api)


app = create_app()