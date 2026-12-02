"""Aplicação HTTP do microsserviço."""

from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.config import Settings

from app.infrastructure.database.connection import (
    create_engine,
    create_session_factory,
)

from app.presentation.health import router as health_router

from app.presentation.payments import router as payments_router

from app.presentation.payment_fault import (
    router as payment_fault_router,
)

from app.infrastructure.messaging.runtime import (
    create_uow_factory,
)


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
            "HTTP application requires PROCESS_ROLE=http"
        )

    configure_scenario_logging(settings)

    @asynccontextmanager
    async def lifespan(api: FastAPI):
        engine = create_engine(settings)

        try:
            api.state.database_engine = engine

            api.state.session_factory = (
                create_session_factory(engine)
            )

            api.state.uow_factory = create_uow_factory(
                settings,
                api.state.session_factory,
            )

            yield

        finally:
            await engine.dispose()

    api = FastAPI(
        title=f"Ticket Reservation - {settings.service_name}",
        debug=False,
        lifespan=lifespan,
    )

    api.state.settings = settings

    register_exception_handlers(api)

    api.include_router(health_router)
    api.include_router(payments_router, prefix="/api")
    api.include_router(payment_fault_router)


    return RequestContextMiddleware(api)


app = create_app()
