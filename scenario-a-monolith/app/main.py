# Inicialização do FastAPI

from fastapi import FastAPI

from app.api.router import router
from app.config import Settings
from shared.api.exception_handlers import register_exception_handlers
from shared.observability.logging import configure_logging
from shared.observability.middleware import RequestContextMiddleware


def create_app(settings: Settings | None = None) -> RequestContextMiddleware:
    settings = settings if settings is not None else Settings()
    configure_logging(settings.log_level)
    api = FastAPI(title="Ticket Reservation - Scenario A", debug=False)
    api.state.settings = settings
    register_exception_handlers(api)
    api.include_router(router)
    return RequestContextMiddleware(api)


app = create_app()
