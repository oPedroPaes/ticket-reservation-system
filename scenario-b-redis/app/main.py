
# Inicialização do FastAPI.

import asyncio
from contextlib import asynccontextmanager, suppress

from fastapi import FastAPI

from app.api.router import router
from app.config import Settings
from app.infrastructure.database.connection import (
    create_engine,
    create_session_factory,
)
from app.infrastructure.database.unit_of_work import UnitOfWork
from app.infrastructure.redis.connection import create_redis_client
from app.workers.expirer import run_expirer
from app.modules.reservation.infrastructure.redis_inventory_guard import (
    RedisInventoryGuardAdapter,
)
from shared.redis.inventory import RedisInventory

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
            redis_client = create_redis_client(settings)

            try:
                redis_inventory = RedisInventory(
                    redis_client,
                    reserved_ttl_seconds=(
                        settings.reserved_marker_ttl_seconds
                    ),
                    released_ttl_seconds=(
                        settings.released_marker_ttl_seconds
                    ),
                )

                redis_inventory_guard = RedisInventoryGuardAdapter(
                    redis_inventory
                )

                session_factory = create_session_factory(engine)

                def uow_factory() -> UnitOfWork:
                    return UnitOfWork(session_factory, settings)

                api.state.redis_inventory_guard = redis_inventory_guard
                api.state.uow_factory = uow_factory
                api.state.redis_client = redis_client

                expirer_task = asyncio.create_task(
                    run_expirer(
                        uow_factory,
                        settings,
                        redis_inventory=redis_inventory_guard,
                    ),
                    name="reservation-expirer",
                )

                try:
                    yield

                finally:
                    expirer_task.cancel()

                    with suppress(asyncio.CancelledError):
                        await expirer_task

            finally:
                await redis_client.aclose()

        finally:
            await engine.dispose()

    api = FastAPI(
        title="Ticket Reservation - Scenario B",
        debug=False,
        lifespan=lifespan,
    )

    api.state.settings = settings

    register_exception_handlers(api)

    api.include_router(router)

    return RequestContextMiddleware(api)


app = create_app()
