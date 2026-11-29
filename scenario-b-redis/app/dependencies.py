# Dependências compartilhadas da aplicação.

from collections.abc import Callable

from fastapi import Request
from redis.asyncio import Redis

from app.config import Settings
from app.infrastructure.database.unit_of_work import UnitOfWork


def get_settings(request: Request) -> Settings:
    return request.app.state.settings


def get_uow_factory(
    request: Request,
) -> Callable[[], UnitOfWork]:
    return request.app.state.uow_factory


def get_redis_client(request: Request) -> Redis:
    return request.app.state.redis_client
