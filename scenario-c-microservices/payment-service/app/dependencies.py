from collections.abc import Callable

"""Dependências da aplicação HTTP."""

from fastapi import Request
from sqlalchemy.ext.asyncio import AsyncEngine

from app.config import Settings


def get_settings(request: Request) -> Settings:
    return request.app.state.settings


def get_database_engine(
    request: Request,
) -> AsyncEngine:
    return request.app.state.database_engine


from app.infrastructure.database.unit_of_work import UnitOfWork


def get_uow_factory(
    request: Request,
) -> Callable[[], UnitOfWork]:
    return request.app.state.uow_factory
