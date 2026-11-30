"""Dependências do Reservation Service."""

from fastapi import Request
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncEngine

from collections.abc import Callable

from app.infrastructure.database.unit_of_work import UnitOfWork

from app.application.ports.redis_inventory_guard import (
    RedisInventoryGuard,
)

from shared.redis.reconciliation import StockReconciler

from app.config import Settings


def get_settings(request: Request) -> Settings:
    return request.app.state.settings


def get_database_engine(
    request: Request,
) -> AsyncEngine:
    return request.app.state.database_engine


def get_redis_client(request: Request) -> Redis:
    return request.app.state.redis_client

def get_uow_factory(
    request: Request,
) -> Callable[[], UnitOfWork]:
    return request.app.state.uow_factory


def get_redis_inventory_guard(
    request: Request,
) -> RedisInventoryGuard:
    return request.app.state.redis_inventory_guard


def get_stock_reconciler(
    request: Request,
) -> StockReconciler:
    return request.app.state.stock_reconciler
