"""Dependências do Reservation Service."""

from fastapi import Request
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import AsyncEngine

from app.config import Settings


def get_settings(request: Request) -> Settings:
    return request.app.state.settings


def get_database_engine(
    request: Request,
) -> AsyncEngine:
    return request.app.state.database_engine


def get_redis_client(request: Request) -> Redis:
    return request.app.state.redis_client
