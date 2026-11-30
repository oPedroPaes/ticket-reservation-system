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
