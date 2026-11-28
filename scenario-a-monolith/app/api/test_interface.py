# Endpoints de saúde e injeção de falhas para testes.

from collections.abc import Callable
from typing import Annotated

from fastapi import APIRouter, Depends
from sqlalchemy import text

from app.dependencies import get_uow_factory
from app.infrastructure.database.unit_of_work import UnitOfWork
from shared.api.schemas import HealthResponse

router = APIRouter()


@router.get("/health", response_model=HealthResponse)
async def health(
    factory: Annotated[
        Callable[[], UnitOfWork],
        Depends(get_uow_factory),
    ],
) -> HealthResponse:
    async with factory() as uow:
        await uow.session.execute(text("SELECT 1"))

    return HealthResponse(status="healthy")