# Endpoints de saúde e injeção de falhas para testes.

from fastapi import APIRouter

from shared.api.schemas import HealthResponse

router = APIRouter()


@router.get("/health", response_model=HealthResponse)
async def health() -> HealthResponse:
    return HealthResponse(status="healthy")
