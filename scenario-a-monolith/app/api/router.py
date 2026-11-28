# Definição e organização das rotas da API.

from fastapi import APIRouter

from app.api.test_interface import router as test_router

router = APIRouter()
business_router = APIRouter(prefix="/api")
# Os routers dos módulos serão registrados aqui nos próximos blocos.
router.include_router(business_router)
router.include_router(test_router)
