# Definição e organização das rotas da API.

from fastapi import APIRouter

from app.api.test_interface import router as test_router
from app.modules.payment.presentation.routes import (
    router as payment_router,
)
from app.modules.reservation.presentation.routes import (
    router as reservation_router,
)

router = APIRouter()
business_router = APIRouter(prefix="/api")

business_router.include_router(reservation_router)
business_router.include_router(payment_router)

router.include_router(business_router)
router.include_router(test_router)