# Objetos de transferência de dados dos casos de uso de pagamentos.

from dataclasses import dataclass

from app.modules.payment.domain.enums import PaymentStatus


@dataclass(frozen=True, slots=True)
class PaymentSimulationResult:
    status: PaymentStatus
    technical_failure: bool = False