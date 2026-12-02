"""E2b - Classificacao de resultados (CTC 12.2; Testes v0.4 9.2).

Duas etapas: (1) classe da resposta HTTP da compra; (2) classe final apos o
fim a fim. Nada e descartado em silencio: respostas fora do contrato viram ANOMALY
com o codigo original (D-09).
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping
from uuid import UUID

# Classes finais de uma tentativa de compra
CONFIRMED = "CONFIRMED"
CANCELLED = "CANCELLED"
OUT_OF_STOCK = "OUT_OF_STOCK"
VALIDATION_ERROR = "VALIDATION_ERROR"
UNAVAILABLE = "UNAVAILABLE"
ERROR = "ERROR"
E2E_TIMEOUT = "E2E_TIMEOUT"       # fora da taxa de erro
REPLAY = "REPLAY"                 # replay idempotente: nao e nova compra
REQUEST_IN_PROGRESS = "REQUEST_IN_PROGRESS"
ANOMALY = "ANOMALY"
# Classe intermediaria (so HTTP)
ACCEPTED = "ACCEPTED"

FINAL_CLASSES = (CONFIRMED, CANCELLED, OUT_OF_STOCK, VALIDATION_ERROR, UNAVAILABLE, ERROR,
                 E2E_TIMEOUT, REPLAY, REQUEST_IN_PROGRESS, ANOMALY)
# Entram na taxa de erro tecnico (CTC 12.2): UNAVAILABLE + ERROR (timeouts HTTP incluidos em ERROR)
TECHNICAL_ERROR_CLASSES = frozenset({UNAVAILABLE, ERROR})
TERMINAL_STATUSES = frozenset({"CONFIRMED", "CANCELLED"})


@dataclass(frozen=True, slots=True)
class HttpClass:
    cls: str                    # ACCEPTED ou uma classe final
    reason: str | None = None   # codigo de erro / razao 503 / codigo original da anomalia
    error_code: str | None = None


def _error(body: Any) -> tuple[str | None, str | None]:
    if isinstance(body, Mapping):
        err = body.get("error")
        if isinstance(err, Mapping):
            return err.get("code"), err.get("reason")
    return None, None


def valid_uuid(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    try:
        UUID(value)
    except ValueError:
        return False
    return True


def valid_reservation(body: Any) -> bool:
    return (
        isinstance(body, Mapping)
        and valid_uuid(body.get("reservation_id"))
        and body.get("status") in ("PENDING_PAYMENT", *TERMINAL_STATUSES)
    )


def classify_purchase_response(
    status: int | None,
    body: Any,
    headers: Mapping[str, str] | None = None,
    *,
    scenario: str,
    transport_error: bool = False,
) -> HttpClass:
    """Classifica a resposta de POST /purchases. status=None => erro de transporte/timeout."""
    if transport_error or status is None:
        return HttpClass(ERROR, "TRANSPORT_OR_TIMEOUT")
    lowered = {k.lower(): v for k, v in (headers or {}).items()}
    code, reason = _error(body)
    if status in (201, 202):
        expected = 202 if scenario == "C" else 201
        states = ("PENDING_PAYMENT",) if scenario == "C" else TERMINAL_STATUSES
        if status == expected and valid_reservation(body) and body["status"] in states:
            return HttpClass(ACCEPTED)
        return HttpClass(ANOMALY, f"HTTP_{status}_BAD_BODY")
    if status == 200:
        if lowered.get("idempotent-replayed", "").lower() == "true":
            if valid_reservation(body):
                return HttpClass(REPLAY)
            return HttpClass(ANOMALY, "HTTP_200_BAD_REPLAY_BODY")
        return HttpClass(ANOMALY, "HTTP_200_WITHOUT_REPLAY_HEADER")
    if status == 409:
        if code == "OUT_OF_STOCK":
            return HttpClass(OUT_OF_STOCK, code, code)
        if code == "REQUEST_IN_PROGRESS":
            return HttpClass(REQUEST_IN_PROGRESS, code, code)
        return HttpClass(ANOMALY, code or "HTTP_409", code)
    if status == 422:
        return HttpClass(VALIDATION_ERROR, code or "VALIDATION_ERROR", code)
    if status == 503:
        return HttpClass(UNAVAILABLE, reason or "UNSPECIFIED", code)
    if 500 <= status <= 599:
        return HttpClass(ERROR, f"HTTP_{status}", code)
    return HttpClass(ANOMALY, code or f"HTTP_{status}", code)


def final_class_from_reservation(reservation: Mapping[str, Any], *, tickets_ok: bool) -> HttpClass:
    """Classe apos observar o estado terminal. CONFIRMED exige ingressos quando amostrada."""
    status = reservation.get("status")
    if status == "CONFIRMED":
        return HttpClass(CONFIRMED) if tickets_ok else HttpClass(E2E_TIMEOUT, "TICKETS_INCOMPLETE")
    if status == "CANCELLED":
        return HttpClass(CANCELLED, reservation.get("cancel_reason") or "UNKNOWN_REASON")
    return HttpClass(ANOMALY, f"UNEXPECTED_STATUS_{status}")


def is_new_purchase(final_cls: str) -> bool:
    """Replays nao contam como novas compras nem como vendas."""
    return final_cls != REPLAY


def is_technical_error(final_cls: str) -> bool:
    return final_cls in TECHNICAL_ERROR_CLASSES
