# Definição dos erros padronizados da API.

from enum import StrEnum
from http import HTTPStatus

from pydantic import BaseModel, model_validator

class ErrorCode(StrEnum):
    VALIDATION_ERROR = "VALIDATION_ERROR"

    EVENT_NOT_FOUND = "EVENT_NOT_FOUND"
    RESERVATION_NOT_FOUND = "RESERVATION_NOT_FOUND"
    PAYMENT_NOT_FOUND = "PAYMENT_NOT_FOUND"
    TICKET_NOT_FOUND = "TICKET_NOT_FOUND"

    OUT_OF_STOCK = "OUT_OF_STOCK"
    IDEMPOTENCY_KEY_REUSED = "IDEMPOTENCY_KEY_REUSED"
    REQUEST_IN_PROGRESS = "REQUEST_IN_PROGRESS"
    INVALID_STATE_TRANSITION = "INVALID_STATE_TRANSITION"

    SERVICE_UNAVAILABLE = "SERVICE_UNAVAILABLE"

    INTERNAL_SERVER_ERROR = "INTERNAL_SERVER_ERROR"

    ROUTE_NOT_FOUND = "ROUTE_NOT_FOUND"
    METHOD_NOT_ALLOWED = "METHOD_NOT_ALLOWED"
    HTTP_ERROR = "HTTP_ERROR"

class ErrorReason(StrEnum):
    LOCK_TIMEOUT = "LOCK_TIMEOUT"
    DEADLOCK = "DEADLOCK"
    STATEMENT_TIMEOUT = "STATEMENT_TIMEOUT"

    DB_UNAVAILABLE = "DB_UNAVAILABLE"

    REDIS_UNAVAILABLE = "REDIS_UNAVAILABLE"
    STOCK_NOT_INITIALIZED = "STOCK_NOT_INITIALIZED"
    STOCK_RECONCILING = "STOCK_RECONCILING"

ERROR_STATUS_CODES: dict[ErrorCode, HTTPStatus] = {
    ErrorCode.VALIDATION_ERROR: HTTPStatus.UNPROCESSABLE_ENTITY,

    ErrorCode.EVENT_NOT_FOUND: HTTPStatus.NOT_FOUND,
    ErrorCode.RESERVATION_NOT_FOUND: HTTPStatus.NOT_FOUND,
    ErrorCode.PAYMENT_NOT_FOUND: HTTPStatus.NOT_FOUND,
    ErrorCode.TICKET_NOT_FOUND: HTTPStatus.NOT_FOUND,

    ErrorCode.OUT_OF_STOCK: HTTPStatus.CONFLICT,
    ErrorCode.IDEMPOTENCY_KEY_REUSED: HTTPStatus.CONFLICT,
    ErrorCode.REQUEST_IN_PROGRESS: HTTPStatus.CONFLICT,
    ErrorCode.INVALID_STATE_TRANSITION: HTTPStatus.CONFLICT,

    ErrorCode.SERVICE_UNAVAILABLE: HTTPStatus.SERVICE_UNAVAILABLE,

    ErrorCode.INTERNAL_SERVER_ERROR: HTTPStatus.INTERNAL_SERVER_ERROR,

    ErrorCode.ROUTE_NOT_FOUND: HTTPStatus.NOT_FOUND,
    ErrorCode.METHOD_NOT_ALLOWED: HTTPStatus.METHOD_NOT_ALLOWED,
}

ERROR_MESSAGES: dict[ErrorCode, str] = {
    ErrorCode.VALIDATION_ERROR:
        "Invalid request.",

    ErrorCode.EVENT_NOT_FOUND:
        "Event not found.",

    ErrorCode.RESERVATION_NOT_FOUND:
        "Reservation not found.",

    ErrorCode.PAYMENT_NOT_FOUND:
        "Payment not found.",

    ErrorCode.TICKET_NOT_FOUND:
        "Ticket not found.",

    ErrorCode.OUT_OF_STOCK:
        "Insufficient ticket availability.",

    ErrorCode.IDEMPOTENCY_KEY_REUSED:
        "Idempotency key already used with a different payload.",

    ErrorCode.REQUEST_IN_PROGRESS:
        "The original request is still in progress.",

    ErrorCode.INVALID_STATE_TRANSITION:
        "The requested state transition is not allowed.",

    ErrorCode.SERVICE_UNAVAILABLE:
        "Service temporarily unavailable.",

    ErrorCode.INTERNAL_SERVER_ERROR:
        "An unexpected internal error occurred.",

    ErrorCode.ROUTE_NOT_FOUND:
    "The requested route was not found.",

    ErrorCode.METHOD_NOT_ALLOWED:
    "The requested HTTP method is not allowed.",

    ErrorCode.HTTP_ERROR:
    "The HTTP request could not be processed.",
}

class ErrorDetail(BaseModel):
    code: ErrorCode
    message: str
    reason: ErrorReason | None = None

    @model_validator(mode="after")
    def validate_reason(self) -> "ErrorDetail":
        if self.code == ErrorCode.SERVICE_UNAVAILABLE:
            if self.reason is None:
                raise ValueError(
                    "SERVICE_UNAVAILABLE requires a reason."
                )

        elif self.reason is not None:
            raise ValueError(
                "A reason is only allowed for SERVICE_UNAVAILABLE."
            )

        return self

class ErrorResponse(BaseModel):
    error: ErrorDetail
    request_id: str

class APIError(Exception):
    def __init__(
        self,
        code: ErrorCode,
        *,
        reason: ErrorReason | None = None,
    ) -> None:
        self.detail = ErrorDetail(
            code=code,
            message=ERROR_MESSAGES[code],
            reason=reason,
        )

        self.status_code = ERROR_STATUS_CODES[code]

        super().__init__(self.detail.message)

    @property
    def code(self) -> ErrorCode:
        return self.detail.code

    @property
    def reason(self) -> ErrorReason | None:
        return self.detail.reason

    def to_response(self, request_id: str) -> ErrorResponse:
        return ErrorResponse(
            error=self.detail,
            request_id=request_id,
        )