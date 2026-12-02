# Estados e motivos de cancelamento das reservas.

from enum import StrEnum


class ReservationStatus(StrEnum):
    PENDING_PAYMENT = "PENDING_PAYMENT"
    CONFIRMED = "CONFIRMED"
    CANCELLED = "CANCELLED"


class CancelReason(StrEnum):
    PAYMENT_REJECTED = "PAYMENT_REJECTED"
    PAYMENT_ERROR = "PAYMENT_ERROR"
    EXPIRED = "EXPIRED"
    USER_REQUEST = "USER_REQUEST"
