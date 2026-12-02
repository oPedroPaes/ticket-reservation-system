# Exceções específicas das regras de domínio de reservas.

class EventNotFoundError(Exception):
    pass


class ReservationNotFoundError(Exception):
    pass


class OutOfStockError(Exception):
    pass


class IdempotencyKeyReusedError(Exception):
    pass


class RequestInProgressError(Exception):
    pass


class InvalidStateTransitionError(Exception):
    pass


class InventoryConsistencyError(RuntimeError):
    pass
