# Contexto de log da requisição atual (request_id, reservation_id, event_id)

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, replace
from typing import Final, Iterator
from uuid import UUID, uuid4


REQUEST_ID_HEADER: Final[str] = "X-Request-Id"


@dataclass(frozen=True, slots=True)
class RequestContext:
    request_id: str | None = None
    reservation_id: str | None = None
    event_id: str | None = None


_request_context: ContextVar[RequestContext] = ContextVar(
    "request_context",
    default=RequestContext(),
)


def resolve_request_id(
    incoming_request_id: str | None,
) -> str:
    """Preserve an incoming request ID or generate a new one."""
    return incoming_request_id or str(uuid4())


def get_request_context() -> RequestContext:
    """Return the current execution context."""
    return _request_context.get()


def bind_context(
    *,
    reservation_id: UUID | str | None = None,
    event_id: UUID | str | None = None,
) -> None:
    """Associate business identifiers with the current context."""

    current = get_request_context()

    updated = replace(
        current,
        reservation_id=(
            str(reservation_id)
            if reservation_id is not None
            else current.reservation_id
        ),
        event_id=(
            str(event_id)
            if event_id is not None
            else current.event_id
        ),
    )

    _request_context.set(updated)


@contextmanager
def request_context(
    request_id: str,
) -> Iterator[RequestContext]:
    """Initialize and restore an isolated request context."""

    context = RequestContext(
        request_id=request_id,
    )

    token = _request_context.set(context)

    try:
        yield context
    finally:
        _request_context.reset(token)