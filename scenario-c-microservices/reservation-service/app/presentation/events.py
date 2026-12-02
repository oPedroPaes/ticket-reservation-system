"""Endpoints HTTP de eventos."""

from typing import Annotated
from uuid import UUID
from fastapi import Depends, Query, status
from app.application.create_event import create_event
from app.application.dto import CreateEventData
from app.application.get_event import get_event
from app.application.list_events import list_events
from app.domain.exceptions import EventNotFoundError
from shared.api.errors import APIError, ErrorCode
from shared.api.schemas import EventCreate, EventListResponse, EventResponse, PaginationParams
from fastapi import APIRouter

from collections.abc import Callable

from app.application.ports.unit_of_work import (
    ReservationUnitOfWork,
)

from app.application.ports.redis_inventory_guard import (
    RedisInventoryGuard,
)

from app.dependencies import (
    get_uow_factory,
    get_redis_inventory_guard,
)


UowFactory = Annotated[
    Callable[[], ReservationUnitOfWork],
    Depends(get_uow_factory),
]

RedisInventoryDependency = Annotated[
    RedisInventoryGuard,
    Depends(get_redis_inventory_guard),
]


router = APIRouter()


@router.post(
    "/events",
    response_model=EventResponse,
    status_code=status.HTTP_201_CREATED,
    tags=["Events"],
)
async def create_event_endpoint(
    payload: EventCreate,
    uow_factory: UowFactory,
    redis_inventory: RedisInventoryDependency,
) -> EventResponse:
    data = CreateEventData(
        name=payload.name,
        description=payload.description,
        event_date=payload.event_date,
        capacity=payload.capacity,
        price=payload.price,
    )

    event = await create_event(
        data,
        uow_factory,
        redis_inventory=redis_inventory,
    )

    return EventResponse.model_validate(event)


@router.get(
    "/events",
    response_model=EventListResponse,
    tags=["Events"],
)
async def list_events_endpoint(
    pagination: Annotated[PaginationParams, Query()],
    uow_factory: UowFactory,
) -> EventListResponse:
    events = await list_events(
        limit=pagination.limit,
        offset=pagination.offset,
        uow_factory=uow_factory,
    )

    return EventListResponse(
        items=[
            EventResponse.model_validate(event)
            for event in events
        ],
        limit=pagination.limit,
        offset=pagination.offset,
    )


@router.get(
    "/events/{event_id}",
    response_model=EventResponse,
    tags=["Events"],
)
async def get_event_endpoint(
    event_id: UUID,
    uow_factory: UowFactory,
) -> EventResponse:
    try:
        event = await get_event(event_id, uow_factory)

    except EventNotFoundError as exc:
        raise APIError(ErrorCode.EVENT_NOT_FOUND) from exc

    return EventResponse.model_validate(event)
