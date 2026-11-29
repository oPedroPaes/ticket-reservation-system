# Definição dos endpoints HTTP relacionados às reservas.

from collections.abc import Callable
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Query, status

from app.dependencies import get_uow_factory
from app.infrastructure.database.unit_of_work import UnitOfWork
from app.modules.reservation.application.create_event import create_event
from app.modules.reservation.application.dto import CreateEventData
from app.modules.reservation.application.get_event import get_event
from app.modules.reservation.application.list_events import list_events
from app.modules.reservation.domain.exceptions import EventNotFoundError
from shared.api.errors import APIError, ErrorCode
from shared.api.schemas import (
    EventCreate,
    EventListResponse,
    EventResponse,
    PaginationParams,
)

router = APIRouter(tags=["Events"])

UowFactory = Annotated[
    Callable[[], UnitOfWork],
    Depends(get_uow_factory),
]


@router.post(
    "/events",
    response_model=EventResponse,
    status_code=status.HTTP_201_CREATED,
)
async def create_event_endpoint(
    payload: EventCreate,
    uow_factory: UowFactory,
) -> EventResponse:
    data = CreateEventData(
        name=payload.name,
        description=payload.description,
        event_date=payload.event_date,
        capacity=payload.capacity,
        price=payload.price,
    )

    event = await create_event(data, uow_factory)

    return EventResponse.model_validate(event)


@router.get(
    "/events",
    response_model=EventListResponse,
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