# Implementação da persistência e consulta dos ingressos.

from collections.abc import Sequence
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.modules.ticket.application.dto import CreateTicketData
from app.modules.ticket.domain.entities import Ticket
from app.modules.ticket.domain.enums import TicketStatus
from app.modules.ticket.infrastructure.models import TicketModel


class PostgresTicketRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    @staticmethod
    def _to_entity(model: TicketModel) -> Ticket:
        return Ticket(
            id=model.id,
            reservation_id=model.reservation_id,
            event_id=model.event_id,
            sequence_number=model.sequence_number,
            validation_code=model.validation_code,
            status=TicketStatus(model.status),
            created_at=model.created_at,
        )

    async def create_many(
        self,
        tickets: Sequence[CreateTicketData],
    ) -> list[Ticket]:
        models = [
            TicketModel(
                id=ticket.ticket_id,
                reservation_id=ticket.reservation_id,
                event_id=ticket.event_id,
                sequence_number=ticket.sequence_number,
                validation_code=ticket.validation_code,
                status=TicketStatus.ISSUED.value,
            )
            for ticket in tickets
        ]

        self._session.add_all(models)

        await self._session.flush()

        return [
            self._to_entity(model)
            for model in models
        ]

    async def get_by_id(
        self,
        ticket_id: UUID,
    ) -> Ticket | None:
        model = await self._session.get(
            TicketModel,
            ticket_id,
        )

        if model is None:
            return None

        return self._to_entity(model)

    async def list_by_reservation_id(
        self,
        reservation_id: UUID,
    ) -> list[Ticket]:
        statement = (
            select(TicketModel)
            .where(
                TicketModel.reservation_id == reservation_id,
            )
            .order_by(
                TicketModel.sequence_number.asc(),
            )
        )

        result = await self._session.execute(statement)

        return [
            self._to_entity(model)
            for model in result.scalars().all()
        ]