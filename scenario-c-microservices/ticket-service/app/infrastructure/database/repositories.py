# Implementação da persistência e consulta dos ingressos.

from collections.abc import Sequence
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.application.dto import CreateTicketData
from app.domain.entities import Ticket
from app.domain.enums import TicketStatus
from app.domain.exceptions import (
    ValidationCodeCollisionError,
)
from app.infrastructure.database.models import TicketModel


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

        try:
            async with self._session.begin_nested():
                self._session.add_all(models)

                await self._session.flush()

                created = [
                    self._to_entity(model)
                    for model in models
                ]

        except IntegrityError as exc:
            sqlstate = getattr(
                exc.orig,
                "sqlstate",
                None,
            )

            diagnostic = getattr(
                exc.orig,
                "diag",
                None,
            )

            constraint = getattr(
                diagnostic,
                "constraint_name",
                None,
            )

            if (
                sqlstate == "23505"
                and constraint == "uq_tickets_validation_code"
            ):
                raise ValidationCodeCollisionError(
                    "Ticket validation code collision"
                ) from exc

            raise

        return created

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
