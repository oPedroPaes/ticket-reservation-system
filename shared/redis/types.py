# Tipos utilizados pelas operações compartilhadas de estoque Redis.

from dataclasses import dataclass
from uuid import UUID


@dataclass(frozen=True, slots=True)
class StockGeneration:
    run_id: str
    generation: UUID


@dataclass(frozen=True, slots=True)
class ReservationAttempt:
    event_id: UUID
    reservation_id: UUID
    quantity: int
    request_hash: str
    owner_token: UUID
    stock_generation: StockGeneration


@dataclass(frozen=True, slots=True)
class CompensationAttempt:
    event_id: UUID
    reservation_id: UUID
    quantity: int
    request_hash: str
    compensation_token: UUID
    stock_generation: StockGeneration