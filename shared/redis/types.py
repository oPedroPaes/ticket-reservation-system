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

@dataclass(frozen=True, slots=True)
class CycleLease:
    token: UUID
    run_id: str
    sequence: int


@dataclass(frozen=True, slots=True)
class EventLease:
    event_id: UUID
    token: UUID
    run_id: str
    rebuilding: bool


@dataclass(frozen=True, slots=True)
class HoldSnapshot:
    member: str
    score: str


@dataclass(frozen=True, slots=True)
class StockSnapshot:
    event_id: UUID
    run_id: str
    timestamp_ms: int

    available: str | None

    metadata_exists: bool
    stored_run_id: str | None
    generation: str | None
    revision: str | None
    dirty: str | None

    holds: tuple[HoldSnapshot, ...]

    observation: tuple[tuple[str, str], ...]

    fingerprint: str
