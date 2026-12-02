# Política compartilhada de reconciliação de estoque.
# Não realiza operações de entrada e saída.

from dataclasses import dataclass
from enum import Enum
from hashlib import sha256
from json import dumps
from typing import Mapping
from uuid import UUID

from shared.domain.validators import (
    MAX_CAPACITY,
    MAX_PURCHASE_QUANTITY,
)
from shared.redis.types import (
    HoldSnapshot,
    StockSnapshot,
)


MAX_REVISION = 9_007_199_254_740_990


class ReconciliationAction(str, Enum):
    CONSISTENT = "consistent"
    DEFER = "defer"
    INCONSISTENT = "inconsistent"
    INCREASE = "increase"
    DECREASE = "decrease"
    CLEANUP = "cleanup"
    RECOVER = "recover"


class HoldKind(str, Enum):
    LIVE = "live"
    ORPHAN = "orphan"
    PERSISTED = "persisted"


class ReconciliationPolicyError(ValueError):
    """Invalid reconciliation evidence."""


@dataclass(frozen=True, slots=True)
class ReservationEvidence:
    reservation_id: UUID
    event_id: UUID
    quantity: int
    request_hash: str


@dataclass(frozen=True, slots=True)
class ParsedHold:
    member: str
    reservation_id: UUID
    quantity: int
    request_hash: str
    owner_token: UUID
    generation: UUID
    timestamp_ms: int

    def expected_marker(
        self,
        event_id: UUID,
    ) -> str:
        return ":".join((
            str(event_id),
            str(self.quantity),
            self.request_hash,
            str(self.owner_token),
            str(self.generation),
        ))


@dataclass(frozen=True, slots=True)
class ClassifiedHold:
    hold: ParsedHold
    kind: HoldKind


@dataclass(frozen=True, slots=True)
class ReconciliationPlan:
    action: ReconciliationAction
    postgres_available: int
    redis_available: int | None
    expected_available: int | None
    live_quantity: int

    holds: tuple[ClassifiedHold, ...] = ()

    reason: str | None = None

    @property
    def drift(self) -> int | None:
        if (
            self.redis_available is None
            or self.expected_available is None
        ):
            return None

        return (
            self.redis_available
            - self.expected_available
        )

    @property
    def removable_holds(
        self,
    ) -> tuple[ParsedHold, ...]:
        return tuple(
            classified.hold
            for classified in self.holds
            if classified.kind in (
                HoldKind.ORPHAN,
                HoldKind.PERSISTED,
            )
        )


def _parse_integer(
    value: str | None,
    minimum: int,
    maximum: int,
) -> int:
    if (
        not isinstance(value, str)
        or not value
        or not value.isascii()
        or not value.isdecimal()
    ):
        raise ReconciliationPolicyError(
            "Invalid integer representation."
        )

    if len(value) > 1 and value.startswith("0"):
        raise ReconciliationPolicyError(
            "Noncanonical integer representation."
        )

    if len(value) > len(str(maximum)):
        raise ReconciliationPolicyError(
            "Integer outside allowed range."
        )

    number = int(value)

    if not minimum <= number <= maximum:
        raise ReconciliationPolicyError(
            "Integer outside allowed range."
        )

    return number


def _parse_uuid(value: str | None) -> UUID:
    if not isinstance(value, str):
        raise ReconciliationPolicyError(
            "Missing UUID."
        )

    try:
        parsed = UUID(value)

    except ValueError as exc:
        raise ReconciliationPolicyError(
            "Invalid UUID."
        ) from exc

    if str(parsed) != value:
        raise ReconciliationPolicyError(
            "Noncanonical UUID."
        )

    return parsed


def _valid_hash(value: str, length: int) -> bool:
    return (
        isinstance(value, str)
        and len(value) == length
        and all(
            char in "0123456789abcdef"
            for char in value
        )
    )


def parse_hold(raw: HoldSnapshot) -> ParsedHold:
    parts = raw.member.split(":")

    if len(parts) != 5:
        raise ReconciliationPolicyError(
            "Invalid hold member format."
        )

    (
        reservation_id,
        quantity,
        request_hash,
        owner_token,
        generation,
    ) = parts

    if not _valid_hash(request_hash, 64):
        raise ReconciliationPolicyError(
            "Invalid hold request hash."
        )

    return ParsedHold(
        member=raw.member,
        reservation_id=_parse_uuid(
            reservation_id
        ),
        quantity=_parse_integer(
            quantity,
            1,
            MAX_PURCHASE_QUANTITY,
        ),
        request_hash=request_hash,
        owner_token=_parse_uuid(owner_token),
        generation=_parse_uuid(generation),
        timestamp_ms=_parse_integer(
            raw.score,
            1,
            MAX_REVISION,
        ),
    )


def classify_hold(
    hold: ParsedHold,
    *,
    event_id: UUID,
    evidence: ReservationEvidence | None,
    timestamp_ms: int,
    hold_min_age_seconds: int,
) -> ClassifiedHold:
    if hold.timestamp_ms > timestamp_ms:
        raise ReconciliationPolicyError(
            "Hold timestamp is in the future."
        )

    if evidence is not None:
        if (
            evidence.reservation_id
                != hold.reservation_id
            or evidence.event_id != event_id
            or evidence.quantity != hold.quantity
            or evidence.request_hash
                != hold.request_hash
        ):
            raise ReconciliationPolicyError(
                "Hold conflicts with persistent evidence."
            )

        return ClassifiedHold(
            hold=hold,
            kind=HoldKind.PERSISTED,
        )

    age_ms = timestamp_ms - hold.timestamp_ms

    minimum_age_ms = hold_min_age_seconds * 1000

    if age_ms < minimum_age_ms:
        kind = HoldKind.LIVE

    else:
        kind = HoldKind.ORPHAN

    return ClassifiedHold(
        hold=hold,
        kind=kind,
    )


def _healthy_metadata(
    snapshot: StockSnapshot,
) -> bool:
    if not snapshot.metadata_exists:
        return False

    if snapshot.stored_run_id != snapshot.run_id:
        return False

    if not _valid_hash(
        snapshot.run_id, 40
    ):
        return False

    if snapshot.dirty != "0":
        return False

    try:
        _parse_uuid(snapshot.generation)

        _parse_integer(
            snapshot.revision,
            0,
            MAX_REVISION - 1,
        )

    except ReconciliationPolicyError:
        return False

    return True


def healthy_metadata(snapshot: StockSnapshot) -> bool:
    """Validate stock metadata without performing I/O."""
    return _healthy_metadata(snapshot)


def plan_reconciliation(
    snapshot: StockSnapshot,
    *,
    capacity: int,
    postgres_available: int,
    evidence: Mapping[
        UUID,
        ReservationEvidence | None,
    ],
    hold_min_age_seconds: int,
) -> ReconciliationPlan:
    if (
        type(capacity) is not int
        or not 1 <= capacity <= MAX_CAPACITY
    ):
        raise ValueError("Invalid event capacity.")

    if (
        type(postgres_available) is not int
        or not 0 <= postgres_available <= capacity
    ):
        raise ValueError(
            "Invalid PostgreSQL availability."
        )

    if (
        type(hold_min_age_seconds) is not int
        or hold_min_age_seconds <= 0
    ):
        raise ValueError(
            "Invalid minimum hold age."
        )

    redis_available = None

    if snapshot.available is not None:
        try:
            redis_available = _parse_integer(
                snapshot.available,
                0,
                MAX_CAPACITY,
            )

        except ReconciliationPolicyError:
            pass

    classified: list[ClassifiedHold] = []

    seen_members: set[str] = set()

    try:
        for raw in snapshot.holds:
            hold = parse_hold(raw)

            if hold.member in seen_members:
                raise ReconciliationPolicyError(
                    "Duplicate hold member."
                )

            seen_members.add(hold.member)

            # Ausência de consulta não equivale
            # à ausência de reserva persistida.

            if hold.reservation_id not in evidence:
                raise ReconciliationPolicyError(
                    "Missing persistence lookup."
                )

            classified.append(
                classify_hold(
                    hold,
                    event_id=snapshot.event_id,
                    evidence=evidence[
                        hold.reservation_id
                    ],
                    timestamp_ms=snapshot.timestamp_ms,
                    hold_min_age_seconds=(
                        hold_min_age_seconds
                    ),
                )
            )

    except ReconciliationPolicyError as exc:
        return ReconciliationPlan(
            action=ReconciliationAction.INCONSISTENT,
            postgres_available=postgres_available,
            redis_available=redis_available,
            expected_available=None,
            live_quantity=0,
            reason=str(exc),
        )

    live_quantity = sum(
        item.hold.quantity
        for item in classified
        if item.kind is HoldKind.LIVE
    )

    expected_available = (
        postgres_available - live_quantity
    )

    if expected_available < 0:
        return ReconciliationPlan(
            action=ReconciliationAction.INCONSISTENT,
            postgres_available=postgres_available,
            redis_available=redis_available,
            expected_available=None,
            live_quantity=live_quantity,
            holds=tuple(classified),
            reason="Live holds exceed SQL availability.",
        )

    reason = None

    if live_quantity > 0:
        action = ReconciliationAction.DEFER

        reason = "Live holds prevent generation replacement."

    elif (
        redis_available is None
        or redis_available > capacity
        or not _healthy_metadata(snapshot)
    ):
        action = ReconciliationAction.RECOVER

    elif redis_available < expected_available:
        action = ReconciliationAction.INCREASE

    elif redis_available > expected_available:
        action = ReconciliationAction.DECREASE

    elif classified:
        action = ReconciliationAction.CLEANUP

    else:
        action = ReconciliationAction.CONSISTENT

    return ReconciliationPlan(
        action=action,
        postgres_available=postgres_available,
        redis_available=redis_available,
        expected_available=expected_available,
        live_quantity=live_quantity,
        holds=tuple(classified),
        reason=reason,
    )



def recovery_signature(
    snapshot: StockSnapshot,
    plan: ReconciliationPlan,
    *,
    capacity: int,
) -> str:
    """Identify the evidence supporting a recovery plan."""

    payload = {
        "event_id": str(snapshot.event_id),
        "run_id": snapshot.run_id,
        "stored_run_id": snapshot.stored_run_id,
        "generation": snapshot.generation,
        "revision": snapshot.revision,
        "dirty": snapshot.dirty,
        "capacity": capacity,
        "action": plan.action.value,
        "postgres_available": plan.postgres_available,
        "redis_available": snapshot.available,
        "expected_available": plan.expected_available,
        "live_quantity": plan.live_quantity,
        "holds": sorted(
            (
                item.hold.member,
                item.hold.timestamp_ms,
                item.kind.value,
            )
            for item in plan.holds
        ),
    }

    canonical = dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    )

    return sha256(
        canonical.encode("utf-8")
    ).hexdigest()


def observation_signature(
    snapshot: StockSnapshot,
    plan: ReconciliationPlan,
    *,
    capacity: int,
) -> str:
    """Identify equivalent divergence across consecutive cycles.

    Healthy stock without holds may change its absolute
    availability and revision during legitimate traffic.

    Preserve confirmation only when the signed divergence,
    event identity, generation and capacity remain equivalent.

    All other recovery plans retain exact evidence matching.
    Publication still requires strict plan revalidation and
    the current Redis fingerprint.
    """
    simple_drift = (
        plan.action in (
            ReconciliationAction.INCREASE,
            ReconciliationAction.DECREASE,
        )
        and _healthy_metadata(snapshot)
        and not snapshot.holds
        and not plan.holds
        and plan.live_quantity == 0
        and plan.expected_available == plan.postgres_available
        and plan.drift is not None
        and plan.drift != 0
    )

    if not simple_drift:
        return recovery_signature(
            snapshot,
            plan,
            capacity=capacity,
        )

    payload = {
        "schema": "simple-drift-v1",
        "event_id": str(snapshot.event_id),
        "run_id": snapshot.run_id,
        "stored_run_id": snapshot.stored_run_id,
        "generation": snapshot.generation,
        "capacity": capacity,
        "action": plan.action.value,
        "drift": plan.drift,
    }

    canonical = dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    )

    return sha256(
        canonical.encode("utf-8")
    ).hexdigest()
