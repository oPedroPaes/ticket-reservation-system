"""Observe Redis stock recovery without claiming global convergence."""

import json
import math
import time

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Mapping


REDIS_THRESHOLD_S = 30.0


@dataclass(frozen=True)
class EventObservation:
    event_id: str
    drift: int | None
    metadata_valid: bool | None
    residual_holds: int | None
    violations: tuple[str, ...] = ()
    error: str | None = None

    @property
    def conclusive(self):
        return (
            self.error is None
            and type(self.drift) is int
            and type(self.metadata_valid) is bool
            and type(self.residual_holds) is int
            and self.residual_holds >= 0
        )

    @property
    def consistent(self):
        return (
            self.conclusive
            and self.drift == 0
            and self.metadata_valid is True
            and self.residual_holds == 0
            and not self.violations
        )


@dataclass(frozen=True)
class RecoveryResult:
    state: str
    threshold_s: float
    observation_deadline_s: float
    first_consistent_s: float | None
    confirmed_s: float | None
    within_threshold: bool | None
    samples: int
    conclusive_samples: int
    inconclusive_samples: int
    violations_seen: tuple[str, ...]
    scope: str = "redis_stock"
    last_eligible_conclusive_s: float | None = None
    contention_samples: int = 0


def observe_recovery(
    sample: Callable[[], Mapping[str, EventObservation]],
    *,
    event_ids,
    ready_at: float,
    sink: Path,
    interval_s=0.5,
    deadline_s=45.0,
    required_consecutive=2,
    measurement_end_at=None,
    clock=time.monotonic,
    sleep=time.sleep,
):
    """Observe stock recovery from effective dependency readiness.

    The observation deadline is independent of the contractual
    threshold. Missing evidence is never converted to zero drift.
    """

    ids = tuple(event_ids)
    expected = frozenset(ids)

    if not expected or len(expected) != len(ids):
        raise ValueError("invalid event inventory")

    if (
        not math.isfinite(ready_at)
        or ready_at > clock()
        or not math.isfinite(interval_s)
        or interval_s <= 0
        or not math.isfinite(deadline_s)
        or deadline_s < REDIS_THRESHOLD_S
        or type(required_consecutive) is not int
        or required_consecutive < 2
    ):
        raise ValueError("invalid recovery settings")

    observation_deadline = ready_at + deadline_s

    if measurement_end_at is not None:
        if not math.isfinite(measurement_end_at):
            raise ValueError("Fim da medição inválido.")

    deadline = (
        min(observation_deadline, measurement_end_at)
        if measurement_end_at is not None
        else observation_deadline
    )

    first = None
    confirmed = None

    streak = 0
    samples = 0
    conclusive_samples = 0
    last_eligible_conclusive_s = None
    last_eligible_inconsistent = False
    contention_samples = 0
    inconclusive_samples = 0

    violations = set()

    state = "inconclusive"

    with Path(sink).open(
        "x", encoding="utf-8"
    ) as stream:

        while clock() < deadline:
            started = clock()
            utc_started = datetime.now(
                timezone.utc
            ).isoformat()

            error = None
            observations = {}

            try:
                observations = dict(sample())

                if set(observations) != expected:
                    raise ValueError(
                        "incomplete event inventory"
                    )

                for event_id, row in observations.items():
                    if not isinstance(row, EventObservation):
                        raise ValueError("invalid event observation")

                    if row.event_id != event_id:
                        raise ValueError("event identity mismatch")

            except Exception as exc:
                observations = {}
                error = (
                    f"{type(exc).__name__}: {exc}"
                )

            ended = clock()

            conclusive = (
                error is None
                and set(observations) == expected
                and all(
                    row.conclusive
                    for row in observations.values()
                )
            )

            consistent = (
                conclusive
                and all(
                    row.consistent
                    for row in observations.values()
                )
            )

            samples += 1

            if conclusive:
                conclusive_samples += 1
            else:
                inconclusive_samples += 1

            within_measurement = (
                measurement_end_at is None
                or ended < measurement_end_at
            )

            eligible = (
                within_measurement
                and ended <= observation_deadline
            )

            if eligible:
                last_eligible_inconsistent = conclusive and not consistent
                if conclusive:
                    last_eligible_conclusive_s = ended - ready_at
            if (not conclusive and error is None and observations
                    and all(row.conclusive or row.error == "POSTGRES_EVENT_LOCK_BUSY"
                            for row in observations.values())):
                contention_samples += 1

            if within_measurement:
                for row in observations.values():
                    violations.update(row.violations)

            positive = None
            negative = None

            if conclusive:
                positive = sum(
                    max(row.drift, 0)
                    for row in observations.values()
                )

                negative = sum(
                    max(-row.drift, 0)
                    for row in observations.values()
                )

            record = {
                "index": samples,
                "started_s": started - ready_at,
                "ended_s": ended - ready_at,
                "started_utc": utc_started,
                "ended_utc": datetime.now(
                    timezone.utc
                ).isoformat(),
                "conclusive": conclusive,
                "consistent": consistent,
                "within_observation_deadline": (
                    ended <= observation_deadline
                ),
                "within_measurement_window": within_measurement,
                "eligible_for_confirmation": eligible,
                "drift_positive": positive,
                "drift_negative": negative,
                "drift_absolute": (
                    positive + negative
                    if conclusive else None
                ),
                "events": {
                    key: asdict(row)
                    for key, row in observations.items()
                },
                "error": error,
            }

            stream.write(
                json.dumps(record, sort_keys=True)
                + "\n"
            )

            stream.flush()

            if not eligible:
                break

            if consistent:
                if streak == 0:
                    first = ended - ready_at

                streak += 1

                if streak >= required_consecutive:
                    confirmed = ended - ready_at
                    state = "converged"
                    break

            else:
                streak = 0
                first = None

            remaining = deadline - clock()

            if remaining <= 0:
                break

            sleep(min(interval_s, remaining))

    if confirmed is None:
        sufficient_window = (
            measurement_end_at is None
            or measurement_end_at - ready_at >= REDIS_THRESHOLD_S
        )

        state = (
            "not_converged"
            if sufficient_window and last_eligible_inconsistent
            and last_eligible_conclusive_s is not None
            and last_eligible_conclusive_s >= REDIS_THRESHOLD_S
            else "inconclusive"
        )

    if violations:
        state = "violation"

    return RecoveryResult(
        state=state,
        threshold_s=REDIS_THRESHOLD_S,
        observation_deadline_s=deadline_s,
        first_consistent_s=first,
        confirmed_s=confirmed,
        within_threshold=(
            confirmed <= REDIS_THRESHOLD_S
            if confirmed is not None and not violations
            else None
        ),
        samples=samples,
        conclusive_samples=conclusive_samples,
        inconclusive_samples=inconclusive_samples,
        violations_seen=tuple(sorted(violations)),
        last_eligible_conclusive_s=last_eligible_conclusive_s,
        contention_samples=contention_samples,
    )
