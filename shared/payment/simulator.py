# Simulador compartilhado de processamento de pagamentos.

import asyncio
import hashlib
from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from typing import Final
from uuid import UUID


HASH_PARTITION_BYTES: Final[int] = 16
HASH_PARTITION_RANGE: Final[int] = 2**128

SLOW_MODE_EXTRA_MS: Final[int] = 1000


class PaymentOutcome(StrEnum):
    APPROVED = "APPROVED"
    REJECTED = "REJECTED"


class PaymentFaultMode(StrEnum):
    NORMAL = "normal"
    SLOW = "slow"
    UNAVAILABLE = "unavailable"


class PaymentSimulationError(Exception):
    """Base exception for technical payment simulation failures."""


class PaymentTimeoutError(PaymentSimulationError):
    """Raised when the simulated payment exceeds its timeout."""


class PaymentUnavailableError(PaymentSimulationError):
    """Raised when the simulated payment is unavailable."""


@dataclass(frozen=True, slots=True)
class PaymentConfig:
    seed: str = "7f3a9c2e81d64b05"
    approval_rate: Decimal = Decimal("0.90")
    latency_min_ms: int = 50
    latency_max_ms: int = 250
    timeout_ms: int = 2000

    def __post_init__(self) -> None:
        if not isinstance(self.seed, str) or not self.seed:
            raise ValueError(
                "Payment seed must be a non-empty string."
            )
        try:
            self.seed.encode("utf-8")
        except UnicodeEncodeError as exc:
            raise ValueError(
                "Payment seed must be valid UTF-8 text."
            ) from exc

        if not isinstance(self.approval_rate, Decimal):
            raise ValueError(
                "Payment approval rate must be a Decimal."
            )

        if not self.approval_rate.is_finite():
            raise ValueError(
                "Payment approval rate must be finite."
            )

        if not Decimal("0") <= self.approval_rate <= Decimal("1"):
            raise ValueError(
                "Payment approval rate must be between 0 and 1."
            )

        for field_name in (
            "latency_min_ms",
            "latency_max_ms",
            "timeout_ms",
        ):
            value = getattr(self, field_name)

            if isinstance(value, bool) or not isinstance(value, int):
                raise ValueError(
                    f"{field_name} must be an integer."
                )

        if self.latency_min_ms < 0:
            raise ValueError(
                "Minimum payment latency must not be negative."
            )

        if self.latency_max_ms < self.latency_min_ms:
            raise ValueError(
                "Maximum latency must not be below minimum latency."
            )

        if self.timeout_ms <= 0:
            raise ValueError(
                "Payment timeout must be greater than zero."
            )

        if self.latency_max_ms >= self.timeout_ms:
            raise ValueError(
                "Maximum normal latency must be below the timeout."
            )


@dataclass(frozen=True, slots=True)
class PaymentPlan:
    outcome: PaymentOutcome
    latency_ms: int


def plan_payment(
    reservation_id: UUID,
    config: PaymentConfig,
) -> PaymentPlan:
    """Determine the payment outcome and normal latency."""

    if not isinstance(reservation_id, UUID):
        raise TypeError(
            "Reservation ID must be a UUID."
        )

    payload = (
        f"{config.seed}:{reservation_id}"
    ).encode("utf-8")

    digest = hashlib.sha256(payload).digest()

    approval_value = int.from_bytes(
        digest[:HASH_PARTITION_BYTES],
        byteorder="big",
    )

    latency_value = int.from_bytes(
        digest[HASH_PARTITION_BYTES:],
        byteorder="big",
    )

    numerator, denominator = (
        config.approval_rate.as_integer_ratio()
    )

    approved = (
        approval_value * denominator
        < numerator * HASH_PARTITION_RANGE
    )

    outcome = (
        PaymentOutcome.APPROVED
        if approved
        else PaymentOutcome.REJECTED
    )

    latency_range = (
        config.latency_max_ms
        - config.latency_min_ms
        + 1
    )

    latency_ms = (
        config.latency_min_ms
        + (
            latency_value * latency_range
            // HASH_PARTITION_RANGE
        )
    )

    return PaymentPlan(
        outcome=outcome,
        latency_ms=latency_ms,
    )


async def simulate_payment(
    reservation_id: UUID,
    config: PaymentConfig,
    mode: PaymentFaultMode = PaymentFaultMode.NORMAL,
) -> PaymentOutcome:
    """Execute an asynchronous payment simulation."""

    mode = PaymentFaultMode(mode)

    plan = plan_payment(
        reservation_id,
        config,
    )

    if mode == PaymentFaultMode.UNAVAILABLE:
        raise PaymentUnavailableError(
            "Payment simulator is unavailable."
        )

    latency_ms = plan.latency_ms

    if mode == PaymentFaultMode.SLOW:
        latency_ms = (
            config.timeout_ms
            + SLOW_MODE_EXTRA_MS
        )

    try:
        async with asyncio.timeout(
            config.timeout_ms / 1000
        ):
            await asyncio.sleep(
                latency_ms / 1000
            )

    except TimeoutError as exc:
        raise PaymentTimeoutError(
            "Payment simulation timed out."
        ) from exc

    return plan.outcome