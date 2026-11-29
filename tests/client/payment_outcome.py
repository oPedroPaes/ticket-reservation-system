# Seleciona chaves com resultados de pagamento conhecidos.

import re
from decimal import Decimal
from pathlib import Path

from dotenv import dotenv_values

from shared.idempotency.reservation_id import (
    generate_reservation_id,
)
from shared.payment.simulator import (
    PaymentConfig,
    PaymentOutcome,
    plan_payment,
)


ROOT = Path(__file__).resolve().parents[2]


def load_payment_config() -> PaymentConfig:
    values = dotenv_values(
        ROOT / "common.env"
    )

    return PaymentConfig(
        seed=values["PAYMENT_SEED"],
        approval_rate=Decimal(
            values["PAYMENT_APPROVAL_RATE"]
        ),
        latency_min_ms=int(
            values["PAYMENT_LATENCY_MIN_MS"]
        ),
        latency_max_ms=int(
            values["PAYMENT_LATENCY_MAX_MS"]
        ),
        timeout_ms=int(
            values["PAYMENT_TIMEOUT_MS"]
        ),
    )


def find_payment_key(
    label: str,
    outcome: PaymentOutcome,
    config: PaymentConfig | None = None,
    *,
    max_attempts: int = 10000,
) -> str:
    if not re.fullmatch(
        r"[A-Za-z0-9_-]{1,48}",
        label,
    ):
        raise ValueError(
            "Invalid payment key label."
        )

    if outcome not in (
        PaymentOutcome.APPROVED,
        PaymentOutcome.REJECTED,
    ):
        raise ValueError(
            "Unsupported payment outcome."
        )

    if (
        type(max_attempts) is not int
        or not 1 <= max_attempts <= 100000
    ):
        raise ValueError(
            "Invalid number of attempts."
        )

    if config is None:
        config = load_payment_config()

    for index in range(max_attempts):
        key = f"test-{label}-{index:05d}"

        reservation_id = generate_reservation_id(
            key
        )

        plan = plan_payment(
            reservation_id,
            config,
        )

        if plan.outcome == outcome:
            return key

    raise RuntimeError(
        f"Could not find a key for {outcome.value}."
    )