# Observa a conclusão do fluxo de compra.

from dataclasses import dataclass
from time import monotonic, sleep

import httpx

from tests.client.scenario_client import ScenarioClient


TERMINAL_STATUSES = {
    "CONFIRMED",
    "CANCELLED",
}


class E2ETimeout(TimeoutError):
    pass


@dataclass(frozen=True, slots=True)
class PurchaseResult:
    response: httpx.Response
    reservation: dict | None
    tickets: list[dict]


def validate_polling(
    interval_ms: int,
    timeout_s: float,
) -> None:
    if not 0 < interval_ms:
        raise ValueError(
            "Polling interval must be positive."
        )

    if not 0 < timeout_s:
        raise ValueError(
            "Polling timeout must be positive."
        )


def remaining_timeout(
    client: ScenarioClient,
    deadline: float,
) -> float:
    remaining = deadline - monotonic()

    if remaining <= 0:
        raise E2ETimeout(
            "End-to-end polling deadline exceeded."
        )

    return min(client.timeout, remaining)


def wait_for_terminal(
    client: ScenarioClient,
    reservation: dict,
    *,
    deadline: float,
    interval_ms: int = 100,
) -> dict:
    if interval_ms <= 0:
        raise ValueError(
            "Polling interval must be positive."
        )

    current = reservation

    while True:
        status = current["status"]

        if status in TERMINAL_STATUSES:
            return current

        if status != "PENDING_PAYMENT":
            raise ValueError(
                f"Unexpected reservation status: {status}"
            )

        reservation_id = current["reservation_id"]

        remaining = deadline - monotonic()

        if remaining <= 0:
            raise E2ETimeout(
                f"Reservation {reservation_id} "
                "did not reach a terminal state."
            )

        sleep(
            min(interval_ms / 1000, remaining)
        )

        response = client.get_reservation(
            reservation_id,
            timeout=remaining_timeout(
                client,
                deadline,
            ),
        )

        response.raise_for_status()

        if monotonic() > deadline:
            raise E2ETimeout(
                "Reservation polling deadline exceeded."
            )

        current = response.json()


def wait_for_tickets(
    client: ScenarioClient,
    reservation: dict,
    *,
    deadline: float,
    interval_ms: int = 100,
) -> list[dict]:
    if interval_ms <= 0:
        raise ValueError(
            "Polling interval must be positive."
        )

    reservation_id = reservation["reservation_id"]
    quantity = reservation["quantity"]

    while True:
        response = client.get_reservation_tickets(
            reservation_id,
            timeout=remaining_timeout(
                client,
                deadline,
            ),
        )

        response.raise_for_status()

        if monotonic() > deadline:
            raise E2ETimeout(
                "Ticket polling deadline exceeded."
            )

        tickets = response.json()

        if not isinstance(tickets, list):
            raise ValueError(
                "Expected a ticket list."
            )

        if len(tickets) == quantity:
            return tickets

        if len(tickets) > quantity:
            raise ValueError(
                "More tickets than reserved quantity."
            )

        if client.scenario in ("A", "B"):
            raise ValueError(
                "Confirmed synchronous purchase "
                "has missing tickets."
            )

        remaining = deadline - monotonic()

        if remaining <= 0:
            raise E2ETimeout(
                f"Tickets for {reservation_id} "
                "did not converge."
            )

        sleep(
            min(interval_ms / 1000, remaining)
        )


def complete_purchase(
    client: ScenarioClient,
    event_id: str,
    quantity: int,
    idempotency_key: str,
    *,
    interval_ms: int = 100,
    timeout_s: float = 90,
) -> PurchaseResult:
    validate_polling(
        interval_ms,
        timeout_s,
    )

    response = client.purchase(
        event_id,
        quantity,
        idempotency_key,
    )

    if response.status_code not in (200, 201, 202):
        return PurchaseResult(
            response=response,
            reservation=None,
            tickets=[],
        )

    deadline = monotonic() + timeout_s

    reservation = response.json()

    if client.scenario in ("A", "B"):
        if response.status_code == 202:
            raise ValueError(
                "Unexpected asynchronous response."
            )

        if (
            response.status_code == 201
            and reservation["status"]
            not in TERMINAL_STATUSES
        ):
            raise ValueError(
                "New synchronous purchase "
                "must be terminal."
            )

    if client.scenario == "C":
        if response.status_code == 201:
            raise ValueError("Unexpected synchronous response in C")
        if response.status_code == 202 and reservation["status"] != "PENDING_PAYMENT":
            raise ValueError("New asynchronous purchase must be pending")
    if response.status_code == 200 and response.headers.get("Idempotent-Replayed") != "true":
        raise ValueError("Missing replay header")

    reservation = wait_for_terminal(
        client,
        reservation,
        deadline=deadline,
        interval_ms=interval_ms,
    )

    tickets = []

    if reservation["status"] == "CONFIRMED":
        tickets = wait_for_tickets(
            client,
            reservation,
            deadline=deadline,
            interval_ms=interval_ms,
        )

    return PurchaseResult(
        response=response,
        reservation=reservation,
        tickets=tickets,
    )