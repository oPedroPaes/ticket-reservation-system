# Centraliza as requisições HTTP dos testes.

from pathlib import Path
from urllib.parse import quote

import httpx
import yaml


TARGETS_FILE = (
    Path(__file__).resolve().parents[1]
    / "config"
    / "targets.yaml"
)


class ScenarioClient:
    def __init__(
        self,
        scenario: str = "A",
        timeout: float = 10.0,
    ):
        targets = yaml.safe_load(
            TARGETS_FILE.read_text(encoding="utf-8")
        )

        if scenario not in targets:
            raise ValueError(
                f"Unsupported scenario: {scenario}"
            )

        target = targets[scenario]

        self.scenario = scenario
        self.base_url = target["base_url"]
        self.routes = target["routes"]
        self.timeout = timeout

        self.http = httpx.Client(
            base_url=self.base_url,
            timeout=timeout,
            trust_env=False,
        )

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()

    def close(self) -> None:
        self.http.close()

    def request(
        self,
        method: str,
        route: str,
        *,
        path_params: dict | None = None,
        **kwargs,
    ) -> httpx.Response:
        params = {
            key: quote(str(value), safe="")
            for key, value in (path_params or {}).items()
        }

        path = self.routes[route].format(**params)

        return self.http.request(
            method,
            path,
            **kwargs,
        )

    def health(self) -> httpx.Response:
        return self.request("GET", "health")

    def create_event(self, payload: dict) -> httpx.Response:
        return self.request(
            "POST",
            "events",
            json=payload,
        )

    def list_events(
        self,
        limit: int = 20,
        offset: int = 0,
    ) -> httpx.Response:
        return self.request(
            "GET",
            "events",
            params={
                "limit": limit,
                "offset": offset,
            },
        )

    def get_event(self, event_id: str) -> httpx.Response:
        return self.request(
            "GET",
            "event",
            path_params={"event_id": event_id},
        )

    def purchase(
        self,
        event_id: str,
        quantity: int,
        idempotency_key: str,
    ) -> httpx.Response:
        return self.request(
            "POST",
            "purchases",
            json={
                "event_id": event_id,
                "quantity": quantity,
            },
            headers={
                "Idempotency-Key": idempotency_key,
            },
        )

    def reserve(
        self,
        event_id: str,
        quantity: int,
        idempotency_key: str,
    ) -> httpx.Response:
        return self.request(
            "POST",
            "reservations",
            json={
                "event_id": event_id,
                "quantity": quantity,
            },
            headers={
                "Idempotency-Key": idempotency_key,
            },
        )

    def get_reservation(
        self,
        reservation_id: str,
        **kwargs,
    ) -> httpx.Response:
        return self.request(
            "GET",
            "reservation",
            path_params={
                "reservation_id": reservation_id,
            },
            **kwargs,
        )

    def cancel_reservation(
        self,
        reservation_id: str,
    ) -> httpx.Response:
        return self.request(
            "POST",
            "cancel_reservation",
            path_params={
                "reservation_id": reservation_id,
            },
        )

    def create_payment(
        self,
        reservation_id: str,
    ) -> httpx.Response:
        return self.request(
            "POST",
            "payments",
            json={
                "reservation_id": reservation_id,
            },
        )

    def get_payment(
        self,
        payment_id: str,
    ) -> httpx.Response:
        return self.request(
            "GET",
            "payment",
            path_params={
                "payment_id": payment_id,
            },
        )

    def get_reservation_payment(
        self,
        reservation_id: str,
    ) -> httpx.Response:
        return self.request(
            "GET",
            "reservation_payment",
            path_params={
                "reservation_id": reservation_id,
            },
        )

    def get_reservation_tickets(
        self,
        reservation_id: str,
        **kwargs,
    ) -> httpx.Response:
        return self.request(
            "GET",
            "tickets",
            path_params={
                "reservation_id": reservation_id,
            },
            **kwargs,
        )

    def get_ticket(
        self,
        ticket_id: str,
    ) -> httpx.Response:
        return self.request(
            "GET",
            "ticket",
            path_params={
                "ticket_id": ticket_id,
            },
        )

    def set_payment_fault(
        self,
        mode: str,
    ) -> httpx.Response:
        return self.request(
            "POST",
            "payment_fault",
            json={"mode": mode},
        )