# Centraliza as requisições HTTP dos testes.

from pathlib import Path

import httpx
from tests.client.routing import load_router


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
        *,
        service_urls: dict[str, str] | None = None,
        transport: httpx.BaseTransport | None = None,
    ):
        self.router = load_router(TARGETS_FILE, scenario)
        if service_urls is not None:
            self.router = self.router.with_service_urls(service_urls)
        self.scenario = scenario
        self.base_url = self.router.route("purchases").base_url
        self.routes = {name: self.router.route(name).path for name in (
            "health", "events", "event", "purchases", "reservation", "cancel_reservation",
            "reservation_payment", "payment", "tickets", "ticket", "payment_fault",
            *(("reservations", "payments") if scenario in ("A", "B") else ()),
        )}
        self.timeout = timeout
        self.http = httpx.Client(timeout=timeout, trust_env=False, transport=transport)

    def url(self, route, **path_params):
        return self.router.url(route, **path_params)

    def health_all(self):
        return {service: self.http.get(url) for service, url in self.router.health_urls().items()}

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
        return self.http.request(method, self.url(route, **(path_params or {})), **kwargs)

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