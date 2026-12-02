from pathlib import Path

import pytest

from tests.experiment.routing import RoutingError, load_router, parse_targets

T = Path(__file__).resolve().parents[3] / "tests" / "config" / "targets.yaml"
RID = "a9b4ad80-90d4-46bb-bbe8-a04bcfbe9ba8"


def test_ab_flat():
    for s, port in (("A", 8000), ("B", 8001)):
        r = load_router(T, s)
        assert r.url("purchases") == f"http://127.0.0.1:{port}/api/purchases"
        assert r.health_urls() == {"app": f"http://127.0.0.1:{port}/health"}
        assert r.url("reservations").endswith("/api/reservations")


def test_c_routes_by_service():
    r = load_router(T, "C")
    assert r.url("purchases") == "http://127.0.0.1:8002/api/purchases"
    assert r.url("reservation", reservation_id=RID) == f"http://127.0.0.1:8002/api/reservations/{RID}"
    assert r.url("tickets", reservation_id=RID).startswith("http://127.0.0.1:8004/")
    assert r.url("reservation_payment", reservation_id=RID).startswith("http://127.0.0.1:8003/")
    assert r.url("payment_fault").startswith("http://127.0.0.1:8003/")
    assert set(r.health_urls()) == {"reservation", "payment", "ticket"}


def test_c_has_no_ab_only():
    r = load_router(T, "C")
    for e in ("reservations", "payments"):
        with pytest.raises(RoutingError):
            r.url(e)


def test_comparative_blocks_ab_only_everywhere():
    for s in "AB":
        r = load_router(T, s)
        with pytest.raises(RoutingError, match="A/B-only"):
            r.comparative_url("payments")
        assert r.comparative_url("purchases")


def test_param_validation_and_quoting():
    r = load_router(T, "A")
    with pytest.raises(RoutingError):
        r.url("reservation")
    assert "%2F" in r.url("reservation", reservation_id="a/b")
    with pytest.raises(RoutingError):
        r.url("nope")


def test_invalid_targets():
    base = {"routes": {"purchases": "/p", "reservation": "/r/{reservation_id}",
                       "tickets": "/t", "events": "/e", "health": "/h"}}
    with pytest.raises(RoutingError, match="cenario"):
        parse_targets({}, "A")
    with pytest.raises(RoutingError, match="base_url"):
        parse_targets({"A": base}, "A")
    with pytest.raises(RoutingError, match="URL"):
        parse_targets({"A": {**base, "base_url": "ftp://x"}}, "A")
    with pytest.raises(RoutingError, match="Unexpected route set"):
        parse_targets({"A": {"base_url": "http://x", "routes": {"health": "/h"}}}, "A")
    bad = {"services": {"s": "http://x"}, "routes": {k: {"path": "/x", "service": "z"} for k in base["routes"]}}
    with pytest.raises(RoutingError, match="nao declarado"):
        parse_targets({"C": bad}, "C")


def test_c_rejects_ab_only_route():
    import yaml

    for endpoint, service in (
        ("payments", "payment"),
        ("reservations", "reservation"),
    ):
        targets = yaml.safe_load(T.read_text())

        # Ensure the original configuration is valid.
        parse_targets(targets, "C")

        assert endpoint not in targets["C"]["routes"]

        # Introduce exactly one forbidden route.
        targets["C"]["routes"][endpoint] = {
            "path": targets["A"]["routes"][endpoint],
            "service": service,
        }

        with pytest.raises(
            RoutingError,
            match="Unexpected route set for C",
        ) as error:
            parse_targets(targets, "C")

        assert repr(endpoint) in str(error.value)


def test_ab_preserves_received_contract():
    import yaml

    actual = yaml.safe_load(T.read_text())
    expected = {'A': {'base_url': 'http://127.0.0.1:8000',
           'routes': {'cancel_reservation': '/api/reservations/{reservation_id}/cancel',
                      'event': '/api/events/{event_id}',
                      'events': '/api/events',
                      'health': '/health',
                      'payment': '/api/payments/{payment_id}',
                      'payment_fault': '/test/payment-fault',
                      'payments': '/api/payments',
                      'purchases': '/api/purchases',
                      'reservation': '/api/reservations/{reservation_id}',
                      'reservation_payment': '/api/reservations/{reservation_id}/payment',
                      'reservations': '/api/reservations',
                      'ticket': '/api/tickets/{ticket_id}',
                      'tickets': '/api/reservations/{reservation_id}/tickets'}},
     'B': {'base_url': 'http://127.0.0.1:8001',
           'routes': {'cancel_reservation': '/api/reservations/{reservation_id}/cancel',
                      'event': '/api/events/{event_id}',
                      'events': '/api/events',
                      'health': '/health',
                      'payment': '/api/payments/{payment_id}',
                      'payment_fault': '/test/payment-fault',
                      'payments': '/api/payments',
                      'purchases': '/api/purchases',
                      'reservation': '/api/reservations/{reservation_id}',
                      'reservation_payment': '/api/reservations/{reservation_id}/payment',
                      'reservations': '/api/reservations',
                      'ticket': '/api/tickets/{ticket_id}',
                      'tickets': '/api/reservations/{reservation_id}/tickets'}}}
    for scenario in ('A', 'B'):
        assert actual[scenario] == expected[scenario]
