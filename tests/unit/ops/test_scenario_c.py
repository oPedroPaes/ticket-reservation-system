from datetime import datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import Mock, patch
from uuid import uuid4

import pytest

from ops.common import compose_command, connect_database, has_redis
from ops.scenario_c import reset, stabilization
from ops.scenario_c.broker import Broker, MAIN, RETRIES, QUEUES, VHOST
from ops.scenario_c.config import PROJECT, TABLES, target
from ops.scenario_c.invariants import evaluate
from ops.scenario_c.operational_lock import OperationalError, exclusive
from ops.scenario_c.snapshots import fingerprint, redis_fingerprint


def test_targets(monkeypatch):
    monkeypatch.delenv("TCC_OPS_C_PROJECT", raising=False)
    assert target().project == PROJECT
    assert has_redis("C")
    assert target().ports["postgres"][5432] == 5435
    assert compose_command("C")[:4] == ["docker", "compose", "-p", PROJECT]
    monkeypatch.setenv("TCC_OPS_C_PROJECT", PROJECT + "-ops-unit")
    assert target().isolated
    assert target().ports["postgres"][5432] == 25435
    assert len(target().files) == 2


@pytest.mark.parametrize("name", ["ticket-reservation-scenario-a", "ticket-reservation-scenario-b", "../C", "", PROJECT + "-wrong"])
def test_wrong_target_rejected(monkeypatch, name):
    monkeypatch.setenv("TCC_OPS_C_PROJECT", name)
    with pytest.raises(ValueError):
        target()


@pytest.mark.parametrize("role", ["reservation", "payment", "ticket"])
def test_database_role(monkeypatch, role):
    monkeypatch.delenv("TCC_OPS_C_PROJECT", raising=False)
    with patch("ops.common.psycopg.connect") as connect:
        connect_database("C", database=role)
        assert connect.call_args.kwargs["dbname"] == f"{role}_db"
        assert connect.call_args.kwargs["user"] == "ops_user"
        assert connect.call_args.kwargs["port"] == 5435


def test_database_role_required():
    with pytest.raises(ValueError):
        connect_database("C")
    with pytest.raises(ValueError):
        connect_database("C", database="postgres")


def test_lock_and_persistent_marker(tmp_path, monkeypatch):
    monkeypatch.setattr("ops.scenario_c.operational_lock.state_directory", lambda _: tmp_path)
    with exclusive("test") as op:
        op.require_clean()
        op.begin("reset")
        with pytest.raises(OperationalError):
            with exclusive("test"):
                pytest.fail("concurrent lock acquired")
    with exclusive("test") as op:
        with pytest.raises(OperationalError):
            op.require_clean()
        op.begin("reset")
        op.finish()
        op.require_clean()


def test_reset_preflight_failure_no_mutation(monkeypatch):
    env, broker = Mock(), Mock()
    env.preflight.side_effect = OperationalError("wrong identity")
    monkeypatch.setattr(reset, "Environment", lambda _: env)
    monkeypatch.setattr(reset, "Broker", lambda _: broker)
    # Use a mocked context so this test never writes to the real marker.
    with patch.object(reset, "exclusive") as exclusive_mock:
        op = exclusive_mock.return_value.__enter__.return_value
        with pytest.raises(OperationalError):
            reset.reset_c()
        op.begin.assert_not_called()
        env.stop.assert_not_called()
        broker.drain_and_purge.assert_not_called()


def test_partial_reset_stays_incomplete(monkeypatch, tmp_path):
    monkeypatch.setattr("ops.scenario_c.operational_lock.state_directory", lambda _: tmp_path)
    env, broker = Mock(), Mock()
    broker.drain_and_purge.side_effect = OperationalError("broker failure")
    monkeypatch.setattr(reset, "Environment", lambda _: env)
    monkeypatch.setattr(reset, "Broker", lambda _: broker)
    with pytest.raises(OperationalError):
        reset.reset_c()
    assert (tmp_path / "incomplete").exists()
    env.start.assert_not_called()
    env.stop_after_failure.assert_called_once()


def snapshot(*, ready=False):
    return {"queues": {name: {"ready": 0, "unacked": 0, "total": 0, "dlx_pending": 0,
                             "consumers": int(ready and name in MAIN)} for name in QUEUES},
            "connections": sorted((f"{r}_user", VHOST, 2) for r in ("reservation", "payment", "ticket")) if ready else []}


def test_broker_residual_counts():
    snap = snapshot(ready=True)
    assert Broker.ready_snapshot(snap)
    q = next(iter(RETRIES))
    snap["queues"][q].update(total=3, dlx_pending=3)
    assert not Broker.empty(snap)
    report = Broker.diagnostics(snap)
    assert report["retry_messages"] == 3
    assert report["retry_dlx_pending"] == 3
    assert report["active_messages"] == 3
    with pytest.raises(OperationalError):
        Broker.require_idle(snap)


def test_missing_queue_field_rejected():
    from ops.scenario_c.broker import count
    for row in ({}, {"messages": None}, {"messages": -1}, {"messages": "0"}):
        with pytest.raises(OperationalError):
            count(row, "messages")


@pytest.mark.parametrize("sequence,expected", [
    ([("x", True), ("x", True)], "consistent"),
    ([("x", True), ("y", True), ("y", True)], "consistent"),
    ([("x", True), ("y", True), ("z", True)], "inconclusive"),
    ([("x", True), ("x", False), ("x", True)], "inconclusive"),
])
def test_stabilization(sequence, expected):
    values = iter(sequence)
    def observe():
        digest, complete = next(values)
        return {"violations": [], "drift": 0}, digest, complete
    report = stabilization.repeated_observation(observe, interval=0)
    assert report["stabilization_diagnostics"]["status"] == expected
    if expected == "inconclusive":
        assert report["drift"] is None


def test_stable_backlog_not_success():
    report = stabilization.repeated_observation(lambda: ({"violations": [{"code": "BROKER_BACKLOG"}], "drift": 0}, "same", True), interval=0)
    assert report["stabilization_diagnostics"]["status"] == "not_stabilized"


def test_fingerprint_uses_identity_not_counts():
    assert fingerprint([{"id": "a"}]) != fingerprint([{"id": "b"}])
    assert fingerprint([{"id": "a", "status": "CONFIRMED"}]) != fingerprint([{"id": "a", "status": "CANCELLED"}])
    base = {"events": [{"timestamp_ms": 1, "generation": "a", "revision": "0"}]}
    assert redis_fingerprint(base) == redis_fingerprint({"events": [{"timestamp_ms": 2, "generation": "a", "revision": "0"}]})
    assert redis_fingerprint(base) != redis_fingerprint({"events": [{"timestamp_ms": 2, "generation": "b", "revision": "0"}]})


def empty_data():
    return {role: {table: [] for table in tables} for role, tables in TABLES.items()}


def test_empty_report():
    data = empty_data()
    report, cross, messaging = evaluate(data, datetime.now(timezone.utc), 10, 5)
    assert not report["violations"] and not cross
    assert report["overbooking"] == report["unsold_temporarily"] == 0
    assert messaging["outbox_pending"] == 0


def test_orphans_and_conservation():
    data = empty_data()
    now = datetime.now(timezone.utc)
    eid, rid = uuid4(), uuid4()
    data["reservation"]["events"].append({"id": eid, "capacity": 10, "available_quantity": 9, "price": Decimal("5.00")})
    data["payment"]["payments"].append({"id": uuid4(), "reservation_id": rid, "amount": Decimal("5.00"), "status": "APPROVED", "processed_at": now})
    data["ticket"]["tickets"].append({"id": uuid4(), "reservation_id": rid, "event_id": eid, "validation_code": "A" * 16, "sequence_number": 1, "status": "ISSUED"})
    report, cross, _ = evaluate(data, now, 10, 5)
    assert "STOCK_CONSERVATION" in {v["code"] for v in report["violations"]}
    assert {"PAYMENT_RESERVATION_NOT_FOUND", "TICKET_RESERVATION_NOT_FOUND"} <= {v["code"] for v in cross}


def test_expired_pending_and_missing_idempotency():
    data = empty_data()
    now = datetime.now(timezone.utc)
    eid, rid = uuid4(), uuid4()
    data["reservation"]["events"].append({"id": eid, "capacity": 10, "available_quantity": 9, "price": Decimal("5.00")})
    data["reservation"]["reservations"].append({"id": rid, "event_id": eid, "quantity": 1, "status": "PENDING_PAYMENT", "cancel_reason": None, "total_amount": Decimal("5.00"), "created_at": now - timedelta(seconds=100), "expires_at": now - timedelta(seconds=40)})
    report, _, _ = evaluate(data, now, 10, 5)
    assert report["expired_pending"] == 1
    assert {"PENDING_SAGA", "EXPIRED_PENDING", "INVALID_IDEMPOTENCY_COUNT"} <= {v["code"] for v in report["violations"]}


@pytest.mark.parametrize(
    ("method", "accept", "body", "expected"),
    [
        ("GET", "application/json", b'{"name":"ops_user"}',
         {"name": "ops_user"}),
        ("DELETE", "*/*", b"", None),
    ],
)
def test_broker_http_content_negotiation(
    method, accept, body, expected
):
    from unittest.mock import MagicMock

    broker = Broker.__new__(Broker)
    broker.url = "http://127.0.0.1:25674/api"
    broker.auth = "Basic test"

    with patch("ops.scenario_c.broker.OPENER") as opener:
        response = MagicMock()

        response.read.return_value = body

        opener.open.return_value.__enter__.return_value = (
            response
        )

        result = broker.api("/test", method=method)

        request = opener.open.call_args.args[0]

        assert request.get_method() == method
        assert request.get_header("Accept") == accept
        assert result == expected


def test_broker_http_error_preserves_diagnostic():
    from io import BytesIO
    from urllib.error import HTTPError

    broker = Broker.__new__(Broker)
    broker.url = "http://127.0.0.1:25674/api"
    broker.auth = "Basic test"

    path = "/queues/scenario-c/reservation.queue/contents"

    error = HTTPError(
        broker.url + path,
        406,
        "Not Acceptable",
        {},
        BytesIO(b"test diagnostic"),
    )

    with patch("ops.scenario_c.broker.OPENER") as opener:
        opener.open.side_effect = error

        with pytest.raises(OperationalError) as caught:
            broker.api(path, method="DELETE")

        message = str(caught.value)

        assert "DELETE" in message
        assert path in message
        assert "406" in message
        assert "test diagnostic" in message
