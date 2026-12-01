"""Destructive C9 acceptance: explicit opt-in, isolated Compose project only."""
import asyncio
import json
import os
import subprocess
import sys
import time
from decimal import Decimal
from uuid import UUID, uuid4

import pytest

from ops.scenario_c.config import target

pytestmark = pytest.mark.skipif(os.environ.get("TCC_OPS_C_ACCEPTANCE") != "1", reason="Explicit isolated C9 acceptance required")


def test_c9_isolated_administration(tmp_path):
    import aio_pika
    import httpx
    from ops.scenario_c.broker import Broker, QUEUES
    from ops.scenario_c.environment import Environment, command
    from ops.scenario_c.operational_lock import OperationalError
    from ops.seed_data import build_events, seed_data
    from shared.idempotency.reservation_id import generate_reservation_id
    from shared.payment.simulator import PaymentConfig, PaymentOutcome, plan_payment
    from shared.postgres.stock_coordination import STOCK_LOCK_NAMESPACE
    from shared.redis.keys import available_key

    destination = target()
    assert destination.isolated, "Refusing destructive integration on development project"
    env = Environment(destination)
    broker = Broker(env)
    env.preflight(broker)
    ports = destination.ports
    base = f"http://127.0.0.1:{ports['reservation-http'][8000]}"
    payment_base = f"http://127.0.0.1:{ports['payment-http'][8000]}"
    ticket_base = f"http://127.0.0.1:{ports['ticket-http'][8000]}"
    manifest = tmp_path / "events.json"
    reports = tmp_path / "reports"
    reports.mkdir()
    params = {"events": 2, "capacity": 100, "price": Decimal("10.00")}
    print("C9 evidence directory:", tmp_path, flush=True)

    def cli(module, *args, expected=0, override=None):
        result = subprocess.run([sys.executable, "-m", f"ops.{module}", "--scenario", "C", *map(str, args)],
                                env=override or os.environ.copy(), capture_output=True, text=True, timeout=420)
        print(f"{module}: exit={result.returncode}", flush=True)
        assert result.returncode == expected, (result.stdout, result.stderr)
        return result

    def do_reset():
        cli("reset_environment")

    def do_seed(*, expected=0, output=manifest):
        cli("seed_data", "--events", 2, "--capacity", 100, "--price", "10.00", "--output", output, expected=expected)

    def verify(label, expected):
        output = reports / f"{label}.json"
        result = cli("verify_invariants", "--output", output, expected=expected)
        report = json.loads(output.read_text())
        print(label, "status=", report["stabilization_diagnostics"]["status"], "violations=", [v["code"] for v in report["violations"]], flush=True)
        assert json.loads(result.stdout) == report
        return report

    def stop(*names):
        env.check_identity()
        command("docker", "stop", *(env.containers[n]["Id"] for n in names), timeout=90)

    def start(*names):
        env.check_identity()
        command("docker", "start", *(env.containers[n]["Id"] for n in names), timeout=90)

    def eventually(predicate, timeout=90):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(0.2)
        raise AssertionError("Condition did not converge")

    wrong = {**os.environ, "TCC_OPS_C_PROJECT": "ticket-reservation-scenario-a"}
    cli("reset_environment", expected=1, override=wrong)
    cli("verify_invariants", expected=2, override=wrong)
    print("C9 wrong target rejected", flush=True)
    do_reset()
    assert verify("empty", 0)["counts"]["reservations"] == 0
    do_seed()
    assert json.loads(manifest.read_text()) == build_events(**params)
    original_manifest = manifest.read_bytes()
    seeded = verify("seeded", 0)
    assert seeded["counts"]["events"] == 2 and seeded["drift"] == 0
    ids = [UUID(e["id"]) for e in json.loads(original_manifest)]

    # CT-18: actual lock contention in the coordinated passive diagnostic.
    with env.database("reservation") as conn:
        with conn.transaction():
            conn.execute("SELECT pg_advisory_xact_lock(%s, hashtext(%s))", (STOCK_LOCK_NAMESPACE, str(ids[0])))
            report = verify("busy_lock", 2)
            assert report["drift"] is None
    print("C9 CT-18 busy observation rejected", flush=True)

    # A second seed must refuse the dirty environment and preserve the old file.
    do_seed(expected=1)
    assert manifest.read_bytes() == original_manifest
    verify("incomplete_marker", 2)
    do_reset()
    do_seed()
    assert manifest.read_bytes() == original_manifest
    print("C9 deterministic reseed passed", flush=True)

    with httpx.Client(timeout=10) as client:
        run = uuid4().hex[:12]
        reservations = []
        for label, outcome in (("approved", PaymentOutcome.APPROVED), ("rejected", PaymentOutcome.REJECTED)):
            for i in range(10000):
                key = f"c9-{run}-{label}-{i}"
                rid = str(generate_reservation_id(key))
                if plan_payment(UUID(rid), PaymentConfig()).outcome == outcome:
                    break
            else:
                raise AssertionError("Deterministic key unavailable")
            response = client.post(base + "/api/purchases", headers={"Idempotency-Key": key}, json={"event_id": str(ids[0]), "quantity": 2})
            assert response.status_code == 202, response.text
            reservations.append((rid, "CONFIRMED" if label == "approved" else "CANCELLED"))
        for rid, status in reservations:
            def settled():
                r = client.get(base + f"/api/reservations/{rid}")
                p = client.get(payment_base + f"/api/reservations/{rid}/payment")
                t = client.get(ticket_base + f"/api/reservations/{rid}/tickets")
                return (r.status_code == p.status_code == t.status_code == 200 and r.json()["status"] == status
                        and p.json()["status"] == ("APPROVED" if status == "CONFIRMED" else "REJECTED")
                        and len(t.json()) == (2 if status == "CONFIRMED" else 0))
            eventually(settled)
        report = verify("commercial", 0)
        assert report["counts"]["reservations"] == 2 and report["counts"]["tickets"] == 2

        # Freeze the reconciler so the passive verifier cannot be confused with a repair.
        stop("reservation-worker")
        keys = [available_key(eid) for eid in ids]
        original = [env.exec("redis", "redis-cli", "--raw", "GET", key) for key in keys]
        assert list(map(int, original)) == [98, 100]
        # One positive and one negative drift (within capacity for the first event).
        changed = [str(int(original[0]) + 2), str(int(original[1]) - 2)]
        for key, value in zip(keys, changed):
            assert env.exec("redis", "redis-cli", "SET", key, value) == "OK"
        drift = verify("drift", 1)
        assert drift["drift"] == 4
        assert drift["redis_diagnostics"]["drift_positive"] == drift["redis_diagnostics"]["drift_negative"] == 2
        assert [env.exec("redis", "redis-cli", "--raw", "GET", key) for key in keys] == changed
        assert env.exec("redis", "redis-cli", "DEL", keys[0]) == "1"
        assert verify("missing_redis", 2)["drift"] is None
        for key, value in zip(keys, original):
            assert env.exec("redis", "redis-cli", "SET", key, value) == "OK"
        start("reservation-worker")
        eventually(broker.ready)

        # Cross-database orphan records are valid local rows but invalid globally.
        rid = uuid4()
        with env.database("payment") as conn:
            conn.execute("INSERT INTO payments(id,reservation_id,amount,status,processed_at) VALUES (%s,%s,10.00,'REJECTED',clock_timestamp())", (uuid4(), rid))
        with env.database("ticket") as conn:
            conn.execute("INSERT INTO tickets(id,reservation_id,event_id,sequence_number,validation_code,status,created_at) VALUES (%s,%s,%s,1,%s,'ISSUED',clock_timestamp())", (uuid4(), rid, ids[0], "Z" * 16))
        orphan = verify("orphans", 1)
        assert {"PAYMENT_RESERVATION_NOT_FOUND", "TICKET_RESERVATION_NOT_FOUND"} <= {v["code"] for v in orphan["violations"]}
        # Local SQL conservation violation without changing capacity.
        stop("reservation-worker")
        with env.database("reservation") as conn:
            conn.execute("UPDATE events SET available_quantity=available_quantity-1 WHERE id=%s", (ids[0],))
        bad = verify("sql_conservation", 1)
        assert "STOCK_CONSERVATION" in {v["code"] for v in bad["violations"]}
        with env.database("reservation") as conn:
            conn.execute("UPDATE events SET available_quantity=available_quantity+1 WHERE id=%s", (ids[0],))

        # No worker can publish/consume, so the purchase must stay in Outbox.
        stop("payment-worker", "ticket-worker")
        response = client.post(base + "/api/purchases", headers={"Idempotency-Key": f"c9-{run}-backlog"}, json={"event_id": str(ids[1]), "quantity": 1})
        assert response.status_code == 202, response.text
        backlog = verify("outbox_backlog", 1)
        assert backlog["messaging_diagnostics"]["outbox_pending"] >= 1

    async def fill_queues(names):
        conn = await aio_pika.connect(f"amqp://ops_user:ops_local@127.0.0.1:{ports['rabbitmq'][5672]}/scenario-c")
        async with conn:
            channel = await conn.channel(publisher_confirms=True)
            for name in sorted(names):
                result = await channel.default_exchange.publish(aio_pika.Message(body=b"c9 isolated synthetic message", delivery_mode=aio_pika.DeliveryMode.PERSISTENT), routing_key=name, mandatory=True)
                assert result is not None

    # Fill DLQ/unroutable and all main/retry queues. No consumer is running.
    asyncio.run(fill_queues({q for q in QUEUES if ".retry." not in q}))
    # Wait for stable broker counters for the diagnostic (short retries may already return).
    eventually(lambda: broker.diagnostics(broker.snapshot())["dlq_messages"] == 3)
    queued = verify("broker_backlog", 1)
    assert queued["dlq_messages"] == 3 and queued["unroutable_messages"] == 1
    assert queued["messaging_diagnostics"]["active_messages"] >= 3
    # Refill 30s retries immediately before reset, including retained TTL work.
    asyncio.run(fill_queues({q for q in QUEUES if ".retry." in q}))
    do_reset()
    after = verify("after_backlog_reset", 0)
    assert all(v == 0 for v in after["counts"].values())
    assert after["messaging_diagnostics"]["active_messages"] == after["dlq_messages"] == after["unroutable_messages"] == 0
    # A full max-TTL window checks for late delivery after applications resume.
    time.sleep(35)
    verify("no_late_retry_return", 0)
    print("C9 CT-16 backlog/TTL reset passed", flush=True)

    # Real partial seed: SQL commits, then Redis initialization fails deliberately.
    failure_manifest = tmp_path / "failed-seed.json"
    from unittest.mock import patch
    with patch("ops.seed_data.initialize_redis_events", side_effect=RuntimeError("C9 injected Redis seed failure")):
        with pytest.raises(OperationalError):
            seed_data("C", output=failure_manifest, **params)
    assert not failure_manifest.exists()
    env.check_identity()
    assert not any(env.containers[n]["State"]["Running"] for n in env.containers if n.endswith(("-http", "-worker")))
    verify("partial_seed", 2)
    do_reset()
    verify("recovered", 0)
    print("C9 isolated administrative acceptance PASSED", flush=True)
