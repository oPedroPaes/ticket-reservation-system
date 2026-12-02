import pytest

from tests.experiment import classification as cl
from tests.experiment.flow import FlowSettings, HttpResult, PurchaseFlow
from tests.experiment.routing import load_router
from tests.experiment.workload import Operation
from tests.unit.experiment.test_routing import T

RID = "a9b4ad80-90d4-46bb-bbe8-a04bcfbe9ba8"


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t

    def sleep(self, s):
        self.t += s


class Fake:
    """Transporte falso: script por nome de requisicao; cada chamada gasta `cost` s."""
    def __init__(self, clk, script, cost=0.01):
        self.clk, self.script, self.cost, self.calls = clk, script, cost, []

    def request(self, method, url, *, name, json=None, headers=None, timeout):
        self.calls.append((name, url, timeout, headers))
        self.clk.t += self.cost
        item = self.script[name]
        r = item.pop(0) if len(item) > 1 else item[0]
        return r


def op(q=2, sampled=True):
    return Operation(7, "run2026-7", "ev1", 0, q, False, sampled)


def make(script, scenario="C", **kw):
    clk = Clock()
    reqs = []
    flow = PurchaseFlow(load_router(T, scenario), Fake(clk, script, kw.pop("cost", 0.01)),
                        FlowSettings(100, 90, 10, "run"), on_request=reqs.append,
                        clock=clk, sleep=clk.sleep)
    return flow, reqs, clk


def ok(status, body, headers=None):
    return HttpResult(status, body, headers or {})


PEND = {"reservation_id": RID, "status": "PENDING_PAYMENT", "quantity": 2, "event_id": "ev1"}
CONF = {**PEND, "status": "CONFIRMED"}


def tickets(q, *, reservation_id=RID, event_id="ev1"):
    return [
        {"id": f"00000000-0000-4000-8000-{i:012d}",
         "reservation_id": reservation_id, "event_id": event_id,
         "sequence_number": i}
        for i in range(1, q + 1)
    ]


def test_async_c_confirmed_with_polling_and_tickets():
    flow, reqs, clk = make({
        "purchase": [ok(202, PEND)],
        "poll_reservation": [ok(200, PEND), ok(200, PEND), ok(200, CONF)],
        "poll_tickets": [ok(200, tickets(1)), ok(200, tickets(2))],
    })
    r = flow.run_purchase(op(), "measure")
    assert r.outcome_class == cl.CONFIRMED and r.polling_count == 3 and r.ticket_queries == 2
    assert r.http_status == 202 and r.e2e_latency_ms > r.http_latency_ms and not r.censored
    names = [x.name for x in reqs]
    assert names.count("purchase") == 1 and names.count("poll_reservation") == 3 and "e2e" not in " ".join(names)
    assert r.replay is False and r.attempt_id == "7.0"


def test_sync_ab_terminal_no_polling():
    flow, reqs, _ = make({"purchase": [ok(201, CONF)], "poll_tickets": [ok(200, tickets(2))]}, scenario="A")
    r = flow.run_purchase(op(), "measure")
    assert r.outcome_class == cl.CONFIRMED and r.polling_count == 0 and r.ticket_queries == 1
    assert [x.name for x in reqs] == ["purchase", "poll_tickets"]


def test_ab_cancelled_is_201_and_class_cancelled_with_reason():
    canc = {**PEND, "status": "CANCELLED", "cancel_reason": "PAYMENT_REJECTED"}
    flow, reqs, _ = make({"purchase": [ok(201, canc)]}, scenario="B")
    r = flow.run_purchase(op(), "measure")
    assert (r.outcome_class, r.reason, r.http_status) == (cl.CANCELLED, "PAYMENT_REJECTED", 201)
    assert r.ticket_queries == 0


def test_unsampled_confirmed_skips_tickets():
    flow, reqs, _ = make({"purchase": [ok(201, CONF)]}, scenario="A")
    r = flow.run_purchase(op(sampled=False), "measure")
    assert r.outcome_class == cl.CONFIRMED and r.ticket_queries == 0


def test_e2e_timeout_has_no_latency_and_is_censored():
    flow, reqs, clk = make({"purchase": [ok(202, PEND)], "poll_reservation": [ok(200, PEND)]})
    r = flow.run_purchase(op(), "measure")
    assert r.outcome_class == cl.E2E_TIMEOUT and r.e2e_latency_ms is None and r.censored
    assert r.http_latency_ms is not None
    assert clk.t - 1000 >= 90                      # prazo unico de 90 s contado da resposta aceita


def test_tickets_never_complete_is_timeout():
    flow, _, _ = make({"purchase": [ok(201, CONF)], "poll_tickets": [ok(200, tickets(1))]}, scenario="A")
    r = flow.run_purchase(op(), "measure")
    assert r.outcome_class == cl.E2E_TIMEOUT and r.reason == "TICKETS_INCOMPLETE" and r.e2e_latency_ms is None


def test_too_many_tickets_is_anomaly():
    flow, _, _ = make({"purchase": [ok(201, CONF)], "poll_tickets": [ok(200, [{}, {}, {}])]}, scenario="A")
    assert flow.run_purchase(op(), "measure").outcome_class == cl.ANOMALY


def test_poll_errors_are_separate_from_purchase_result():
    flow, _, _ = make({"purchase": [ok(202, PEND)],
                       "poll_reservation": [ok(503, {}), HttpResult(None, None, {}, "timeout"), ok(200, CANCELLED := {**PEND, "status": "CANCELLED", "cancel_reason": "EXPIRED"})]})
    r = flow.run_purchase(op(), "measure")
    assert r.outcome_class == cl.CANCELLED and r.poll_errors == 2 and r.polling_count == 3


@pytest.mark.parametrize("res,cls,reason", [
    (ok(409, {"error": {"code": "OUT_OF_STOCK"}}), cl.OUT_OF_STOCK, "OUT_OF_STOCK"),
    (ok(503, {"error": {"code": "SERVICE_UNAVAILABLE", "reason": "LOCK_TIMEOUT"}}), cl.UNAVAILABLE, "LOCK_TIMEOUT"),
    (HttpResult(None, None, {}, "ReadTimeout"), cl.ERROR, "TRANSPORT_OR_TIMEOUT"),
    (ok(200, CONF, {"Idempotent-Replayed": "true"}), cl.REPLAY, None),
])
def test_non_accepted_never_polls(res, cls, reason):
    flow, reqs, _ = make({"purchase": [res]})
    r = flow.run_purchase(op(), "measure")
    assert (r.outcome_class, r.reason) == (cls, reason) and r.polling_count == 0
    assert [x.name for x in reqs] == ["purchase"]
    assert r.replay == (cls == cl.REPLAY)


def test_request_shape_and_idempotency_header_and_timeouts():
    flow, _, _ = make({"purchase": [ok(201, {**PEND, "status": "CANCELLED", "cancel_reason": "PAYMENT_ERROR"})]}, scenario="A")
    flow.run_purchase(op(), "warmup")
    name, url, timeout, headers = flow.t.calls[0]
    assert url == "http://127.0.0.1:8000/api/purchases" and headers == {"Idempotency-Key": "run2026-7"}
    assert timeout == 10


def test_global_deadline_caps_e2e():
    flow, _, clk = make({"purchase": [ok(202, PEND)], "poll_reservation": [ok(200, PEND)]})
    r = flow.run_purchase(op(), "measure", deadline_abs=clk.t + 5)
    assert r.outcome_class == cl.E2E_TIMEOUT and clk.t - 1000 < 10


def test_duplicate_attempt_has_distinct_id():
    flow, _, _ = make({"purchase": [ok(200, CONF, {"Idempotent-Replayed": "true"})]})
    r = flow.run_purchase(op(), "measure", attempt_kind="duplicate", attempt_index=1)
    assert r.attempt_id == "7.1" and r.attempt_kind == "duplicate" and r.outcome_class == cl.REPLAY


def test_ab_only_endpoints_unreachable_from_flow():
    flow, _, _ = make({})
    with pytest.raises(Exception):
        flow._call("POST", "payments", "x", op=None, attempt_id=None, phase="measure", timeout=1)


@pytest.mark.parametrize("body", [
    {"status": "PENDING_PAYMENT", "event_id": "ev1", "quantity": 2},
    {**PEND, "quantity": 1},
    {**PEND, "event_id": "wrong"},
])
def test_invalid_purchase_identity_is_anomaly(body):
    flow, reqs, _ = make({"purchase": [ok(202, body)]})
    assert flow.run_purchase(op(), "measure").outcome_class == cl.ANOMALY
    assert len(reqs) == 1


@pytest.mark.parametrize("body", [
    [{}, {}],
    [tickets(2)[0]] * 2,
    tickets(2, event_id="wrong"),
    tickets(2, reservation_id="wrong"),
    [tickets(2)[0], {**tickets(2)[1], "sequence_number": 1}],
])
def test_invalid_ticket_identity_is_anomaly(body):
    flow, _, _ = make({"purchase": [ok(201, CONF)], "poll_tickets": [ok(200, body)]}, scenario="A")
    r = flow.run_purchase(op(), "measure")
    assert r.outcome_class == cl.ANOMALY
    assert r.reason == "INVALID_TICKET_IDENTITIES"
    assert r.e2e_latency_ms is None


def test_poll_cannot_confirm_another_reservation():
    flow, _, _ = make({"purchase": [ok(202, PEND)], "poll_reservation": [ok(200, {**CONF, "reservation_id": "00000000-0000-4000-8000-000000000001"})]})
    r = flow.run_purchase(op(), "measure")
    assert r.outcome_class == cl.ANOMALY
    assert r.reason == "INVALID_RESERVATION_POLL"


@pytest.mark.parametrize("scenario,script,deadline", [
    ("A", {"purchase": [ok(201, CONF)]}, 0.005),
    ("C", {"purchase": [ok(202, PEND)], "poll_reservation": [ok(200, CONF)]}, 0.115),
    ("A", {"purchase": [ok(201, CONF)], "poll_tickets": [ok(200, tickets(2))]}, 0.015),
])
def test_response_after_deadline_never_confirms(scenario, script, deadline):
    flow, _, clk = make(script, scenario=scenario)
    r = flow.run_purchase(op(), "measure", deadline_abs=clk.t + deadline)
    assert r.outcome_class == cl.E2E_TIMEOUT and r.censored
    assert r.e2e_latency_ms is None
