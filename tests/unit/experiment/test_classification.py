import pytest

from tests.experiment import classification as c


def err(code, reason=None):
    e = {"code": code, "message": "m"}
    if reason:
        e["reason"] = reason
    return {"error": e, "request_id": "r"}


@pytest.mark.parametrize("status,body,headers,cls,reason", [
    (201, {"status": "CONFIRMED"}, {}, c.ACCEPTED, None),
    (201, {"status": "CANCELLED"}, {}, c.ACCEPTED, None),          # compra recusada em A/B e 201
    (202, {"status": "PENDING_PAYMENT"}, {}, c.ACCEPTED, None),
    (201, {}, {}, c.ANOMALY, "HTTP_201_BAD_BODY"),
    (200, {"status": "PENDING_PAYMENT"}, {"Idempotent-Replayed": "true"}, c.REPLAY, None),
    (200, {"status": "CONFIRMED"}, {"idempotent-replayed": "True"}, c.REPLAY, None),
    (200, {"status": "CONFIRMED"}, {}, c.ANOMALY, "HTTP_200_WITHOUT_REPLAY_HEADER"),
    (409, err("OUT_OF_STOCK"), {}, c.OUT_OF_STOCK, "OUT_OF_STOCK"),
    (409, err("REQUEST_IN_PROGRESS"), {}, c.REQUEST_IN_PROGRESS, "REQUEST_IN_PROGRESS"),
    (409, err("IDEMPOTENCY_KEY_REUSED"), {}, c.ANOMALY, "IDEMPOTENCY_KEY_REUSED"),
    (422, err("VALIDATION_ERROR"), {}, c.VALIDATION_ERROR, "VALIDATION_ERROR"),
    (503, err("SERVICE_UNAVAILABLE", "REDIS_UNAVAILABLE"), {}, c.UNAVAILABLE, "REDIS_UNAVAILABLE"),
    (503, {}, {}, c.UNAVAILABLE, "UNSPECIFIED"),
    (500, err("INTERNAL_ERROR"), {}, c.ERROR, "HTTP_500"),
    (502, None, {}, c.ERROR, "HTTP_502"),
    (404, err("EVENT_NOT_FOUND"), {}, c.ANOMALY, "EVENT_NOT_FOUND"),
    (418, None, {}, c.ANOMALY, "HTTP_418"),
])
def test_http_classes(status, body, headers, cls, reason):
    if "status" in (body or {}):
        body = {**body, "reservation_id": "a9b4ad80-90d4-46bb-bbe8-a04bcfbe9ba8"}
    r = c.classify_purchase_response(status, body, headers, scenario="C" if status == 202 else "A")
    assert (r.cls, r.reason) == (cls, reason)


def test_transport_error_and_timeout_are_errors():
    assert c.classify_purchase_response(None, None, scenario="A").cls == c.ERROR
    assert c.classify_purchase_response(200, {}, scenario="A", transport_error=True).cls == c.ERROR


def test_out_of_stock_is_not_technical_error():
    assert not c.is_technical_error(c.OUT_OF_STOCK)
    assert not c.is_technical_error(c.E2E_TIMEOUT)
    assert not c.is_technical_error(c.CANCELLED)
    assert c.is_technical_error(c.UNAVAILABLE) and c.is_technical_error(c.ERROR)
    assert not c.is_new_purchase(c.REPLAY) and c.is_new_purchase(c.CONFIRMED)


def test_final_class():
    assert c.final_class_from_reservation({"status": "CONFIRMED"}, tickets_ok=True).cls == c.CONFIRMED
    assert c.final_class_from_reservation({"status": "CONFIRMED"}, tickets_ok=False).cls == c.E2E_TIMEOUT
    r = c.final_class_from_reservation({"status": "CANCELLED", "cancel_reason": "PAYMENT_ERROR"}, tickets_ok=False)
    assert (r.cls, r.reason) == (c.CANCELLED, "PAYMENT_ERROR")
    assert c.final_class_from_reservation({"status": "WEIRD"}, tickets_ok=True).cls == c.ANOMALY


@pytest.mark.parametrize("scenario,status,state", [
    ("A", 201, "PENDING_PAYMENT"),
    ("B", 202, "PENDING_PAYMENT"),
    ("C", 201, "CONFIRMED"),
    ("C", 202, "CONFIRMED"),
])
def test_wrong_scenario_status_is_anomaly(scenario, status, state):
    r = c.classify_purchase_response(status, {"status": state, "reservation_id": "a9b4ad80-90d4-46bb-bbe8-a04bcfbe9ba8"}, scenario=scenario)
    assert r.cls == c.ANOMALY
