import pytest

from tests.experiment.records import (
    PURCHASE_COLUMNS, CsvSink, PurchaseRecord, RequestRecord, REQUEST_COLUMNS, read_purchases,
)


def rec(**kw):
    base = dict(run_id="r", operation_index=1, attempt_id="1.0", attempt_kind="original",
                idempotency_key="run2026-1", event_id="e", quantity=2, phase="measure",
                start_utc="2026-12-01T00:00:00.000Z", start_offset_ms=10.5, http_status=202,
                http_latency_ms=12.0, e2e_latency_ms=None, outcome_class="E2E_TIMEOUT",
                reason=None, reservation_id="x", replay=False, polling_count=3, ticket_queries=0,
                end_utc=None, censored=True, completed_in_drain=False)
    base.update(kw)
    return PurchaseRecord(**base)


def test_roundtrip_keeps_none_not_zero(tmp_path):
    p = tmp_path / "purchases.csv"
    with CsvSink(p, PURCHASE_COLUMNS) as s:
        s.write(rec())
        s.write(rec(operation_index=2, e2e_latency_ms=0.0, censored=False, http_status=None,
                    http_latency_ms=None))
    rows = read_purchases(p)
    assert rows[0]["e2e_latency_ms"] is None and rows[1]["e2e_latency_ms"] == 0.0
    assert rows[1]["http_status"] is None and rows[0]["censored"] is True
    assert rows[0]["quantity"] == "2" or rows[0]["quantity"] == 2


def test_no_overwrite_and_schema(tmp_path):
    p = tmp_path / "a.csv"
    CsvSink(p, PURCHASE_COLUMNS).close()
    with pytest.raises(FileExistsError):
        CsvSink(p, PURCHASE_COLUMNS)
    with CsvSink(tmp_path / "b.csv", REQUEST_COLUMNS) as s:
        with pytest.raises(ValueError):
            s.write(rec())
        s.write(RequestRecord("r", 1, "poll_reservation", "GET", "t", 1.0, 2.0, 200, None, 1, "1.0", "measure"))
        assert s.rows == 1
