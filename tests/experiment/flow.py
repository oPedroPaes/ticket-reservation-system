"""E2c - Fluxo de compra instrumentado, independente de Locust e de asyncio.

O transporte e injetado (`transport`): no Locust, um adaptador sobre o cliente
HTTP do proprio Locust (gevent); nos testes, um fake. Medidas de duracao usam
relogio monotonico; timestamps UTC so para correlacao. Polling NAO e compra nova.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Callable, Mapping, Protocol

from . import classification as cl
from .records import PurchaseRecord, RequestRecord
from .routing import Router
from .workload import Operation


@dataclass(slots=True)
class HttpResult:
    status: int | None            # None = erro de transporte/timeout
    body: Any
    headers: Mapping[str, str]
    error: str | None = None


class Transport(Protocol):
    def request(self, method: str, url: str, *, name: str, json: Any = None,
                headers: Mapping[str, str] | None = None, timeout: float) -> HttpResult: ...


def utc_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


@dataclass(slots=True)
class FlowSettings:
    poll_interval_ms: int
    poll_timeout_s: float
    client_timeout_s: float
    run_id: str


class PurchaseFlow:
    def __init__(self, router: Router, transport: Transport, settings: FlowSettings, *,
                 on_request: Callable[[RequestRecord], None] = lambda r: None,
                 clock: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep,
                 t0: float | None = None):
        self.router, self.t, self.s = router, transport, settings
        self._on_request, self._clock, self._sleep = on_request, clock, sleep
        self._t0 = clock() if t0 is None else t0
        self._seq = 0

    # ---- utilidades ------------------------------------------------------
    def _next_seq(self) -> int:
        self._seq += 1
        return self._seq

    def _call(self, method: str, endpoint: str, name: str, *, op: Operation | None, attempt_id: str | None,
              phase: str, timeout: float, json: Any = None, headers: Mapping[str, str] | None = None,
              **params: str) -> tuple[HttpResult, float]:
        url = self.router.comparative_url(endpoint, **params)
        start_utc, start = utc_iso(), self._clock()
        res = self.t.request(method, url, name=name, json=json, headers=headers, timeout=timeout)
        latency = (self._clock() - start) * 1000.0
        self._on_request(RequestRecord(
            self.s.run_id, self._next_seq(), name, method, start_utc, (start - self._t0) * 1000.0,
            latency, res.status, res.error, op.n if op else None, attempt_id, phase))
        return res, latency

    def catalog_query(self, phase: str) -> HttpResult:
        res, _ = self._call("GET", "events", "catalog", op=None, attempt_id=None, phase=phase,
                            timeout=self.s.client_timeout_s)
        return res

    # ---- fluxo principal ---------------------------------------------------
    def run_purchase(self, op: Operation, phase: str, *, attempt_kind: str = "original",
                     attempt_index: int = 0, deadline_abs: float | None = None) -> PurchaseRecord:
        """Executa uma tentativa. `deadline_abs` (monotonico) limita todo o fim a fim, alem do prazo de 90 s."""
        attempt_id = f"{op.n}.{attempt_index}"
        start_utc, start = utc_iso(), self._clock()
        rec = PurchaseRecord(
            run_id=self.s.run_id, operation_index=op.n, attempt_id=attempt_id, attempt_kind=attempt_kind,
            idempotency_key=op.idempotency_key, event_id=op.event_id, quantity=op.quantity, phase=phase,
            start_utc=start_utc, start_offset_ms=(start - self._t0) * 1000.0, http_status=None,
            http_latency_ms=None, e2e_latency_ms=None, outcome_class=cl.ERROR, reason=None,
            reservation_id=None, replay=False, polling_count=0, ticket_queries=0, end_utc=None,
            censored=False, completed_in_drain=False)

        res, http_ms = self._call(
            "POST", "purchases", "purchase", op=op, attempt_id=attempt_id, phase=phase,
            timeout=self.s.client_timeout_s,
            json={"event_id": op.event_id, "quantity": op.quantity},
            headers={"Idempotency-Key": op.idempotency_key})
        rec.http_status, rec.http_latency_ms = res.status, http_ms
        http = cl.classify_purchase_response(res.status, res.body, res.headers,
                                             scenario=self.router.scenario,
                                             transport_error=res.status is None)
        if http.cls in (cl.ACCEPTED, cl.REPLAY) and not self._matches_operation(res.body, op):
            http = cl.HttpClass(cl.ANOMALY, "RESERVATION_PAYLOAD_MISMATCH")
        rec.reason, rec.error_code = http.reason, http.error_code
        if http.cls != cl.ACCEPTED:
            rec.outcome_class = http.cls
            rec.replay = http.cls == cl.REPLAY
            if isinstance(res.body, Mapping):
                rec.reservation_id = res.body.get("reservation_id")
            rec.end_utc = utc_iso()
            return rec

        # Prazo unico de POLL_TIMEOUT_S contado da resposta inicial aceita (CTC 12.1)
        accepted_at = self._clock()
        deadline = accepted_at + self.s.poll_timeout_s
        if deadline_abs is not None:
            deadline = min(deadline, deadline_abs)
        reservation: Mapping[str, Any] = res.body
        rec.reservation_id = reservation.get("reservation_id")
        if self._clock() > deadline:
            return self._timeout(rec, "DRAIN_DEADLINE_EXCEEDED")

        while reservation.get("status") not in cl.TERMINAL_STATUSES:
            remaining = deadline - self._clock()
            if remaining <= 0:
                return self._timeout(rec, "RESERVATION_NOT_TERMINAL")
            self._sleep(min(self.s.poll_interval_ms / 1000.0, remaining))
            remaining = deadline - self._clock()
            if remaining <= 0:
                return self._timeout(rec, "RESERVATION_NOT_TERMINAL")
            pr, _ = self._call("GET", "reservation", "poll_reservation", op=op, attempt_id=attempt_id,
                               phase=phase, timeout=min(self.s.client_timeout_s, remaining),
                               reservation_id=rec.reservation_id)
            rec.polling_count += 1
            if self._clock() > deadline:
                return self._timeout(rec, "RESERVATION_NOT_TERMINAL")
            if pr.status == 200 and isinstance(pr.body, Mapping):
                if (not cl.valid_reservation(pr.body)
                        or not self._matches_operation(pr.body, op)
                        or pr.body["reservation_id"] != rec.reservation_id):
                    return self._anomaly(rec, "INVALID_RESERVATION_POLL")
                reservation = pr.body
            else:
                rec.poll_errors += 1      # erro de polling nao e resultado da compra

        tickets_ok = True
        if reservation["status"] == "CONFIRMED" and op.e2e_sampled:
            tickets_ok = False
            while True:
                remaining = deadline - self._clock()
                if remaining <= 0:
                    break
                tr, _ = self._call("GET", "tickets", "poll_tickets", op=op, attempt_id=attempt_id,
                                   phase=phase, timeout=min(self.s.client_timeout_s, remaining),
                                   reservation_id=rec.reservation_id)
                rec.ticket_queries += 1
                if self._clock() > deadline:
                    return self._timeout(rec, "TICKETS_INCOMPLETE")
                if tr.status == 200 and isinstance(tr.body, list):
                    if len(tr.body) > op.quantity:
                        return self._anomaly(rec, "MORE_TICKETS_THAN_QUANTITY")
                    if not self._valid_tickets(tr.body, rec.reservation_id, op):
                        return self._anomaly(rec, "INVALID_TICKET_IDENTITIES")
                    if len(tr.body) == op.quantity:
                        tickets_ok = True
                        break
                else:
                    rec.poll_errors += 1
                self._sleep(min(self.s.poll_interval_ms / 1000.0, max(deadline - self._clock(), 0)))
        final = cl.final_class_from_reservation(reservation, tickets_ok=tickets_ok)
        if final.cls == cl.E2E_TIMEOUT:
            return self._timeout(rec, final.reason or "TICKETS_INCOMPLETE")
        rec.outcome_class, rec.reason = final.cls, final.reason
        rec.e2e_latency_ms = (self._clock() - start) * 1000.0
        rec.end_utc = utc_iso()
        return rec

    @staticmethod
    def _matches_operation(body: Mapping[str, Any], op: Operation) -> bool:
        return (body.get("event_id") == op.event_id
                and type(body.get("quantity")) is int
                and body["quantity"] == op.quantity)

    @staticmethod
    def _valid_tickets(tickets: list, reservation_id: str, op: Operation) -> bool:
        ids, sequences = set(), set()
        for ticket in tickets:
            if not isinstance(ticket, Mapping):
                return False
            ident = ticket.get("id")
            sequence = ticket.get("sequence_number")
            if (not cl.valid_uuid(ident) or ident in ids
                    or ticket.get("reservation_id") != reservation_id
                    or ticket.get("event_id") != op.event_id
                    or type(sequence) is not int
                    or not 1 <= sequence <= op.quantity or sequence in sequences):
                return False
            ids.add(ident)
            sequences.add(sequence)
        return True

    @staticmethod
    def _anomaly(rec: PurchaseRecord, reason: str) -> PurchaseRecord:
        rec.outcome_class, rec.reason = cl.ANOMALY, reason
        rec.end_utc = utc_iso()
        return rec

    def _timeout(self, rec: PurchaseRecord, reason: str) -> PurchaseRecord:
        """E2E_TIMEOUT: sem latencia (nunca imputar 90 s); marcada como censurada."""
        rec.outcome_class, rec.reason = cl.E2E_TIMEOUT, reason
        rec.e2e_latency_ms = None
        rec.censored = True
        rec.end_utc = utc_iso()
        return rec
