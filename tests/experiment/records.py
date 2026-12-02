"""E2b - Registros brutos (purchases.csv e requests.csv). Um registro por tentativa."""

from __future__ import annotations

import csv
import threading
from dataclasses import asdict, dataclass, fields
from pathlib import Path
from typing import IO

PHASES = ("ramp", "warmup", "measure", "drain")


@dataclass(slots=True)
class PurchaseRecord:
    run_id: str
    operation_index: int
    attempt_id: str                  # {n}.0 original, {n}.1.. duplicatas
    attempt_kind: str                # original | duplicate
    idempotency_key: str
    event_id: str
    quantity: int
    phase: str                       # fase de INICIO da compra (coorte)
    start_utc: str
    start_offset_ms: float           # relogio monotonico desde o inicio da carga
    http_status: int | None
    http_latency_ms: float | None
    e2e_latency_ms: float | None     # None se nao concluida (nunca imputar 90 s)
    outcome_class: str
    reason: str | None
    reservation_id: str | None
    replay: bool
    polling_count: int
    ticket_queries: int
    end_utc: str | None
    censored: bool                   # operacao aberta ao fim do prazo de drenagem
    completed_in_drain: bool
    error_code: str | None = None
    poll_errors: int = 0


@dataclass(slots=True)
class RequestRecord:
    run_id: str
    seq: int
    name: str                        # purchase | catalog | poll_reservation | poll_tickets
    method: str
    start_utc: str
    start_offset_ms: float
    latency_ms: float | None
    http_status: int | None
    error: str | None
    operation_index: int | None
    attempt_id: str | None
    phase: str


PURCHASE_COLUMNS = tuple(f.name for f in fields(PurchaseRecord))
REQUEST_COLUMNS = tuple(f.name for f in fields(RequestRecord))


class CsvSink:
    """Escrita incremental e thread-safe; nunca sobrescreve arquivo existente."""

    def __init__(self, path: Path, columns: tuple[str, ...]):
        self.path = Path(path)
        if self.path.exists():
            raise FileExistsError(f"{self.path.name} ja existe")
        self._cols = columns
        self._fh: IO[str] = open(self.path, "w", newline="", encoding="utf-8")
        self._w = csv.DictWriter(self._fh, fieldnames=columns)
        self._w.writeheader()
        self._lock = threading.Lock()
        self.rows = 0

    def write(self, record) -> None:
        row = asdict(record)
        extra = set(row) - set(self._cols)
        if extra:
            raise ValueError(f"campos fora do esquema: {sorted(extra)}")
        with self._lock:
            self._w.writerow({k: ("" if v is None else v) for k, v in row.items()})
            self._fh.flush()
            self.rows += 1

    def close(self) -> None:
        with self._lock:
            if not self._fh.closed:
                self._fh.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


def read_purchases(path: Path) -> list[dict]:
    """Le purchases.csv convertendo tipos; vazio vira None (nao zero)."""
    ints = {"operation_index", "http_status", "polling_count", "ticket_queries", "poll_errors"}
    floats = {"start_offset_ms", "http_latency_ms", "e2e_latency_ms"}
    bools = {"replay", "censored", "completed_in_drain"}
    out = []
    with open(path, newline="", encoding="utf-8") as fh:
        for row in csv.DictReader(fh):
            rec = {}
            for k, v in row.items():
                if v == "":
                    rec[k] = None
                elif k in ints:
                    rec[k] = int(v)
                elif k in floats:
                    rec[k] = float(v)
                elif k in bools:
                    rec[k] = v == "True"
                else:
                    rec[k] = v
            out.append(rec)
    return out
