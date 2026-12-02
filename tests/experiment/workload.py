"""E2a - Workload deterministico: (LOAD_SEED, n) -> operacao logica.

A operacao depende SOMENTE de (seed, n, perfil, lista de eventos), nunca do
cenario nem do usuario virtual (CTC 11.2; D-01). O indice n e global e
monotonico: aquecimento e medicao nunca reutilizam chave (D-01/D-02).
"""

from __future__ import annotations

import hashlib
import itertools
import json
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator, Sequence

from .config import ConfigError, LoadProfile

KEY_MIN, KEY_MAX = 8, 64
_U64 = float(1 << 64)


@dataclass(frozen=True, slots=True)
class Operation:
    n: int
    idempotency_key: str
    event_id: str
    event_index: int
    quantity: int
    duplicate_candidate: bool   # sorteio determinístico; so vale dentro da janela de duplicatas
    e2e_sampled: bool           # confirmada tera ingressos consultados (E2E_SAMPLE_RATE)


def idempotency_key(seed: int, n: int) -> str:
    if n < 0:
        raise ValueError("n deve ser >= 0")
    key = f"run{seed}-{n}"
    if not KEY_MIN <= len(key) <= KEY_MAX:
        raise ValueError(f"Idempotency-Key fora de {KEY_MIN}-{KEY_MAX} caracteres: {key!r}")
    return key


def _digest(seed: int, n: int) -> bytes:
    return hashlib.sha256(f"workload:{seed}:{n}".encode()).digest()


def make_operation(
    seed: int,
    n: int,
    *,
    event_ids: Sequence[str],
    quantity_min: int,
    quantity_max: int,
    duplicate_rate: float = 0.0,
    e2e_sample_rate: float = 1.0,
) -> Operation:
    if not event_ids:
        raise ValueError("lista de eventos vazia")
    if not 1 <= quantity_min <= quantity_max:
        raise ValueError("faixa de quantidade invalida")
    d = _digest(seed, n)
    event_index = int.from_bytes(d[0:8], "big") % len(event_ids)
    quantity = quantity_min + int.from_bytes(d[8:16], "big") % (quantity_max - quantity_min + 1)
    dup = int.from_bytes(d[16:24], "big") / _U64 < duplicate_rate
    sampled = int.from_bytes(d[24:32], "big") / _U64 < e2e_sample_rate
    return Operation(n, idempotency_key(seed, n), event_ids[event_index], event_index,
                     quantity, dup, sampled)


def load_events(path: Path, *, expected_count: int | None = None) -> list[dict]:
    """Le events.json gerado por ops.seed_data (lista ordenada de {id,capacity,price})."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    if isinstance(data, dict) and "events" in data:
        data = data["events"]
    if not isinstance(data, list) or not data:
        raise ConfigError("events.json deve conter uma lista nao vazia")
    ids = []
    for item in data:
        if not isinstance(item, dict) or not all(k in item for k in ("id", "capacity", "price")):
            raise ConfigError("evento sem id/capacity/price")
        ids.append(item["id"])
    if len(set(ids)) != len(ids):
        raise ConfigError("ids de evento duplicados")
    if expected_count is not None and len(data) != expected_count:
        raise ConfigError(f"esperados {expected_count} eventos, encontrados {len(data)}")
    return data


class IndexAllocator:
    """Aloca n = 0, 1, 2, ... sem repeticao entre usuarios virtuais (um processo, D-02).

    next() sobre itertools.count e atomico sob GIL/gevent. Para varios processos
    use partition(k, total): cada processo recebe n = k, k+total, k+2*total...
    """

    def __init__(self, start: int = 0, step: int = 1):
        if start < 0 or step < 1:
            raise ValueError("start >= 0 e step >= 1")
        self._it = itertools.count(start, step)
        self._lock = threading.Lock()  # custo desprezivel; protege uso por threads

    def next(self) -> int:
        with self._lock:
            return next(self._it)

    @classmethod
    def partition(cls, worker: int, total: int) -> "IndexAllocator":
        if not 0 <= worker < total:
            raise ValueError("worker fora de [0, total)")
        return cls(worker, total)


class WorkloadGenerator:
    def __init__(self, seed: int, profile: LoadProfile, events: Sequence[dict],
                 e2e_sample_rate: float, allocator: IndexAllocator | None = None):
        if len(events) != profile.events:
            raise ConfigError(f"perfil exige {profile.events} evento(s), events.json tem {len(events)}")
        self.seed = seed
        self.profile = profile
        self._ids = [e["id"] for e in events]
        self._rate = e2e_sample_rate
        self._alloc = allocator or IndexAllocator()
        dup = profile.fault.duplicate_rate if profile.fault and profile.fault.name == "http_duplicate" else 0.0
        self._dup_rate = dup or 0.0

    def at(self, n: int) -> Operation:
        return make_operation(
            self.seed, n, event_ids=self._ids, quantity_min=self.profile.quantity_min,
            quantity_max=self.profile.quantity_max, duplicate_rate=self._dup_rate,
            e2e_sample_rate=self._rate,
        )

    def next_operation(self) -> Operation:
        return self.at(self._alloc.next())

    def sequence(self, count: int) -> Iterator[Operation]:
        for n in range(count):
            yield self.at(n)

    def should_issue_catalog_query(self, n: int) -> bool:
        r = self.profile.catalog_ratio
        return r > 0 and n % r == 0
