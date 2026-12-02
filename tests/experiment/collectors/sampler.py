"""E3c - Amostragem periodica com relogio monotonico + UTC; falha de coleta vira linha com erro (nunca zero)."""

from __future__ import annotations

import csv
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Iterable, Mapping


class PeriodicSampler:
    def __init__(self, name: str, fn: Callable[[], Iterable[Mapping]], path: Path, columns: tuple[str, ...], *,
                 interval_s: float = 1.0, t0: float | None = None,
                 clock: Callable[[], float] = time.monotonic, sleep: Callable[[float], None] = time.sleep):
        if interval_s <= 0:
            raise ValueError("intervalo deve ser positivo")
        self.name, self.fn, self.path, self.interval = name, fn, Path(path), interval_s
        self.columns = ("t_s", "utc") + tuple(columns) + ("error",)
        self.clock, self.sleep = clock, sleep
        self.t0 = clock() if t0 is None else t0
        self.samples = 0
        self.errors = 0
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        if self.path.exists():
            raise FileExistsError(self.path.name)
        self._fh = open(self.path, "w", newline="", encoding="utf-8")
        self._w = csv.DictWriter(self._fh, fieldnames=self.columns, extrasaction="ignore")
        self._w.writeheader()

    def sample_once(self) -> None:
        t = self.clock() - self.t0
        utc = datetime.now(timezone.utc).isoformat()
        try:
            rows = list(self.fn())
            if not rows:
                raise ValueError("Coleta sem registros")
            error = None
        except Exception as exc:                  # coletor nao pode derrubar a rodada
            rows, error = [], f"{type(exc).__name__}: {exc}"
        if error:
            self.errors += 1
            self._w.writerow({"t_s": t, "utc": utc, "error": error})
        for r in rows:
            self._w.writerow({"t_s": t, "utc": utc, **{k: ("" if v is None else v) for k, v in r.items()}})
        self._fh.flush()
        self.samples += 1

    def start(self) -> None:
        if self._thread is not None:
            raise RuntimeError("sampler already started")

        if self._fh.closed or self._stop.is_set():
            raise RuntimeError("sampler already stopped")

        def loop():
            while not self._stop.is_set():
                started = self.clock()
                self.sample_once()
                self.sleep(max(self.interval - (self.clock() - started), 0))
        self._thread = threading.Thread(target=loop, name=f"sampler-{self.name}", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=self.interval * 3 + 5)

            if self._thread.is_alive():
                raise RuntimeError(
                    f"sampler {self.name} did not stop"
                )

        if not self._fh.closed:
            self._fh.close()
