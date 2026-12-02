"""Monitoramento dos recursos utilizados pelo gerador de carga."""

from __future__ import annotations

import os
import time
from dataclasses import dataclass, fields
from pathlib import Path

import psutil

from ..records import CsvSink


@dataclass(frozen=True, slots=True)
class GeneratorSample:
    pid: int
    window_start_s: float
    window_end_s: float
    interval_s: float
    cpu_cores: float
    rss_bytes: int
    active_users: int


class GeneratorSampler:
    """Registra CPU média por intervalo e memória residente do processo."""

    def __init__(
        self,
        path: Path,
        t0: float,
        *,
        clock=time.monotonic,
        cpu_clock=time.process_time,
        process=None,
    ):
        self._clock = clock
        self._cpu_clock = cpu_clock
        self._process = (
            process if process is not None
            else psutil.Process(os.getpid())
        )
        self._t0 = t0
        self._previous_wall = clock()
        self._previous_cpu = cpu_clock()

        self._sink = CsvSink(
            path,
            tuple(field.name for field in fields(GeneratorSample)),
        )

    def sample(self, active_users: int) -> None:
        now = self._clock()
        cpu = self._cpu_clock()

        interval = now - self._previous_wall
        cpu_delta = cpu - self._previous_cpu

        if interval <= 0 or cpu_delta < 0:
            raise ValueError("Relógio de amostragem inválido.")

        if type(active_users) is not int or active_users < 0:
            raise ValueError("Quantidade de usuários inválida.")

        self._sink.write(
            GeneratorSample(
                pid=self._process.pid,
                window_start_s=self._previous_wall - self._t0,
                window_end_s=now - self._t0,
                interval_s=interval,
                cpu_cores=cpu_delta / interval,
                rss_bytes=self._process.memory_info().rss,
                active_users=active_users,
            )
        )

        self._previous_wall = now
        self._previous_cpu = cpu

    def close(self) -> None:
        self._sink.close()
