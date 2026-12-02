"""Concurrent Redis recovery observation and evidence preservation."""

import math
import threading
import time

from dataclasses import asdict
from pathlib import Path

from tests.experiment.manifest import write_json_atomic

from .recovery import observe_recovery
from .redis_recovery import RedisRecoverySampler


class RecoverySession:
    def __init__(
        self,
        scenario,
        event_ids,
        run_dir,
        *,
        sampler_factory=RedisRecoverySampler,
        observer=observe_recovery,
        clock=time.monotonic,
        interval_s=0.5,
        deadline_s=45.0,
    ):
        if scenario not in ("B", "C"):
            raise ValueError("Redis recovery requires B or C")

        self.scenario = scenario
        self.event_ids = tuple(event_ids)
        self.run_dir = Path(run_dir)

        self.sampler_factory = sampler_factory
        self.observer = observer
        self.clock = clock

        self.interval_s = interval_s
        self.deadline_s = deadline_s

        self.thread = None
        self.result = None
        self.error = None

        self.restore_requested_at = None
        self.ready_at = None
        self.measurement_end_at = None
        self.run_id = None

    def set_measurement_end(self, timestamp):
        if self.measurement_end_at is not None:
            raise RuntimeError("Fim da medição já registrado.")

        if self.thread is not None or not math.isfinite(timestamp):
            raise ValueError("Limite de observação inválido.")

        self.measurement_end_at = timestamp

    def on_restore_requested(self, timestamp):
        if self.restore_requested_at is not None:
            raise RuntimeError("restoration already registered")

        if (
            not math.isfinite(timestamp)
            or timestamp > self.clock()
        ):
            raise ValueError("invalid restoration timestamp")

        self.restore_requested_at = timestamp

    def on_redis_ready(self, timestamp, run_id):
        if self.thread is not None:
            raise RuntimeError("recovery observation already started")

        if self.restore_requested_at is None:
            raise RuntimeError("restoration timestamp missing")

        if (
            not math.isfinite(timestamp)
            or timestamp < self.restore_requested_at
            or timestamp > self.clock()
        ):
            raise ValueError("invalid Redis readiness timestamp")

        self.ready_at = timestamp
        self.run_id = run_id

        sampler = self.sampler_factory(
            self.scenario,
            self.event_ids,
            self.run_dir / "redis_recovery_raw.jsonl",
            expected_run_id=run_id,
        )

        def run():
            try:
                self.result = self.observer(
                    sampler,
                    event_ids=self.event_ids,
                    ready_at=self.ready_at,
                    sink=self.run_dir / "redis_recovery.jsonl",
                    interval_s=self.interval_s,
                    deadline_s=self.deadline_s,
                    clock=self.clock,
                    **(
                        {"measurement_end_at": self.measurement_end_at}
                        if self.measurement_end_at is not None
                        else {}
                    ),
                )

            except BaseException as exc:
                self.error = (
                    f"{type(exc).__name__}: {exc}"
                )

        self.thread = threading.Thread(
            target=run,
            name="redis-recovery-observer",
            daemon=False,
        )

        self.thread.start()

    def finish(self, *, timeout=90.0):
        if self.thread is None:
            raise RuntimeError("Redis recovery was not observed")

        self.thread.join(timeout=timeout)

        if self.thread.is_alive():
            raise RuntimeError(
                "Redis recovery observer still running"
            )

        result = (
            asdict(self.result)
            if self.result is not None
            else None
        )

        confirmed = (
            self.result.confirmed_s
            if self.result is not None
            else None
        )

        restart_observed_s = (
            self.ready_at - self.restore_requested_at
        )

        payload = {
            "scenario": self.scenario,
            "clock": "monotonic_seconds",
            "measurement_end_monotonic": self.measurement_end_at,
            "redis_run_id": self.run_id,
            "restore_requested_monotonic":
                self.restore_requested_at,
            "redis_ready_observed_monotonic":
                self.ready_at,
            "restore_to_ready_observed_s":
                restart_observed_s,
            "restore_to_stock_confirmation_s": (
                restart_observed_s + confirmed
                if confirmed is not None
                else None
            ),
            "result": result,
            "error": self.error,
        }

        write_json_atomic(
            self.run_dir / "redis_recovery_result.json",
            payload,
        )

        if self.error is not None:
            raise RuntimeError(self.error)

        if self.result is None:
            raise RuntimeError("missing recovery result")

        return self.result
