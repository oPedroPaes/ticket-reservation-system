"""Collector lifecycle and shared monotonic clock alignment."""

import math
import time

from pathlib import Path

from tests.experiment.manifest import write_json_atomic

from .operational import build_collectors


class CollectorLifecycle:
    def __init__(
        self,
        scenario,
        identity,
        run_dir,
        *,
        rabbit_fetch=None,
        interval_s=1.0,
        factory=build_collectors,
        clock=time.monotonic,
    ):
        self.scenario = scenario
        self.identity = identity
        self.run_dir = Path(run_dir)

        self.rabbit_fetch = rabbit_fetch
        self.interval_s = interval_s
        self.factory = factory
        self.clock = clock

        self.group = None
        self.services = set()

        self.collector_t0 = None
        self.load_t0 = None

        self.started = False
        self.stopped = False

    def start(self):
        if self.group is not None or self.stopped:
            raise RuntimeError("collectors already initialized")

        records = self.identity.verify()
        self.services = set(records)

        self.collector_t0 = self.clock()

        self.group = self.factory(
            self.scenario,
            records,
            self.run_dir,
            rabbit_fetch=self.rabbit_fetch,
            interval_s=self.interval_s,
            t0=self.collector_t0,
        )

        self._persist()

        self.group.start()
        self.started = True

    def on_load_started(self, t0):
        if not self.started or self.stopped:
            raise RuntimeError("collectors are not active")

        if self.load_t0 is not None:
            raise RuntimeError("load clock already registered")

        if (
            type(t0) not in (int, float)
            or not math.isfinite(t0)
            or t0 < self.collector_t0
            or t0 > self.clock()
        ):
            raise RuntimeError("invalid load clock")

        self.load_t0 = t0
        self._persist()

    def _persist(self):
        write_json_atomic(
            self.run_dir / "collector_clock.json",
            {
                "clock": "monotonic_seconds",
                "collector_t0_monotonic": self.collector_t0,
                "load_t0_monotonic": self.load_t0,
                "load_offset_from_collector_s": (
                    self.load_t0 - self.collector_t0
                    if self.load_t0 is not None
                    else None
                ),
                "sampling_interval_s": self.interval_s,
            },
        )

    def stop(self):
        if self.stopped:
            return

        if self.group is None:
            self.stopped = True
            return

        error = None

        try:
            self.group.stop()

        except Exception as exc:
            error = exc
            raise

        finally:
            self.stopped = error is None

            write_json_atomic(
                self.run_dir / "collector_diagnostics.json",
                {
                    "started": self.started,
                    "stopped": self.stopped,
                    "load_clock_registered": (
                        self.load_t0 is not None
                    ),
                    "collectors": self.group.diagnostics(),
                    "error": (
                        str(error)
                        if error is not None
                        else None
                    ),
                },
            )


    def validate_minimum_coverage(self):
        if not self.started or not self.stopped:
            raise RuntimeError(
                "Collector lifecycle incomplete"
            )

        if self.load_t0 is None:
            raise RuntimeError(
                "Collector load clock missing"
            )

        diagnostics = self.group.diagnostics()

        expected = {"docker", "host", "postgres"}

        if self.scenario == "C":
            expected.add("rabbitmq")

        if set(diagnostics) != expected:
            raise RuntimeError(
                "Required collector inventory incomplete"
            )

        missing = []

        for name, row in diagnostics.items():
            samples = row.get("samples")
            errors = row.get("errors")

            if (
                type(samples) is not int
                or type(errors) is not int
                or errors < 0
                or samples <= errors
            ):
                missing.append(name)

        if missing:
            raise RuntimeError(
                "No successful collector samples: "
                + ", ".join(sorted(missing))
            )


    def validate_measurement_coverage(self, plan, *, fault_profile=False):
        from .coverage import measurement_coverage
        from ops.scenario_c.broker import QUEUES

        self.validate_minimum_coverage()
        offset = self.load_t0 - self.collector_t0
        lower = offset + plan.warmup_end_s
        upper = offset + plan.measure_end_s
        databases = ({"reservation_db", "payment_db", "ticket_db"}
                     if self.scenario == "C" else {"ticket"})
        definitions = {
            "docker": ("service", self.services, ("cpu_cores", "mem_used_bytes"), 8),
            "host": (None, {"host"}, ("load1", "mem_available_bytes", "swap_free_bytes"), 5),
            "postgres": ("database", databases, ("connections", "active", "lock_waiting", "idle_in_tx"), 5),
        }
        if self.scenario == "C":
            definitions["rabbitmq"] = ("queue", set(QUEUES), ("ready", "unacked", "total"), 5)
        report = {}
        failures = []
        for name, (dimension, expected, fields, gap_limit) in definitions.items():
            row = measurement_coverage(self.run_dir / f"{name}_stats.csv", lower, upper,
                                       dimension, expected, fields)
            row["provisional_gap_limit_s"] = gap_limit
            row["gap_limit_exceeded"] = row["max_gap_s"] > gap_limit
            report[name] = row
            # Uma dependência desligada pode causar lacunas esperadas. Preservar
            # os dados, sem interpretar ausência como zero ou invalidar só por isso.
            if row["complete_samples"] < 2 or (row["gap_limit_exceeded"] and not fault_profile):
                failures.append(name)
        write_json_atomic(self.run_dir / "collector_coverage.json", {
            "measurement_start_s": lower, "measurement_end_s": upper,
            "fault_profile": fault_profile, "collectors": report, "failures": failures,
        })
        if failures:
            raise RuntimeError("Cobertura de medição insuficiente: " + ", ".join(failures))
