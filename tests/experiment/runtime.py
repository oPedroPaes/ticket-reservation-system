"""Operational composition of the benchmark instruments."""

import json

from pathlib import Path
from uuid import UUID

from ops.scenario_c.environment import command

from .collectors.lifecycle import CollectorLifecycle
from .collectors.recovery_session import RecoverySession

from .faults.operational_identity import OperationalIdentity
from .faults.operational_probes import OperationalProbes
from .faults.operational_docker import (
    OperationalDocker,
    CONTAINER_FAULTS,
    run_container_fault,
)

from .faults.commercial_wiring import build_commercial_control
from .real_steps import RealSteps
from .runner import PreparationError


def read_event_inventory(path, expected_count):
    payload = json.loads(Path(path).read_text())

    if not isinstance(payload, list):
        raise PreparationError("invalid seeded event inventory")

    if len(payload) != expected_count:
        raise PreparationError("unexpected seeded event count")

    ids = []

    for row in payload:
        if not isinstance(row, dict):
            raise PreparationError("invalid seeded event")

        raw = row.get("event_id", row.get("id"))

        try:
            event_id = str(UUID(str(raw)))
        except ValueError as exc:
            raise PreparationError(
                "invalid seeded event identity"
            ) from exc

        ids.append(event_id)

    if not ids or len(set(ids)) != len(ids):
        raise PreparationError("duplicate or empty event inventory")

    return tuple(ids)


class OperationalRuntime:
    def __init__(
        self,
        cfg,
        router,
        run_dir,
        repo_root,
        *,
        run_id,
        capacity=None,
        price=None,
        rabbit_fetch=None,
        commercial_fault=None,
        duplicate_count=None,
        amqp_channel_factory=None,
        interval_s=1.0,
        identity_factory=OperationalIdentity,
        probes_factory=OperationalProbes,
        collector_factory=CollectorLifecycle,
        recovery_factory=RecoverySession,
        execute=command,
    ):
        self.cfg = cfg
        self.run_dir = Path(run_dir)
        self.scenario = cfg.scenario

        self.identity = identity_factory(self.scenario)
        self.probes = probes_factory(self.identity)

        self.recovery_factory = recovery_factory
        self.commercial_fault = commercial_fault

        if self.commercial_fault is None:
            self.commercial_fault = build_commercial_control(
                self.scenario,
                self.cfg.profile.fault,
                self.run_dir,
                self.identity,
                self.probes,
                duplicate_count=duplicate_count,
                channel_factory=amqp_channel_factory,
            )
        self.execute = execute

        self.recovery = None
        self.docker = None

        self.collectors = collector_factory(
            self.scenario,
            self.identity,
            self.run_dir,
            rabbit_fetch=rabbit_fetch,
            interval_s=interval_s,
        )

        self.steps = RealSteps(
            cfg,
            router,
            self.run_dir,
            repo_root,
            run_id=run_id,
            capacity=capacity,
            price=price,
            check_environment=self.validate_environment,
            check_identity=self.capture_identity,
            check_only_scenario=self.identity.ensure_only_scenario,
            extra_readiness=self.validate_ready,
            collectors_start=self.start_collectors,
            collectors_stop=self.finish_instruments,
            collectors_on_load=self.on_load_started,
            fault_runner=self.inject_fault,
        )

    def validate_environment(self):
        fault = self.cfg.profile.fault

        if (
            fault is not None
            and fault.name not in CONTAINER_FAULTS
            and fault.name != "http_duplicate"
            and self.commercial_fault is None
        ):
            raise PreparationError(
                f"unsupported fault: {fault.name}"
            )

        if (
            self.scenario == "C"
            and self.collectors.rabbit_fetch is None
        ):
            raise PreparationError(
                "RabbitMQ collector not configured"
            )

        self.identity.ensure_only_scenario()

    def capture_identity(self):
        records = self.identity.capture()
        self.probes.proof(records)

    def validate_ready(self):
        # Reset is an explicitly authorized preparation
        # operation and may restart existing components.
        #
        # Do not adopt replacement containers or changed
        # configurations silently.

        from .faults.operational_identity import validate_inventory
        from copy import deepcopy

        previous = self.identity.baseline

        if previous is None:
            raise PreparationError("missing initial identity")

        self.identity.ensure_only_scenario()

        try:
            self.identity.baseline = None

            current = self.identity.inventory()

            for service, row in current.items():
                old = previous[service]

                if (
                    row["Id"] != old["Id"]
                    or row["Image"] != old["Image"]
                    or row["HostConfig"] != old["HostConfig"]
                    or row["Mounts"] != old["Mounts"]
                    or row["Config"]["Labels"]
                    != old["Config"]["Labels"]
                ):
                    raise PreparationError(
                        f"deployment changed during reset: {service}"
                    )

            self.probes.proof(current)

            self.identity.baseline = deepcopy(current)

            self.identity.verify()

        except BaseException:
            self.identity.baseline = previous
            raise

    def on_load_started(self, timestamp):
        self.collectors.on_load_started(timestamp)

        if self.recovery is not None:
            self.recovery.set_measurement_end(
                timestamp + self.steps.plan.measure_end_s
            )

    def start_collectors(self):
        event_ids = read_event_inventory(
            self.run_dir / "events.json",
            self.cfg.profile.events,
        )

        fault = self.cfg.profile.fault

        if fault is not None and fault.name == "redis_restart":
            self.recovery = self.recovery_factory(
                self.scenario,
                event_ids,
                self.run_dir,
            )

        self.docker = OperationalDocker(
            self.identity,
            self.probes,
            execute=self.execute,
            on_redis_ready=(
                self.recovery.on_redis_ready
                if self.recovery is not None
                else None
            ),
            on_restore_requested=(
                self.recovery.on_restore_requested
                if self.recovery is not None
                else None
            ),
        )

        from .manifest import effective_container_resources, write_json_atomic

        records = self.identity.verify()
        write_json_atomic(self.run_dir / "container_resources.json",
                          effective_container_resources(records), overwrite=False)
        self.collectors.start()

    def inject_fault(self, timeline):
        fault = self.cfg.profile.fault

        if fault is None:
            raise PreparationError("fault not configured")

        if fault.name in CONTAINER_FAULTS:
            if self.docker is None:
                raise PreparationError(
                    "operational Docker adapter missing"
                )

            run_container_fault(
                fault,
                timeline,
                self.docker,
            )
            return

        if self.commercial_fault is None:
            raise PreparationError(
                f"unsupported fault: {fault.name}"
            )

        self.commercial_fault(fault, timeline)

    def stop_collectors(self):
        errors = []

        if self.recovery is not None:
            try:
                result = self.recovery.finish()

                if result.state == "inconclusive" and not (
                    result.samples > 0 and result.contention_samples > 0
                    and result.conclusive_samples + result.contention_samples == result.samples
                ):
                    raise RuntimeError(
                        "Redis recovery evidence inconclusive"
                    )

            except Exception as exc:
                errors.append(f"recovery: {exc}")

        try:
            self.collectors.stop()

        except Exception as exc:
            errors.append(f"collectors: {exc}")

        if errors:
            raise RuntimeError("; ".join(errors))


    def finish_instruments(self):
        self.stop_collectors()
        if self.docker is not None:
            self.docker.verify_after_broker()

        self.collectors.validate_measurement_coverage(
            self.steps.plan, fault_profile=self.cfg.profile.fault is not None,
        )
