"""Guarded component failures for isolated Scenario C tests."""

import json
import time
from contextlib import contextmanager
from copy import deepcopy
from uuid import uuid4

from ops.scenario_c.config import (
    APPLICATIONS,
    INFRA,
    target,
)
from ops.scenario_c.environment import require

from tests.scenario_c_preparation import (
    require_isolated_target,
)


SERVICES = APPLICATIONS + INFRA


def guarded_inventory(stack, baseline, service):
    """Validate deployment ownership even during an outage."""

    require(
        target() == stack.target,
        "Fault target changed",
    )

    require(
        stack.project == stack.target.project
        and stack.target.isolated,
        "Fault target is not isolated",
    )

    ids, volumes = stack.require_own_resources()

    require(
        len(ids) == len(SERVICES),
        "Unexpected container count during fault",
    )

    require(
        set(volumes) == {
            f"{stack.project}_{name}-data"
            for name in INFRA
        },
        "Unexpected fault environment volumes",
    )

    records = json.loads(
        stack.docker("inspect", *ids)
    )

    current = {}

    for row in records:
        labels = row["Config"]["Labels"]

        name = labels.get(
            "com.docker.compose.service"
        )

        require(
            name in SERVICES and name not in current,
            "Unexpected or duplicated service",
        )

        previous = baseline[name]

        require(
            row["Id"] == previous["Id"],
            f"Container replaced: {name}",
        )

        require(
            labels == previous["Config"]["Labels"]
            and row["Image"] == previous["Image"]
            and row["Mounts"] == previous["Mounts"]
            and row["HostConfig"]["PortBindings"]
            == previous["HostConfig"]["PortBindings"],
            f"Container configuration changed: {name}",
        )

        require(
            row["HostConfig"]["RestartPolicy"]["Name"]
            in ("no", ""),
            f"Automatic restart enabled: {name}",
        )

        state = row["State"]

        require(
            not state.get("Paused", False)
            and not state.get("Restarting", False),
            f"Unexpected container state: {name}",
        )

        if name != service:
            require(
                state["StartedAt"]
                == previous["State"]["StartedAt"],
                f"Unexpected service restart: {name}",
            )

        current[name] = row

    require(
        set(current) == set(SERVICES),
        "Incomplete fault environment",
    )

    return current


def wait_component_started(
    stack,
    baseline,
    service,
    *,
    timeout=90,
):
    """Wait for the original container and its Docker health."""

    deadline = time.monotonic() + timeout

    while True:
        current = guarded_inventory(
            stack, baseline, service
        )

        state = current[service]["State"]

        health = state.get("Health")

        if state["Running"] and (
            health is None
            or health["Status"] == "healthy"
        ):
            return current

        require(
            time.monotonic() < deadline,
            f"Component readiness deadline exceeded: {service}",
        )

        time.sleep(0.5)


def restore_component(
    stack,
    baseline,
    service,
    report,
    *,
    revisions,
    redis_id,
):
    """Restore only the original, explicitly selected container."""

    report["restore_requested_at"] = time.monotonic()

    current = guarded_inventory(
        stack, baseline, service
    )

    cid = baseline[service]["Id"]

    if not current[service]["State"]["Running"]:
        stack.docker("start", cid)

    current = wait_component_started(
        stack, baseline, service
    )

    report["component_started_observed_at"] = (
        time.monotonic()
    )

    require(
        all(
            row["State"]["Running"]
            for row in current.values()
        ),
        "Other components stopped during fault",
    )

    if report["down_observed_at"] is not None:
        require(
            current[service]["State"]["StartedAt"]
            != baseline[service]["State"]["StartedAt"],
            "Component restart was not observed",
        )

    # Refresh performs the original C9 preflight and
    # the C10 application/broker readiness checks.
    stack.refresh()

    guarded_inventory(
        stack, baseline, service
    )

    stack.env.check_identity()

    require(
        stack.env.revisions == revisions,
        "Database revisions changed during fault",
    )

    if service != "redis":
        require(
            stack.env.redis_id == redis_id,
            "Unexpected Redis identity change",
        )
    elif report["down_observed_at"] is not None:
        require(
            stack.env.redis_id != redis_id,
            "Redis restart was not observed",
        )

    report["redis_id_after"] = stack.env.redis_id
    report["ready_observed_at"] = time.monotonic()


@contextmanager
def component_outage(stack, service, *, mode="stop"):
    """Inject one outage, restore it, and preserve diagnostics."""

    require(
        service in SERVICES,
        f"Unsupported fault service: {service}",
    )

    require(
        mode in ("stop", "kill"),
        f"Unsupported fault mode: {mode}",
    )

    require(
        not getattr(stack, "fault_active", False),
        "Nested component outages are not supported",
    )

    require(
        not getattr(stack, "fault_recovery_failed", False),
        "Previous fault recovery failed",
    )

    stack.quiescent_identity = None

    require_isolated_target(stack)

    stack.env.preflight(stack.broker)

    baseline = deepcopy(stack.env.containers)

    revisions = deepcopy(stack.env.revisions)
    redis_id = stack.env.redis_id

    current = guarded_inventory(
        stack, baseline, service
    )

    require(
        all(
            row["State"]["Running"]
            for row in current.values()
        ),
        "Environment is not running before fault",
    )

    cid = baseline[service]["Id"]

    destination = stack.evidence / "faults"
    destination.mkdir(parents=True, exist_ok=True)

    output = destination / (
        f"{service}-{mode}-{uuid4().hex}.json"
    )

    report = {
        "project": stack.project,
        "service": service,
        "mode": mode,
        "container_id": cid,
        "clock": "monotonic_seconds",
        "injection_requested_at": None,
        "down_observed_at": None,
        "restore_requested_at": None,
        "component_started_observed_at": None,
        "ready_observed_at": None,
        "redis_id_before": redis_id,
        "redis_id_after": None,
        "test_error": None,
        "recovery_error": None,
        "outage_confirmed": False,
        "recovered": False,
    }

    stack.fault_active = True

    try:
        report["injection_requested_at"] = (
            time.monotonic()
        )

        if mode == "kill":
            stack.docker(
                "kill", "--signal", "SIGKILL", cid
            )
        else:
            stack.docker(
                "stop", "--time", "30", cid
            )

        current = guarded_inventory(
            stack, baseline, service
        )

        require(
            not current[service]["State"]["Running"],
            "Component did not stop",
        )

        report["down_observed_at"] = time.monotonic()
        report["outage_confirmed"] = True

        yield report

    except BaseException as exc:
        report["test_error"] = (
            f"{type(exc).__name__}: {exc}"
        )
        raise

    finally:
        try:
            restore_component(
                stack,
                baseline,
                service,
                report,
                revisions=revisions,
                redis_id=redis_id,
            )

            report["recovered"] = True

        except BaseException as exc:
            stack.fault_recovery_failed = True

            report["recovery_error"] = (
                f"{type(exc).__name__}: {exc}"
            )

            raise

        finally:
            stack.fault_active = False
            stack.quiescent_identity = None

            down = report["down_observed_at"]
            restore = report["restore_requested_at"]
            ready = report["ready_observed_at"]

            report["controlled_outage_seconds"] = (
                restore - down
                if down is not None
                and restore is not None
                else None
            )

            report["restoration_seconds"] = (
                ready - restore
                if ready is not None
                and restore is not None
                else None
            )

            output.write_text(
                json.dumps(
                    report,
                    indent=2,
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )

            print(
                f"[C11 FAULT] {json.dumps(report)}",
                flush=True,
            )
