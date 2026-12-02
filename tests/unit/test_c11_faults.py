import json
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from ops.scenario_c.config import (
    PROJECT,
    INFRA,
    Target,
)
from ops.scenario_c.operational_lock import OperationalError

from tests.scenario_c_faults import (
    SERVICES,
    component_outage,
)
from tests.scenario_c_stack import CStack


@pytest.fixture
def simulated_stack(monkeypatch, tmp_path):
    project = PROJECT + "-ops-c10-" + "a" * 16

    destination = Target(project, True)

    monkeypatch.setenv(
        "TCC_OPS_C_PROJECT",
        project,
    )

    records = {
        name: {
            "Id": f"id-{name}",
            "Image": f"image-{name}",
            "Config": {
                "Labels": {
                    "com.docker.compose.project": project,
                    "com.docker.compose.service": name,
                },
            },
            "Mounts": [],
            "HostConfig": {
                "PortBindings": {},
                "RestartPolicy": {"Name": "no"},
            },
            "State": {
                "Running": True,
                "StartedAt": "original",
                "Paused": False,
                "Restarting": False,
            },
        }
        for name in SERVICES
    }

    env = Mock()

    env.containers = deepcopy(records)
    env.revisions = {"reservation": (("head",),)}
    env.redis_id = "redis-original"

    stack = SimpleNamespace(
        project=project,
        target=destination,
        env=env,
        broker=Mock(),
        evidence=tmp_path,
        quiescent_identity={"old": "identity"},
        fault_active=False,
        fault_recovery_failed=False,
    )

    stack.require_own_resources = Mock(
        return_value=(
            [row["Id"] for row in records.values()],
            [
                f"{project}_{name}-data"
                for name in INFRA
            ],
        )
    )

    def docker(*args):
        command = args[0]

        if command == "inspect":
            return json.dumps(
                list(records.values())
            )

        name = next(
            name
            for name, row in records.items()
            if row["Id"] == args[-1]
        )

        state = records[name]["State"]

        if command in ("stop", "kill"):
            state["Running"] = False
        elif command == "start":
            state["Running"] = True
            state["StartedAt"] = "restarted"

        return records[name]["Id"]

    stack.docker = Mock(side_effect=docker)

    def refresh():
        env.containers = deepcopy(records)

        if (
            records["redis"]["State"]["StartedAt"]
            == "restarted"
        ):
            env.redis_id = "redis-restarted"

    stack.refresh = Mock(side_effect=refresh)

    return stack, records


@pytest.mark.parametrize(
    "service,mode",
    [
        ("redis", "kill"),
        ("postgres", "stop"),
        ("rabbitmq", "stop"),
        ("payment-worker", "kill"),
    ],
)
def test_component_outage(
    simulated_stack, service, mode
):
    stack, records = simulated_stack

    with component_outage(
        stack, service, mode=mode
    ) as fault:
        assert stack.fault_active is True
        assert not records[service]["State"]["Running"]
        assert fault["outage_confirmed"] is True
        assert fault["ready_observed_at"] is None

    assert records[service]["State"]["Running"]
    assert stack.fault_active is False
    assert stack.quiescent_identity is None
    assert fault["recovered"] is True

    assert (
        fault["injection_requested_at"]
        <= fault["down_observed_at"]
        <= fault["restore_requested_at"]
        <= fault["component_started_observed_at"]
        <= fault["ready_observed_at"]
    )

    stack.refresh.assert_called_once()

    files = list(
        (stack.evidence / "faults").glob("*.json")
    )

    assert len(files) == 1

    stored = json.loads(
        files[0].read_text(encoding="utf-8")
    )

    assert stored == fault


def test_restores_after_assertion_failure(
    simulated_stack,
):
    stack, records = simulated_stack

    with pytest.raises(
        AssertionError, match="test failed"
    ):
        with component_outage(
            stack, "redis"
        ) as fault:
            raise AssertionError("test failed")

    assert records["redis"]["State"]["Running"]
    assert fault["recovered"] is True
    assert fault["test_error"] is not None


def test_normal_target_rejected(
    simulated_stack, monkeypatch
):
    stack, _ = simulated_stack

    monkeypatch.setenv(
        "TCC_OPS_C_PROJECT", PROJECT
    )

    with pytest.raises(OperationalError):
        with component_outage(stack, "redis"):
            pytest.fail("Unsafe fault executed")

    stack.docker.assert_not_called()


def test_unknown_service_rejected(simulated_stack):
    stack, _ = simulated_stack

    with pytest.raises(
        OperationalError,
        match="Unsupported fault service",
    ):
        with component_outage(stack, "unknown"):
            pytest.fail("Unsafe fault executed")

    stack.docker.assert_not_called()


def test_unexpected_restart_policy(simulated_stack):
    stack, records = simulated_stack

    records["redis"]["HostConfig"][
        "RestartPolicy"
    ]["Name"] = "always"

    with pytest.raises(
        OperationalError,
        match="Automatic restart enabled",
    ):
        with component_outage(stack, "redis"):
            pytest.fail("Unsafe fault executed")

    assert not any(
        call.args[0] in ("stop", "kill")
        for call in stack.docker.call_args_list
    )


def test_replaced_container_not_started(
    simulated_stack,
):
    stack, records = simulated_stack

    with pytest.raises(
        OperationalError,
        match="Container replaced",
    ):
        with component_outage(
            stack, "redis"
        ) as fault:
            records["redis"]["Id"] = "replacement"

    assert fault["recovered"] is False
    assert fault["recovery_error"] is not None
    assert stack.fault_recovery_failed is True

    assert not any(
        call.args[0] == "start"
        for call in stack.docker.call_args_list
    )


def test_unexpected_other_restart(
    simulated_stack,
):
    stack, records = simulated_stack

    with pytest.raises(
        OperationalError,
        match="Unexpected service restart",
    ):
        with component_outage(stack, "redis"):
            records["postgres"]["State"][
                "StartedAt"
            ] = "unexpected"

    assert stack.fault_recovery_failed is True


def test_nested_outage_rejected(simulated_stack):
    stack, _ = simulated_stack

    with component_outage(stack, "redis"):
        with pytest.raises(
            OperationalError,
            match="Nested component outages",
        ):
            with component_outage(
                stack, "postgres"
            ):
                pytest.fail("Nested fault executed")

    assert stack.fault_recovery_failed is False


def test_recovery_failure_blocks_preparation(
    simulated_stack,
):
    stack, _ = simulated_stack

    stack.refresh.side_effect = RuntimeError(
        "readiness failed"
    )

    with pytest.raises(
        RuntimeError,
        match="readiness failed",
    ):
        with component_outage(stack, "redis"):
            pass

    assert stack.fault_recovery_failed is True

    with pytest.raises(
        RuntimeError,
        match="Cannot reuse environment",
    ):
        CStack.prepare(stack, seeded=True)


def test_active_fault_blocks_preparation(
    simulated_stack,
):
    stack, _ = simulated_stack

    with component_outage(stack, "redis"):
        with pytest.raises(
            RuntimeError,
            match="Cannot prepare during",
        ):
            CStack.prepare(stack, seeded=True)



@pytest.mark.parametrize(
    "flag",
    ["fault_active", "fault_recovery_failed"],
)
@pytest.mark.parametrize(
    "operation",
    ["configure_profile", "reset", "worker_paused"],
)
def test_fault_blocks_administrative_operations(
    simulated_stack,
    flag,
    operation,
):
    stack, _ = simulated_stack

    setattr(stack, flag, True)

    message = (
        "during an active fault"
        if flag == "fault_active"
        else "after failed recovery"
    )

    with pytest.raises(RuntimeError, match=message):
        if operation == "configure_profile":
            CStack.configure_profile(
                stack, {"ttl_seconds": 5}
            )

        elif operation == "reset":
            CStack.reset(stack)

        else:
            with CStack.worker_paused(stack, "payment"):
                pytest.fail("Unsafe operation executed")

    stack.docker.assert_not_called()
    stack.env.check_identity.assert_not_called()
    stack.refresh.assert_not_called()
