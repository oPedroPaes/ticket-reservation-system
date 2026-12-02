"""Exact deployment identity for local benchmark operations."""

from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path
from typing import Mapping

from ops.scenario_c.config import Target
from ops.scenario_c.environment import command, local_docker

from .guards import GuardError

import json


ROOT = Path(__file__).resolve().parents[3]

PROJECTS = {
    scenario: f"ticket-reservation-scenario-{scenario.lower()}"
    for scenario in ("A", "B", "C")
}

CASCADE_WORKERS = frozenset({"reservation-worker", "payment-worker", "ticket-worker"})


DATA_DESTINATIONS = {
    "postgres": "/var/lib/postgresql/data",
    "redis": "/data",
    "rabbitmq": "/var/lib/rabbitmq",
}


@dataclass(frozen=True)
class DeploymentSpec:
    scenario: str
    project: str
    files: tuple[Path, ...]
    ports: Mapping[str, Mapping[int, int]]
    data_services: tuple[str, ...]

    @property
    def services(self):
        return frozenset(self.ports)

    @property
    def volumes(self):
        return frozenset(
            f"{self.project}_{service}-data"
            for service in self.data_services
        )


def deployment_spec(scenario):
    if scenario == "A":
        return DeploymentSpec(
            scenario,
            PROJECTS[scenario],
            (ROOT / "scenario-a-monolith/docker-compose.yml",),
            {
                "app": {8000: 8000},
                "postgres": {5432: 5433},
            },
            ("postgres",),
        )

    if scenario == "B":
        return DeploymentSpec(
            scenario,
            PROJECTS[scenario],
            (ROOT / "scenario-b-redis/docker-compose.yml",),
            {
                "app": {8000: 8001},
                "postgres": {5432: 5434},
                "redis": {6379: 6380},
            },
            ("postgres", "redis"),
        )

    if scenario == "C":
        target = Target(PROJECTS[scenario], False)

        return DeploymentSpec(
            scenario,
            target.project,
            target.files,
            {
                **target.ports,
                "reservation-worker": {},
                "payment-worker": {},
                "ticket-worker": {},
            },
            ("postgres", "redis", "rabbitmq"),
        )

    raise GuardError("Unsupported benchmark scenario")


def require(condition, message):
    if not condition:
        raise GuardError(message)


def validate_inventory(
    spec,
    records,
    volumes,
    *,
    baseline=None,
    fault_service=None,
    observe_broker_cascade=False,
):
    require(
        not observe_broker_cascade or (
            spec.scenario == "C" and baseline is not None
            and fault_service in ("rabbitmq", None)
        ),
        "Observação de cascata fora da intervenção RabbitMQ",
    )
    require(
        len(records) == len(spec.services),
        "Unexpected container count",
    )

    require(
        len(volumes) == len(spec.volumes),
        "Unexpected volume count",
    )

    require(
        {row["Name"] for row in volumes} == spec.volumes,
        "Unexpected volume set",
    )

    for volume in volumes:
        labels = volume.get("Labels") or {}

        require(
            labels.get("com.docker.compose.project")
            == spec.project,
            "Foreign volume ownership",
        )

        require(
            volume["Name"]
            == f'{spec.project}_{labels.get("com.docker.compose.volume")}',
            "Unexpected volume label",
        )

    current = {}

    for row in records:
        labels = row["Config"]["Labels"]
        service = labels.get("com.docker.compose.service")

        require(
            service in spec.services
            and service not in current,
            "Unknown or duplicate service",
        )

        require(
            labels.get("com.docker.compose.project")
            == spec.project,
            "Wrong Compose project",
        )

        files = labels.get(
            "com.docker.compose.project.config_files", ""
        ).split(",")

        require(
            tuple(Path(file).resolve() for file in files)
            == spec.files,
            "Unexpected Compose files",
        )

        require(
            labels.get(
                "com.docker.compose.oneoff", "False"
            ).lower() == "false",
            "Unexpected one-off container",
        )

        require(
            bool(row.get("Id")),
            "Missing immutable container ID",
        )

        host = row["HostConfig"]

        require(
            host["RestartPolicy"]["Name"] in ("", "no"),
            "Automatic container restart enabled",
        )

        expected_ports = {
            f"{internal}/tcp": [
                {
                    "HostIp": "127.0.0.1",
                    "HostPort": str(external),
                }
            ]
            for internal, external in spec.ports[service].items()
        }

        require(
            (host.get("PortBindings") or {}) == expected_ports,
            "Unexpected port bindings",
        )

        state = row["State"]

        require(
            not state.get("Paused")
            and not state.get("Restarting"),
            "Unexpected container state",
        )

        cascade_worker = observe_broker_cascade and service in CASCADE_WORKERS
        if service != fault_service and not cascade_worker:
            require(
                state["Running"] is True,
                f"Unexpected stopped component: {service}; "
                f"exit_code={state.get('ExitCode')}; "
                f"oom_killed={state.get('OOMKilled')}",
            )

        if state["Running"]:
            actual = row["NetworkSettings"]["Ports"]

            require(
                all(
                    actual.get(port) == binding
                    for port, binding in expected_ports.items()
                ),
                "Actual port binding differs",
            )

        named_mounts = [
            mount for mount in row["Mounts"]
            if mount["Type"] == "volume"
        ]

        if service in spec.data_services:
            require(
                len(named_mounts) == 1,
                "Unexpected data mounts",
            )

            mount = named_mounts[0]

            require(
                mount["Name"]
                == f"{spec.project}_{service}-data"
                and mount["Destination"]
                == DATA_DESTINATIONS[service]
                and mount["RW"] is True,
                "Unexpected data volume",
            )

        else:
            require(
                not named_mounts,
                "Unexpected application volume",
            )

        if baseline is not None:
            previous = baseline[service]

            require(
                row["Id"] == previous["Id"],
                "Container replaced",
            )

            require(
                row["Image"] == previous["Image"]
                and labels == previous["Config"]["Labels"]
                and row["Mounts"] == previous["Mounts"]
                and host == previous["HostConfig"],
                "Container configuration changed",
            )

            if service != fault_service:
                require(
                    state["StartedAt"]
                    == previous["State"]["StartedAt"],
                    "Unexpected component restart",
                )

        current[service] = row

    require(
        set(current) == spec.services,
        "Incomplete service inventory",
    )

    require(
        len({row["Id"] for row in current.values()})
        == len(current),
        "Duplicate container IDs",
    )

    return current


class OperationalIdentity:
    """Read-only authorization boundary.

    Does not start, stop, reset or remove resources.
    """

    def __init__(
        self,
        scenario,
        *,
        execute=command,
        check_local=local_docker,
    ):
        self.spec = deployment_spec(scenario)
        self._execute = execute
        self._check_local = check_local
        self.baseline = None

    def ensure_only_scenario(self):
        self._check_local()

        ids = self._execute(
            "docker", "ps", "-q",
            "--filter", "label=com.docker.compose.project",
        ).splitlines()

        if not ids:
            raise GuardError("No running Compose environment")

        records = json.loads(
            self._execute("docker", "inspect", *ids)
        )

        for row in records:
            labels = row["Config"]["Labels"] or {}
            project = labels.get(
                "com.docker.compose.project", ""
            )

            if project.startswith("ticket-reservation-"):
                require(
                    project == self.spec.project,
                    "Another reservation scenario is active",
                )

            if project.startswith("ticket-scenario-"):
                raise GuardError(
                    "An isolated reservation test is active"
                )

    def inventory(self, *, fault_service=None, observe_broker_cascade=False):
        self._check_local()

        if fault_service is not None:
            require(
                fault_service in self.spec.services,
                "Unknown fault service",
            )

        ids = self._execute(
            "docker", "ps", "-aq", "--filter",
            f"label=com.docker.compose.project={self.spec.project}",
        ).splitlines()

        require(
            len(ids) == len(self.spec.services),
            "Unexpected container count",
        )

        records = json.loads(
            self._execute("docker", "inspect", *ids)
        )

        names = self._execute(
            "docker", "volume", "ls", "-q", "--filter",
            f"label=com.docker.compose.project={self.spec.project}",
        ).splitlines()

        require(
            len(names) == len(self.spec.volumes),
            "Unexpected volume count",
        )

        volumes = json.loads(
            self._execute(
                "docker", "volume", "inspect", *names
            )
        )

        return validate_inventory(
            self.spec,
            records,
            volumes,
            baseline=self.baseline,
            fault_service=fault_service,
            observe_broker_cascade=observe_broker_cascade,
        )

    def capture(self):
        require(
            self.baseline is None,
            "Deployment identity already captured",
        )

        self.ensure_only_scenario()
        current = self.inventory()

        self.baseline = deepcopy(current)

        return deepcopy(current)

    def verify(self, *, fault_service=None, observe_broker_cascade=False):
        require(
            self.baseline is not None,
            "Deployment identity not captured",
        )

        self.ensure_only_scenario()

        return self.inventory(
            fault_service=fault_service,
            observe_broker_cascade=observe_broker_cascade,
        )

    def container_id(self, service, *, fault_service=None):
        require(
            service in self.spec.services,
            "Unknown service",
        )

        current = self.verify(
            fault_service=fault_service
        )

        return current[service]["Id"]
