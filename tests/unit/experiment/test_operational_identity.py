from copy import deepcopy

import pytest

from tests.experiment.faults.guards import GuardError

from tests.experiment.faults.operational_identity import (
    DATA_DESTINATIONS,
    deployment_spec,
    validate_inventory,
)


def fixture(scenario="B"):
    spec = deployment_spec(scenario)

    records = []

    for service in sorted(spec.services):
        ports = {
            f"{internal}/tcp": [
                {
                    "HostIp": "127.0.0.1",
                    "HostPort": str(external),
                }
            ]
            for internal, external in spec.ports[service].items()
        }

        mounts = []

        if service in spec.data_services:
            mounts.append({
                "Type": "volume",
                "Name": f"{spec.project}_{service}-data",
                "Destination": DATA_DESTINATIONS[service],
                "RW": True,
            })

        records.append({
            "Id": f"id-{service}",
            "Image": f"image-{service}",
            "Config": {
                "Labels": {
                    "com.docker.compose.project": spec.project,
                    "com.docker.compose.service": service,
                    "com.docker.compose.project.config_files":
                        ",".join(map(str, spec.files)),
                    "com.docker.compose.oneoff": "False",
                },
            },
            "HostConfig": {
                "RestartPolicy": {"Name": "no"},
                "PortBindings": ports,
            },
            "NetworkSettings": {"Ports": deepcopy(ports)},
            "Mounts": mounts,
            "State": {
                "Running": True,
                "StartedAt": "original",
            },
        })

    volumes = [
        {
            "Name": f"{spec.project}_{service}-data",
            "Labels": {
                "com.docker.compose.project": spec.project,
                "com.docker.compose.volume": f"{service}-data",
            },
        }
        for service in spec.data_services
    ]

    return spec, records, volumes


@pytest.mark.parametrize("scenario", ["A", "B", "C"])
def test_exact_deployment(scenario):
    spec, records, volumes = fixture(scenario)

    assert set(
        validate_inventory(spec, records, volumes)
    ) == spec.services


def test_unknown_scenario():
    with pytest.raises(GuardError):
        deployment_spec("D")


@pytest.mark.parametrize(
    "change",
    [
        lambda row: row.update(Id=""),
        lambda row: row["Config"]["Labels"].update({
            "com.docker.compose.project": "foreign",
        }),
        lambda row: row["Config"]["Labels"].update({
            "com.docker.compose.project.config_files":
                "/tmp/compose.yml",
        }),
        lambda row: row["Config"]["Labels"].update({
            "com.docker.compose.oneoff": "True",
        }),
        lambda row: row["HostConfig"].update({
            "RestartPolicy": {"Name": "always"},
        }),
        lambda row: row["HostConfig"].update({
            "PortBindings": {},
        }),
        lambda row: row["State"].update(Paused=True),
        lambda row: row["State"].update(Restarting=True),
    ],
)
def test_invalid_container_rejected(change):
    spec, records, volumes = fixture()
    change(records[0])

    with pytest.raises(GuardError):
        validate_inventory(spec, records, volumes)


def test_foreign_volume_rejected():
    spec, records, volumes = fixture()

    volumes[0]["Labels"][
        "com.docker.compose.project"
    ] = "foreign"

    with pytest.raises(GuardError):
        validate_inventory(spec, records, volumes)


def test_missing_volume_rejected():
    spec, records, volumes = fixture()

    with pytest.raises(GuardError):
        validate_inventory(spec, records, volumes[:-1])


def test_foreign_mount_rejected():
    spec, records, volumes = fixture()

    postgres = next(
        row for row in records
        if row["Id"] == "id-postgres"
    )

    postgres["Mounts"][0]["Name"] = "foreign_postgres-data"

    with pytest.raises(GuardError):
        validate_inventory(spec, records, volumes)


def test_replaced_container_rejected_during_fault():
    spec, records, volumes = fixture()

    baseline = deepcopy(
        validate_inventory(spec, records, volumes)
    )

    records[0]["Id"] = "replacement"

    with pytest.raises(GuardError, match="replaced"):
        validate_inventory(
            spec, records, volumes,
            baseline=baseline,
            fault_service="app",
        )


def test_only_selected_component_may_stop():
    spec, records, volumes = fixture()

    baseline = deepcopy(
        validate_inventory(spec, records, volumes)
    )

    app = next(
        row for row in records
        if row["Id"] == "id-app"
    )

    app["State"]["Running"] = False

    validate_inventory(
        spec, records, volumes,
        baseline=baseline,
        fault_service="app",
    )

    with pytest.raises(GuardError, match="stopped"):
        validate_inventory(
            spec, records, volumes,
            baseline=baseline,
            fault_service="postgres",
        )


def test_non_target_restart_rejected():
    spec, records, volumes = fixture()

    baseline = deepcopy(
        validate_inventory(spec, records, volumes)
    )

    records[0]["State"]["StartedAt"] = "restarted"

    with pytest.raises(GuardError, match="restart"):
        validate_inventory(
            spec, records, volumes,
            baseline=baseline,
            fault_service="redis",
        )


def test_missing_actual_port_rejected():
    spec, records, volumes = fixture()

    records[0]["NetworkSettings"]["Ports"] = {}

    with pytest.raises(GuardError, match="Actual port"):
        validate_inventory(spec, records, volumes)
