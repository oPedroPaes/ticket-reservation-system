import json
import os
import subprocess
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest

import ops.seed_data as seed_module
import ops.verify_invariants as verifier

from ops.reset_environment import RESET_SQL
from tests.client.scenario_client import ScenarioClient


ROOT = Path(__file__).resolve().parents[1]

TEST_API = "http://127.0.0.1:18000"
TEST_DB_PORT = 15433

NORMAL_PROFILE = {
    "ttl_seconds": 60,
    "grace_seconds": 10,
    "interval_seconds": 5,
}

SHORT_PROFILE = {
    "ttl_seconds": 5,
    "grace_seconds": 1,
    "interval_seconds": 1,
}


class TestEnvironment:
    def __init__(self):
        self.token = uuid4().hex

        self.project = (
            f"ticket-scenario-a-test-{self.token}"
        )

        self.command = [
            "docker",
            "compose",
            "-p",
            self.project,
            "-f",
            str(
                ROOT
                / "scenario-a-monolith"
                / "docker-compose.yml"
            ),
            "-f",
            str(
                ROOT
                / "tests"
                / "config"
                / "scenario-a.test.compose.yml"
            ),
        ]

        self.profile = NORMAL_PROFILE.copy()

    def run(self, *args, timeout=180):
        env = os.environ.copy()

        env.update({
            "TEST_RESERVATION_TTL": str(
                self.profile["ttl_seconds"]
            ),
            "TEST_EXPIRATION_GRACE": str(
                self.profile["grace_seconds"]
            ),
            "TEST_EXPIRER_INTERVAL": str(
                self.profile["interval_seconds"]
            ),
        })

        subprocess.run(
            [*self.command, *args],
            cwd=ROOT,
            env=env,
            check=True,
            timeout=timeout,
        )

    def execute_sql(self, statement):
        self.run(
            "exec",
            "-T",
            "postgres",
            "psql",
            "-X",
            "-U",
            "ticket",
            "-d",
            "ticket",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            statement,
        )

    def start(self):
        self.run("config", "--quiet")

        self.run(
            "up",
            "-d",
            "--wait",
            "postgres",
        )

        self.run(
            "build",
            "app",
            timeout=600,
        )

        self.run(
            "run",
            "--rm",
            "--no-deps",
            "app",
            "alembic",
            "upgrade",
            "head",
        )

        self.execute_sql(f"""
            CREATE TABLE test_environment_guard (
                token TEXT PRIMARY KEY
            );

            INSERT INTO test_environment_guard
            VALUES ('{self.token}');
        """)

        event_id = str(uuid4())

        self.execute_sql(f"""
            INSERT INTO events (
                id,
                name,
                description,
                event_date,
                capacity,
                available_quantity,
                price
            )
            VALUES (
                '{event_id}',
                'Test environment guard',
                'Temporary event',
                now(),
                1,
                1,
                20.00
            );
        """)

        self.run(
            "up",
            "-d",
            "--no-deps",
            "--wait",
            "app",
        )

        with self.connect():
            pass

        with self.client() as client:
            response = client.get_event(event_id)

            assert response.status_code == 200
            assert response.json()["id"] == event_id

    def connect(self):
        connection = psycopg.connect(
            host="127.0.0.1",
            port=TEST_DB_PORT,
            dbname="ticket",
            user="ticket",
            password="ticket_local",
            connect_timeout=5,
            autocommit=True,
        )

        try:
            row = connection.execute(
                "SELECT token FROM test_environment_guard"
            ).fetchone()

            if row != (self.token,):
                raise RuntimeError(
                    "Unsafe test database."
                )

            connection.autocommit = False

            return connection

        except BaseException:
            connection.close()
            raise

    def client(self):
        client = ScenarioClient("A")

        client.base_url = TEST_API
        client.http.base_url = TEST_API

        return client

    def configure_profile(self, profile):
        if self.profile == profile:
            return

        self.profile = profile.copy()

        self.run(
            "up",
            "-d",
            "--no-deps",
            "--force-recreate",
            "--wait",
            "app",
        )

    def reset(self):
        with self.connect() as connection:
            connection.autocommit = True
            connection.execute(RESET_SQL)

    def stop(self):
        self.run(
            "down",
            "--volumes",
            "--remove-orphans",
        )


@pytest.fixture(scope="session")
def scenario():
    return os.environ.get("SCENARIO", "A")


@pytest.fixture(scope="session")
def test_stack(scenario):
    if os.environ.get("RUN_FUNCTIONAL") != "1":
        pytest.skip(
            "Set RUN_FUNCTIONAL=1 to run database tests."
        )

    if scenario != "A":
        pytest.fail(
            f"Scenario {scenario} is not implemented."
        )

    if os.environ.get("PYTEST_XDIST_WORKER"):
        pytest.fail(
            "Parallel test execution is not supported."
        )

    stack = TestEnvironment()

    try:
        stack.start()
        yield stack

    finally:
        try:
            stack.run(
                "logs",
                "--no-color",
                "--tail=200",
                "app",
                "postgres",
                timeout=30,
            )

        except (subprocess.SubprocessError, OSError) as exc:
            print(f"Could not collect test logs: {exc}")

        finally:
            stack.stop()


@pytest.fixture
def environment(request, scenario, test_stack, monkeypatch):
    for marker in ("c_only", "redis", "broker"):
        if request.node.get_closest_marker(marker):
            pytest.skip(
                f"Marker {marker} does not apply to A."
            )

    short = request.node.get_closest_marker(
        "short_expiration"
    ) is not None

    profile = (
        SHORT_PROFILE if short else NORMAL_PROFILE
    ).copy()

    def connect_database(target):
        if target != scenario:
            raise ValueError(
                f"Unexpected scenario: {target}"
            )

        return test_stack.connect()

    monkeypatch.setattr(
        seed_module,
        "connect_database",
        connect_database,
    )

    monkeypatch.setattr(
        verifier,
        "connect_database",
        connect_database,
    )

    try:
        test_stack.configure_profile(profile)
        test_stack.reset()

        yield profile

        report = verifier.verify_invariants(
            scenario,
            grace_seconds=profile["grace_seconds"],
            interval_seconds=profile["interval_seconds"],
        )

        assert report["overbooking"] == 0

        assert not report["violations"], json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
        )

    finally:
        if short:
            test_stack.configure_profile(
                NORMAL_PROFILE
            )


@pytest.fixture
def scenario_client(test_stack, environment):
    with test_stack.client() as client:
        yield client


@pytest.fixture
def database(test_stack, environment):
    return test_stack.connect


@pytest.fixture
def seeded_events(scenario, environment, tmp_path):
    output = tmp_path / "events.json"

    seed_module.seed_data(
        scenario,
        events=3,
        capacity=20,
        price=Decimal("20.00"),
        output=output,
    )

    return json.loads(
        output.read_text(encoding="utf-8")
    )


@pytest.fixture
def invariant_report(scenario, environment):
    def report():
        return verifier.verify_invariants(
            scenario,
            grace_seconds=environment["grace_seconds"],
            interval_seconds=environment["interval_seconds"],
        )

    return report