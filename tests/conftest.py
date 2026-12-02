import json
import os
import subprocess
import time

from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest

import ops.common as ops_common
import ops.seed_data as seed_module
import ops.verify_invariants as verifier
import ops.redis_diagnostics as redis_diagnostics

from ops.reset_environment import RESET_SQL
from tests.client.scenario_client import ScenarioClient


ROOT = Path(__file__).resolve().parents[1]

TEST_API = "http://127.0.0.1:18000"
TEST_DB_PORT = 15433
TEST_REDIS_URL = "redis://127.0.0.1:16380/0"

SCENARIO_DIRECTORIES = {
    "A": "scenario-a-monolith",
    "B": "scenario-b-redis",
}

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

CONVERGENCE_TIMEOUT_SECONDS = 45
CONVERGENCE_POLL_SECONDS = 0.5


class TestEnvironment:
    def __init__(self, scenario):
        self.scenario = scenario
        self.token = uuid4().hex

        self.project = (
            f"ticket-scenario-{scenario.lower()}-test-{self.token}"
        )

        self.command = [
            "docker",
            "compose",
            "-p",
            self.project,
            "-f",
            str(
                ROOT
                / SCENARIO_DIRECTORIES[scenario]
                / "docker-compose.yml"
            ),
            "-f",
            str(
                ROOT
                / "tests"
                / "config"
                / f"scenario-{scenario.lower()}.test.compose.yml"
            ),
        ]

        self.profile = NORMAL_PROFILE.copy()

    @property
    def has_redis(self):
        return self.scenario == "B"

    def run(self, *args, timeout=180, capture=False):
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

        return subprocess.run(
            [*self.command, *args],
            cwd=ROOT,
            env=env,
            check=True,
            timeout=timeout,
            capture_output=capture,
            text=True,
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

    def redis_command(self, *args):
        if not self.has_redis:
            raise RuntimeError(
                "Redis does not apply to this scenario."
            )

        return self.run(
            "exec",
            "-T",
            "redis",
            "redis-cli",
            "--raw",
            "-n",
            "0",
            *args,
            timeout=30,
            capture=True,
        ).stdout.strip()

    def verify_redis_identity(self):
        from redis import Redis

        server_info = self.redis_command(
            "INFO", "server"
        )

        values = dict(
            line.split(":", 1)
            for line in server_info.splitlines()
            if ":" in line
        )

        expected = values.get("run_id")

        if not expected:
            raise RuntimeError(
                "Test Redis server identity unavailable."
            )

        with Redis.from_url(
            TEST_REDIS_URL,
            decode_responses=True,
            socket_connect_timeout=1,
            socket_timeout=2,
        ) as client:
            actual = client.info("server").get("run_id")

        if actual != expected:
            raise RuntimeError(
                "Unsafe test Redis connection."
            )

    def connect_redis(self, scenario):
        if scenario != self.scenario or not self.has_redis:
            raise ValueError(
                f"Unexpected Redis scenario: {scenario}"
            )

        self.verify_redis_identity()

        if (
            ops_common.REDIS_URLS[scenario]
            != TEST_REDIS_URL
        ):
            raise RuntimeError(
                "Unsafe Redis URL."
            )

        return ops_common.connect_redis(scenario)

    def start(self):
        self.run("config", "--quiet")

        services = ["postgres"]

        if self.has_redis:
            services.append("redis")

        self.run(
            "up",
            "-d",
            "--wait",
            *services,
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

        if self.has_redis:
            self.verify_redis_identity()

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
        return ScenarioClient(self.scenario, service_urls={"app": TEST_API})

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
        # Validate the isolated environment before mutation.
        with self.connect():
            pass

        if self.has_redis:
            self.verify_redis_identity()
            self.run("stop", "app")

        with self.connect() as connection:
            connection.autocommit = True
            connection.execute(RESET_SQL)

        if self.has_redis:
            self.verify_redis_identity()

            assert self.redis_command(
                "FLUSHDB", "SYNC"
            ) == "OK"

            assert self.redis_command(
                "DBSIZE"
            ) == "0"

            self.run(
                "up",
                "-d",
                "--no-deps",
                "--wait",
                "app",
            )

    def seed_command(self, command, *, input_text=None):
        # Prevent seed_data from targeting the normal stack.
        prefix = self.command

        if list(command[:len(prefix)]) != prefix:
            raise RuntimeError(
                "Unsafe seed Compose command."
            )

        if input_text is not None:
            raise RuntimeError(
                "Unexpected seed command input."
            )

        self.run(*command[len(prefix):])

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

    if os.environ.get("PYTEST_XDIST_WORKER"):
        pytest.fail("Parallel test execution is not supported.")

    if scenario == "C":
        from tests.scenario_c_stack import isolated_c
        with pytest.MonkeyPatch.context() as patch:
            with isolated_c(patch) as stack:
                yield stack
        return

    if scenario not in SCENARIO_DIRECTORIES:
        pytest.fail(
            f"Scenario {scenario} is not implemented."
        )

    if os.environ.get("PYTEST_XDIST_WORKER"):
        pytest.fail(
            "Parallel test execution is not supported."
        )

    stack = TestEnvironment(scenario)

    try:
        stack.start()
        yield stack

    finally:
        try:
            services = ["app", "postgres"]

            if stack.has_redis:
                services.append("redis")

            stack.run(
                "logs",
                "--no-color",
                "--tail=200",
                *services,
                timeout=30,
            )

        except (subprocess.SubprocessError, OSError) as exc:
            print(f"Could not collect test logs: {exc}")

        finally:
            stack.stop()


def assert_final_invariants(scenario, profile, evidence=None):
    deadline = (
        time.monotonic()
        + CONVERGENCE_TIMEOUT_SECONDS
    )

    while True:
        report = verifier.verify_invariants(
            scenario,
            grace_seconds=profile["grace_seconds"],
            interval_seconds=profile["interval_seconds"],
        )

        if evidence is not None:
            evidence.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
        assert report["overbooking"] == 0

        if scenario == "A":
            assert not report["violations"], json.dumps(
                report,
                indent=2,
                ensure_ascii=False,
            )

            return

        sql_violations = [
            violation
            for violation in report["violations"]
            if not violation["code"].startswith("REDIS_")
        ]

        # SQL corruption is never treated as eventual
        # Redis inconsistency.
        assert not sql_violations, json.dumps(
            report,
            indent=2,
            ensure_ascii=False,
        )

        diagnostics = report["redis_diagnostics"]

        assert not diagnostics["operational_errors"], (
            json.dumps(
                report,
                indent=2,
                ensure_ascii=False,
            )
        )

        if (
            diagnostics["status"] == "consistent"
            and diagnostics["drift_complete"]
            and report["drift"] == 0
            and not report["violations"]
        ):
            return

        if time.monotonic() >= deadline:
            pytest.fail(
                "Redis did not converge within the test deadline:\n"
                + json.dumps(
                    report,
                    indent=2,
                    ensure_ascii=False,
                )
            )

        time.sleep(CONVERGENCE_POLL_SECONDS)


@pytest.fixture
def environment(request, scenario, test_stack, monkeypatch):
    excluded = ["ab_only"] if scenario == "C" else ["c_only", "broker"]

    if scenario == "A":
        excluded.append("redis")

    for marker in excluded:
        if request.node.get_closest_marker(marker):
            pytest.skip(
                f"Marker {marker} does not apply to {scenario}."
            )

    short = request.node.get_closest_marker(
        "short_expiration"
    ) is not None

    profile = (
        SHORT_PROFILE if short else NORMAL_PROFILE
    ).copy()

    if scenario == "C":
        from tests.scenario_c_preparation import (
            allows_fast_preparation,
        )

        from tests.scenario_c_audit import (
            validate_expected_queues,
            wait_resilience_invariants,
        )

        resilience = (
            request.node.get_closest_marker("resilience")
            is not None
        )

        expected_marker = request.node.get_closest_marker(
            "expected_error_queues"
        )

        expected_queues = {}

        if expected_marker is not None:
            if (
                not resilience
                or request.node.get_closest_marker("c_only") is None
                or len(expected_marker.args) != 1
                or expected_marker.kwargs
            ):
                pytest.fail(
                    "Expected error queues require a C-only "
                    "resilience test and one dictionary"
                )

            expected_queues = validate_expected_queues(
                expected_marker.args[0]
            )

        allow_fast_path = allows_fast_preparation(
            request.node.path,
            resilience=resilience,
        )

        if not allow_fast_path:
            test_stack.quiescent_identity = None

        started = time.monotonic()
        test_stack.configure_profile(profile)

        print(
            f"[C10 timing] profile: {time.monotonic() - started:.2f}s",
            flush=True,
        )

        test_stack.prepared_events = test_stack.prepare(
            seeded="seeded_events" in request.fixturenames,
            allow_fast_path=allow_fast_path,
        )

        try:
            yield profile

            started = time.monotonic()

            evidence = test_stack.evidence / (request.node.name.replace("/", "_") + ".json")
            test_stack.quiescent_identity = None

            test_stack.env.check_identity()

            if resilience:
                report = wait_resilience_invariants(
                    profile,
                    evidence,
                    expected=expected_queues,
                )
            else:
                report = wait_c_invariants(
                    profile,
                    evidence=evidence,
                )

            test_stack.env.check_identity()
            test_stack.env.check_redis()

            assert (
                report["redis_diagnostics"]["run_id"]
                == test_stack.env.redis_id
            )

            if allow_fast_path:
                test_stack.quiescent_identity = dict(
                    test_stack.env.identity
                )

            print(
                f"[C10 timing] final audit: {time.monotonic() - started:.2f}s",
                flush=True,
            )
        finally:
            # The next test explicitly configures its own profile.
            # The isolated stack is removed at session teardown.
            pass
        return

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

    if scenario == "B":
        monkeypatch.setitem(
            ops_common.REDIS_URLS,
            "B",
            TEST_REDIS_URL,
        )

        def compose_command(target):
            if target != scenario:
                raise ValueError(
                    f"Unexpected scenario: {target}"
                )

            return list(test_stack.command)

        monkeypatch.setattr(
            seed_module,
            "compose_command",
            compose_command,
        )

        monkeypatch.setattr(
            seed_module,
            "run_command",
            test_stack.seed_command,
        )

        monkeypatch.setattr(
            seed_module,
            "connect_redis",
            test_stack.connect_redis,
        )

        monkeypatch.setattr(
            redis_diagnostics,
            "connect_database",
            connect_database,
        )

        monkeypatch.setattr(
            redis_diagnostics,
            "connect_redis",
            test_stack.connect_redis,
        )

    try:
        test_stack.configure_profile(profile)
        test_stack.reset()

        yield profile

        evidence_root = Path(os.environ.get("C10_EVIDENCE", Path.home()/"tcc-evidencias/scenario-c/c10")) / scenario / test_stack.token
        evidence_root.mkdir(parents=True, exist_ok=True)
        assert_final_invariants(scenario, profile, evidence=evidence_root / (request.node.name.replace("/", "_") + ".json"))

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
def seeded_events(
    scenario,
    environment,
    tmp_path,
    test_stack,
):
    output = tmp_path / "events.json"

    if scenario == "C":
        manifest = test_stack.prepared_events

        assert len(manifest) == 3

        output.write_text(
            json.dumps(manifest, indent=2),
            encoding="utf-8",
        )

        return json.loads(
            output.read_text(encoding="utf-8")
        )

    started = time.monotonic()

    seed_module.seed_data(
        scenario,
        events=3,
        capacity=20,
        price=Decimal("20.00"),
        output=output,
    )

    print(
        f"[C10 timing] seed {scenario}: "
        f"{time.monotonic() - started:.2f}s",
        flush=True,
    )

    return json.loads(
        output.read_text(encoding="utf-8")
    )


def wait_c_invariants(profile, evidence=None):
    deadline = time.monotonic() + 90
    while True:
        report = verifier.verify_invariants("C", grace_seconds=profile["grace_seconds"], interval_seconds=profile["interval_seconds"])
        if evidence is not None:
            evidence.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
        diag = report.get("stabilization_diagnostics", {})
        assert report.get("overbooking") in (0, None), report
        if (diag.get("status") == "consistent" and diag.get("stable") is True
                and report.get("overbooking") == report.get("drift") == report.get("expired_pending") == 0
                and report.get("dlq_messages") == report.get("unroutable_messages") == 0
                and report.get("redis_diagnostics", {}).get("drift_complete") is True
                and report.get("messaging_diagnostics", {}).get("outbox_pending") == 0
                and report.get("messaging_diagnostics", {}).get("active_messages") == 0
                and isinstance(report.get("status_counts"), dict)
                and report["status_counts"].get("PENDING_PAYMENT", 0) == 0
                and not report.get("violations")):
            return report
        if diag.get("reason") == "OPERATIONAL_ERROR" or report.get("dlq_messages") or report.get("unroutable_messages"):
            pytest.fail(json.dumps(report, indent=2, ensure_ascii=False))
        # A temporary backlog/unstable snapshot is not a successful audit.
        # Stable non-Redis violations other than the explicit backlog are defects.
        hard = [v for v in report.get("violations", []) if not v["code"].startswith("REDIS_")
                and v["code"] not in {"OUTBOX_PENDING", "BROKER_BACKLOG"}]
        if diag.get("stable") and hard:
            pytest.fail(json.dumps(report, indent=2, ensure_ascii=False))
        if time.monotonic() >= deadline:
            pytest.fail("C did not stabilize: " + json.dumps(report, indent=2, ensure_ascii=False))
        time.sleep(0.5)


@pytest.fixture
def invariant_report(scenario, environment):
    def report():
        if scenario == "C":
            return wait_c_invariants(environment)
        return verifier.verify_invariants(
            scenario,
            grace_seconds=environment["grace_seconds"],
            interval_seconds=environment["interval_seconds"],
        )

    return report
