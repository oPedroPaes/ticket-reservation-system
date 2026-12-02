"""C10 isolated fixture; reuse C9 target, identity, reset, seed and audit."""
import fcntl
import json
import os
import subprocess
import time
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

from ops.scenario_c.config import Target, PROJECT, ROLES, HTTP, APPLICATIONS, INFRA
from ops.scenario_c.environment import Environment, local_docker
from ops.scenario_c.broker import Broker
from tests.client.scenario_client import ScenarioClient

ROOT = Path(__file__).resolve().parents[1]
NORMAL = dict(ttl_seconds=60, grace_seconds=10, interval_seconds=5)
PROFILE_ENV = dict(ttl_seconds="TEST_RESERVATION_TTL", grace_seconds="TEST_EXPIRATION_GRACE", interval_seconds="TEST_EXPIRER_INTERVAL")


class CStack:
    scenario = "C"
    has_redis = True

    def __init__(self, monkeypatch):
        self.project = f"{PROJECT}-ops-c10-{uuid4().hex[:16]}"
        self.target = Target(self.project, True)
        self.profile = NORMAL.copy()
        self.command = self.target.compose
        self.created = False
        self.env = None
        self.quiescent_identity = None
        self.fault_active = False
        self.fault_recovery_failed = False
        self.monkeypatch = monkeypatch
        monkeypatch.setenv("TCC_OPS_C_PROJECT", self.project)
        monkeypatch.setenv("TCC_OPS_C_ACCEPTANCE", "0")
        self.set_profile_env(self.profile)
        self.evidence = Path(os.environ.get("C10_EVIDENCE", Path.home()/"tcc-evidencias/scenario-c/c10")) / self.project
        self.evidence.mkdir(parents=True, exist_ok=False)

    def set_profile_env(self, profile):
        for key, var in PROFILE_ENV.items():
            self.monkeypatch.setenv(var, str(profile[key]))

    def run(self, *args, timeout=420, capture=False):
        return subprocess.run([*self.command, *args], cwd=ROOT, check=True,
                              timeout=timeout, text=True, capture_output=capture)

    def docker(self, *args):
        return subprocess.check_output(["docker", *args], cwd=ROOT, text=True, timeout=45).strip()

    def require_own_resources(self):
        local_docker()
        ids = self.docker("ps", "-aq", "--filter", f"label=com.docker.compose.project={self.project}").splitlines()
        if ids:
            for row in json.loads(self.docker("inspect", *ids)):
                labels = row["Config"]["Labels"]
                files = tuple(Path(p).resolve() for p in labels.get("com.docker.compose.project.config_files", "").split(","))
                if (labels.get("com.docker.compose.project") != self.project or files != self.target.files
                        or labels.get("com.docker.compose.service") not in APPLICATIONS + INFRA):
                    raise RuntimeError("Refusing cleanup of unexpected container")
                for mount in row["Mounts"]:
                    if mount["Type"] == "volume" and mount["Name"] not in {f"{self.project}_{s}-data" for s in INFRA}:
                        raise RuntimeError("Unexpected mounted volume")
        volumes = self.docker("volume", "ls", "-q", "--filter", f"label=com.docker.compose.project={self.project}").splitlines()
        for name in volumes:
            row = json.loads(self.docker("volume", "inspect", name))[0]
            labels = row.get("Labels") or {}
            if name not in {f"{self.project}_{s}-data" for s in INFRA} or labels.get("com.docker.compose.project") != self.project:
                raise RuntimeError("Refusing cleanup of unexpected volume")
        return ids, volumes

    def start(self):
        ids, volumes = self.require_own_resources()
        if ids or volumes:
            raise RuntimeError("Isolated project already exists")
        self.run("config", "--quiet")
        self.created = True
        self.run("up", "-d", "--no-build", "--wait", *INFRA)
        self.run("build", *HTTP, timeout=900)
        for role in ROLES:
            args = ("run", "--rm", "--no-deps", "--entrypoint", "python", f"{role}-http", "-m", "alembic")
            self.run(*args, "upgrade", "head")
            self.run(*args, "current", "--check-heads")
        self.run("up", "-d", "--no-build", "--wait", "--wait-timeout", "180")
        self.refresh()

    def refresh(self):
        self.quiescent_identity = None
        self.env = Environment(self.target)
        self.broker = Broker(self.env)
        self.env.preflight(self.broker)
        expected = {"RESERVATION_TTL_SECONDS": str(self.profile["ttl_seconds"]),
                    "EXPIRATION_GRACE_SECONDS": str(self.profile["grace_seconds"]),
                    "EXPIRER_INTERVAL_SECONDS": str(self.profile["interval_seconds"])}
        for name in APPLICATIONS:
            actual = dict(item.split("=", 1) for item in self.env.containers[name]["Config"]["Env"] if "=" in item)
            if any(actual.get(key) != value for key, value in expected.items()):
                raise RuntimeError(f"Incorrect expiration profile: {name}")
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            with self.client() as client:
                if all(r.status_code == 200 and r.json().get("status") == "healthy" for r in client.health_all().values()) and self.broker.ready():
                    return
            time.sleep(1)
        raise RuntimeError("C isolated readiness not reached")

    def client(self):
        return ScenarioClient("C", service_urls={role: f"http://127.0.0.1:{self.target.ports[role+'-http'][8000]}" for role in ROLES})

    def connect(self, role="reservation"):
        self.env.check_identity()
        return self.env.database(role)

    def configure_profile(self, profile):
        if getattr(self, "fault_active", False):
            raise RuntimeError(
                "Cannot modify environment during an active fault"
            )

        if getattr(self, "fault_recovery_failed", False):
            raise RuntimeError(
                "Cannot reuse environment after failed recovery"
            )

        if profile == self.profile:
            return

        self.quiescent_identity = None
        self.env.check_identity()
        self.set_profile_env(profile)
        self.run("up", "-d", "--no-build", "--no-deps", "--force-recreate", "--wait", *APPLICATIONS)
        self.profile = profile.copy()
        self.refresh()

    def prepare(self, *, seeded=False, allow_fast_path=False):
        if getattr(self, "fault_active", False):
            raise RuntimeError(
                "Cannot prepare during an active fault"
            )

        if getattr(self, "fault_recovery_failed", False):
            raise RuntimeError(
                "Cannot reuse environment after failed recovery"
            )

        from tests.scenario_c_preparation import (
            prepare_environment,
        )

        return prepare_environment(
            self,
            seeded=seeded,
            allow_fast_path=allow_fast_path,
        )

    def reset(self):
        if getattr(self, "fault_active", False):
            raise RuntimeError(
                "Cannot modify environment during an active fault"
            )

        if getattr(self, "fault_recovery_failed", False):
            raise RuntimeError(
                "Cannot reuse environment after failed recovery"
            )

        self.quiescent_identity = None
        started = time.monotonic()

        self.env.check_identity()

        subprocess.run(
            [
                os.sys.executable,
                "-m",
                "ops.reset_environment",
                "--scenario",
                "C",
            ],
            cwd=ROOT,
            check=True,
            timeout=420,
        )

        # The C9 reset already validates infrastructure and readiness.
        # Preserve and recheck the original deployment identity.
        self.env.check_identity()

        print(
            f"[C10 timing] reset: {time.monotonic() - started:.2f}s",
            flush=True,
        )

    @contextmanager
    def worker_paused(self, role):
        if getattr(self, "fault_active", False):
            raise RuntimeError(
                "Cannot modify environment during an active fault"
            )

        if getattr(self, "fault_recovery_failed", False):
            raise RuntimeError(
                "Cannot reuse environment after failed recovery"
            )

        if role not in ROLES:
            raise ValueError(role)
        service = role + "-worker"
        self.quiescent_identity = None
        self.env.check_identity()
        cid = self.env.containers[service]["Id"]
        self.docker("stop", "--time", "30", cid)
        try:
            self.env.check_identity()
            if self.env.containers[service]["State"]["Running"]:
                raise RuntimeError("Worker not stopped")
            yield
        finally:
            self.env.check_identity()
            self.docker("start", cid)
            self.refresh()

    def stop(self):
        if not self.created:
            return
        self.require_own_resources()
        try:
            with (self.evidence / "compose.log").open("w") as log:
                subprocess.run([*self.command, "logs", "--no-color", "--tail=1000"], cwd=ROOT,
                               stdout=log, stderr=subprocess.STDOUT, timeout=60, check=True)
        finally:
            self.require_own_resources()
            self.run("down", "--volumes", timeout=180)


@contextmanager
def isolated_c(monkeypatch):
    # Prevent two C10 sessions sharing the fixed isolated ports.
    lock_path = Path.home()/".local/state/ticket-reservation-system/c10-ports.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        stack = CStack(monkeypatch)
        try:
            stack.start()
            yield stack
        finally:
            stack.stop()
