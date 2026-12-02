"""Explicit, local-only targets for Scenario C administration."""
import os
import re
from dataclasses import dataclass
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
PROJECT = "ticket-reservation-scenario-c"
BASE = ROOT / "scenario-c-microservices/docker-compose.yml"
OVERRIDE = ROOT / "tests/config/scenario-c.ops.compose.yml"
ROLES = ("reservation", "payment", "ticket")
HTTP = tuple(f"{role}-http" for role in ROLES)
WORKERS = tuple(f"{role}-worker" for role in ROLES)
APPLICATIONS = HTTP + WORKERS
INFRA = ("postgres", "redis", "rabbitmq")
TABLES = {
    "reservation": ("events", "reservations", "idempotency_keys", "outbox_events", "processed_events"),
    "payment": ("payments", "cancelled_reservations", "outbox_events", "processed_events"),
    "ticket": ("tickets", "processed_events"),
}


@dataclass(frozen=True)
class Target:
    project: str
    isolated: bool

    @property
    def files(self):
        return (BASE, OVERRIDE) if self.isolated else (BASE,)

    @property
    def compose(self):
        result = ["docker", "compose", "-p", self.project]
        for path in self.files:
            result.extend(["-f", str(path)])
        return result

    @property
    def ports(self):
        if self.isolated:
            return {"postgres": {5432: 25435}, "redis": {6379: 26381},
                    "rabbitmq": {5672: 25673, 15672: 25674},
                    **{service: {8000: 28002 + i} for i, service in enumerate(HTTP)}}
        return {"postgres": {5432: 5435}, "redis": {6379: 6381},
                "rabbitmq": {5672: 5673, 15672: 15673},
                **{service: {8000: 8002 + i} for i, service in enumerate(HTTP)}}


def target():
    project = os.environ.get("TCC_OPS_C_PROJECT", PROJECT)
    if project == PROJECT:
        return Target(project, False)
    if re.fullmatch(PROJECT + r"-ops-[a-z0-9][a-z0-9-]{0,31}", project):
        return Target(project, True)
    raise ValueError("Unsupported Scenario C operational project")
