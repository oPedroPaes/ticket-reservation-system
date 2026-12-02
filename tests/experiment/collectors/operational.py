"""Read-only operational collectors for benchmark runs."""

import json
import math
import time

from pathlib import Path

from ops.common import connect_database
from ops.scenario_c.environment import command
from ops.scenario_c.broker import QUEUES

from .parsers import (
    PG_ACTIVITY_SQL,
    PG_COLUMNS,
    docker_stats_command,
    parse_docker_stats_line,
    parse_loadavg,
    parse_meminfo,
    parse_rabbit_queues,
    pg_row_to_dict,
)
from .sampler import PeriodicSampler


DOCKER_COLUMNS = (
    "service",
    "container",
    "container_id",
    "cpu_percent",
    "cpu_cores",
    "mem_used_bytes",
    "mem_limit_bytes",
    "pids",
)

HOST_COLUMNS = (
    "load1",
    "load5",
    "load15",
    "mem_total_bytes",
    "mem_available_bytes",
    "swap_total_bytes",
    "swap_free_bytes",
)

POSTGRES_COLUMNS = (
    "database",
    *PG_COLUMNS,
    "committed",
    "rolled_back",
    "deadlocks",
)

RABBIT_COLUMNS = (
    "queue",
    "kind",
    "ready",
    "unacked",
    "total",
    "consumers",
    "oldest_message_age_s",
)


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def docker_rows(baseline, *, execute=command):
    """Collect one batch for the original authorized containers."""

    expected = {
        row["Id"]: service
        for service, row in baseline.items()
    }

    require(
        bool(expected) and len(expected) == len(baseline),
        "Invalid container inventory",
    )

    output = execute(
        *docker_stats_command(sorted(expected)),
        timeout=10,
    )

    result = {}
    seen = set()

    for line in output.splitlines():
        raw = json.loads(line)

        reported = raw.get("ID") or raw.get("Container")

        require(
            isinstance(reported, str) and len(reported) >= 12,
            "Docker stats container ID unavailable",
        )

        matches = [
            cid for cid in expected
            if cid.startswith(reported)
        ]

        require(
            len(matches) == 1,
            "Unknown or ambiguous Docker stats container",
        )

        cid = matches[0]

        require(
            cid not in seen,
            "Duplicate Docker stats row",
        )

        seen.add(cid)

        metrics = parse_docker_stats_line(line)

        require(
            metrics is not None,
            "Invalid Docker stats row",
        )

        for key in (
            "cpu_percent",
            "cpu_cores",
            "mem_used_bytes",
            "mem_limit_bytes",
            "pids",
        ):
            value = metrics[key]

            require(
                value is None or (
                    isinstance(value, (int, float))
                    and math.isfinite(value)
                    and value >= 0
                ),
                f"Invalid Docker metric: {key}",
            )

        result[cid] = {
            **metrics,
            "container_id": cid,
            "service": expected[cid],
        }

    # Preserve missing containers explicitly.
    # Never infer zero resource usage from a missing row.

    for cid, service in expected.items():
        if cid not in result:
            result[cid] = {
                "service": service,
                "container_id": cid,
                "container": None,
                "cpu_percent": None,
                "cpu_cores": None,
                "mem_used_bytes": None,
                "mem_limit_bytes": None,
                "pids": None,
            }

    return list(result.values())


def host_rows(proc=Path("/proc")):
    values = {
        **parse_loadavg(
            (proc / "loadavg").read_text()
        ),
        **parse_meminfo(
            (proc / "meminfo").read_text()
        ),
    }

    require(
        all(values.get(key) is not None for key in HOST_COLUMNS),
        "Incomplete host metrics",
    )

    return [values]


def postgres_rows(scenario, *, connect=connect_database):
    roles = (
        ("reservation", "payment", "ticket")
        if scenario == "C"
        else (None,)
    )

    rows = []

    for role in roles:
        kwargs = {"database": role} if role else {}

        with connect(scenario, **kwargs) as conn:
            conn.execute(
                "SET TRANSACTION READ ONLY"
            )

            conn.execute(
                "SET LOCAL statement_timeout = '2000ms'"
            )

            # Exclude the monitoring connection itself.

            sql = PG_ACTIVITY_SQL + (
                " AND pid <> pg_backend_pid()"
            )

            activity = pg_row_to_dict(
                conn.execute(sql).fetchone()
            )

            counters = conn.execute(
                "SELECT current_database(), "
                "xact_commit, xact_rollback, deadlocks "
                "FROM pg_stat_database "
                "WHERE datname = current_database()"
                + (
                    " AND pg_has_role("
                    "current_user, 'pg_read_all_stats', 'USAGE')"
                    if role else ""
                )
            ).fetchone()

            require(
                counters is not None
                and len(counters) == 4,
                "Contadores PostgreSQL ausentes ou "
                "permissão de monitoramento insuficiente",
            )

            database, committed, rolled_back, deadlocks = counters

            expected = f"{role}_db" if role else "ticket"

            require(
                database == expected,
                "Unexpected monitored database",
            )

            values = {
                **activity,
                "committed": committed,
                "rolled_back": rolled_back,
                "deadlocks": deadlocks,
            }

            require(
                all(
                    type(value) is int and value >= 0
                    for value in values.values()
                ),
                "Incomplete PostgreSQL observation",
            )

            rows.append({
                "database": database,
                **values,
            })

    return rows


def rabbit_rows(fetch):
    """Read management metrics without consuming messages."""

    payload = fetch()

    require(
        isinstance(payload, list),
        "RabbitMQ management data unavailable",
    )

    rows = parse_rabbit_queues(payload)

    names = [row["queue"] for row in rows]

    require(
        len(names) == len(QUEUES)
        and set(names) == QUEUES,
        "Incomplete RabbitMQ queue inventory",
    )

    for row in rows:
        for key in (
            "ready", "unacked", "total", "consumers"
        ):
            value = row[key]

            require(
                type(value) is int and value >= 0,
                f"Invalid RabbitMQ metric: {key}",
            )

    return rows


class CollectorGroup:
    """Manage collectors without silently abandoning workers."""

    def __init__(self, samplers):
        self.samplers = tuple(samplers)

    def start(self):
        for sampler in self.samplers:
            sampler.start()

    def stop(self):
        errors = []

        for sampler in reversed(self.samplers):
            try:
                sampler.stop()

            except Exception as exc:
                errors.append(
                    f"{sampler.name}: {exc}"
                )

        if errors:
            raise RuntimeError("; ".join(errors))

    def diagnostics(self):
        return {
            sampler.name: {
                "samples": sampler.samples,
                "errors": sampler.errors,
                "path": sampler.path.name,
            }
            for sampler in self.samplers
        }


def build_collectors(
    scenario,
    baseline,
    run_dir,
    *,
    rabbit_fetch=None,
    interval_s=1.0,
    t0=None,
    execute=command,
    connect=connect_database,
):
    require(
        scenario in ("A", "B", "C"),
        "Unknown scenario",
    )

    require(
        scenario != "C" or rabbit_fetch is not None,
        "RabbitMQ collector required for C",
    )

    t0 = time.monotonic() if t0 is None else t0
    run_dir = Path(run_dir)

    definitions = [
        (
            "docker",
            lambda: docker_rows(baseline, execute=execute),
            "docker_stats.csv",
            DOCKER_COLUMNS,
        ),
        (
            "host",
            host_rows,
            "host_stats.csv",
            HOST_COLUMNS,
        ),
        (
            "postgres",
            lambda: postgres_rows(scenario, connect=connect),
            "postgres_stats.csv",
            POSTGRES_COLUMNS,
        ),
    ]

    if scenario == "C":
        definitions.append((
            "rabbitmq",
            lambda: rabbit_rows(rabbit_fetch),
            "rabbitmq_stats.csv",
            RABBIT_COLUMNS,
        ))

    samplers = []

    try:
        for name, fn, filename, columns in definitions:
            samplers.append(
                PeriodicSampler(
                    name,
                    fn,
                    run_dir / filename,
                    columns,
                    interval_s=interval_s,
                    t0=t0,
                )
            )

    except BaseException:
        for sampler in samplers:
            sampler.stop()
        raise

    return CollectorGroup(samplers)
