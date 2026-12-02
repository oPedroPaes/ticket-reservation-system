"""E3c - Parsers puros dos coletores (docker stats, pg_stat_activity, RabbitMQ, host).
Metricas indisponiveis sao None, nunca zero. Idade de mensagens NAO e deduzida do tamanho da fila."""

from __future__ import annotations

import json
import re
from typing import Any, Iterable, Mapping

_UNITS = {"b": 1, "kb": 1000, "mb": 1000 ** 2, "gb": 1000 ** 3, "tb": 1000 ** 4,
          "kib": 1024, "mib": 1024 ** 2, "gib": 1024 ** 3, "tib": 1024 ** 4}
_SIZE = re.compile(r"^\s*([0-9]*\.?[0-9]+)\s*([A-Za-z]*)\s*$")


def parse_size(text: str) -> int | None:
    m = _SIZE.match(text or "")
    if not m:
        return None
    unit = (m.group(2) or "b").lower()
    if unit not in _UNITS:
        return None
    return int(float(m.group(1)) * _UNITS[unit])


def parse_percent(text: str) -> float | None:
    t = (text or "").strip().rstrip("%")
    try:
        return float(t)
    except ValueError:
        return None


def parse_docker_stats_line(line: str) -> dict | None:
    """`docker stats --format '{{json .}}'`. cpu_cores = CPU% / 100 (100% = 1 nucleo)."""
    try:
        d = json.loads(line)
    except ValueError:
        return None
    used, _, limit = str(d.get("MemUsage", "")).partition("/")
    cpu = parse_percent(str(d.get("CPUPerc", "")))
    return {
        "container": d.get("Name") or d.get("Container"),
        "cpu_percent": cpu,
        "cpu_cores": None if cpu is None else cpu / 100.0,
        "mem_used_bytes": parse_size(used),
        "mem_limit_bytes": parse_size(limit),
        "pids": int(d["PIDs"]) if str(d.get("PIDs", "")).isdigit() else None,
    }


def docker_stats_command(containers: Iterable[str]) -> list[str]:
    return [
        "docker", "stats", "--no-stream",
        "--format", "{{json .}}", *containers,
    ]


def aggregate_simultaneous(samples: Iterable[Mapping[str, Any]]) -> dict[str, Any]:
    """samples: linhas com t_s, container, cpu_cores, mem_used_bytes. Soma POR INSTANTE (nao soma picos independentes).
    Retorna pico simultaneo de memoria, memoria media, CPU media (nucleos) e CPU-segundos (trapezio)."""
    by_t: dict[float, dict] = {}
    for s in samples:
        agg = by_t.setdefault(s["t_s"], {"cpu": 0.0, "mem": 0, "n": 0, "bad": False})
        if s.get("cpu_cores") is None or s.get("mem_used_bytes") is None:
            agg["bad"] = True
            continue
        agg["cpu"] += s["cpu_cores"]; agg["mem"] += s["mem_used_bytes"]; agg["n"] += 1
    pts = sorted((t, a) for t, a in by_t.items() if not a["bad"] and a["n"] > 0)
    if not pts:
        return {"instants": 0, "mem_peak_simultaneous_bytes": None, "mem_mean_bytes": None,
                "cpu_mean_cores": None, "cpu_seconds": None, "incomplete_instants": sum(1 for a in by_t.values() if a["bad"])}
    cpu_s = sum((t2 - t1) * (a1["cpu"] + a2["cpu"]) / 2 for (t1, a1), (t2, a2) in zip(pts, pts[1:]))
    return {
        "instants": len(pts),
        "mem_peak_simultaneous_bytes": max(a["mem"] for _, a in pts),
        "mem_mean_bytes": sum(a["mem"] for _, a in pts) / len(pts),
        "cpu_mean_cores": sum(a["cpu"] for _, a in pts) / len(pts),
        "cpu_seconds": cpu_s,
        "incomplete_instants": sum(1 for a in by_t.values() if a["bad"]),
    }


# --- PostgreSQL ---------------------------------------------------------------
PG_ACTIVITY_SQL = (
    "SELECT count(*) AS connections, "
    "count(*) FILTER (WHERE state = 'active') AS active, "
    "count(*) FILTER (WHERE wait_event_type = 'Lock') AS lock_waiting, "
    "count(*) FILTER (WHERE state = 'idle in transaction') AS idle_in_tx, "
    "(SELECT setting::int FROM pg_settings WHERE name = 'max_connections') AS max_connections "
    "FROM pg_stat_activity WHERE datname = current_database()"
)
PG_COLUMNS = ("connections", "active", "lock_waiting", "idle_in_tx", "max_connections")


def pg_row_to_dict(row: tuple | None) -> dict:
    if row is None or len(row) != len(PG_COLUMNS):
        return {c: None for c in PG_COLUMNS}
    return dict(zip(PG_COLUMNS, row))


# --- RabbitMQ -------------------------------------------------------------------
def classify_queue(name: str) -> str:
    if name == "unroutable.queue" or name.endswith(".unroutable"):
        return "unroutable"
    if name.endswith(".dlq"):
        return "dlq"
    if ".retry." in name:
        return "retry"
    return "active"


def parse_rabbit_queues(payload: str | list) -> list[dict]:
    data = json.loads(payload) if isinstance(payload, str) else payload
    rows = []
    for q in data:
        name = q.get("name", "")
        rows.append({
            "queue": name, "kind": classify_queue(name),
            "ready": q.get("messages_ready"), "unacked": q.get("messages_unacknowledged"),
            "total": q.get("messages"), "consumers": q.get("consumers"),
            "oldest_message_age_s": None,   # a API de gerenciamento nao fornece idade exata
        })
    return rows


def rabbit_summary(rows: Iterable[Mapping]) -> dict:
    out = {"active_ready": 0, "active_unacked": 0, "retry_total": 0, "dlq_total": 0, "unroutable_total": 0}
    incomplete = False
    for r in rows:
        vals = [r.get("ready"), r.get("unacked"), r.get("total")]
        if r["kind"] == "active":
            if None in vals[:2]:
                incomplete = True
            else:
                out["active_ready"] += r["ready"]; out["active_unacked"] += r["unacked"]
        elif r["kind"] in ("retry", "dlq", "unroutable"):
            if r.get("total") is None:
                incomplete = True
            else:
                out[{"retry": "retry_total", "dlq": "dlq_total", "unroutable": "unroutable_total"}[r["kind"]]] += r["total"]
    if incomplete:
        return {k: None for k in out} | {"incomplete": True}
    return out | {"incomplete": False}


# --- host ------------------------------------------------------------------------
def parse_loadavg(text: str) -> dict:
    p = text.split()
    try:
        return {"load1": float(p[0]), "load5": float(p[1]), "load15": float(p[2])}
    except (IndexError, ValueError):
        return {"load1": None, "load5": None, "load15": None}


def parse_meminfo(text: str) -> dict:
    vals = {}
    for line in text.splitlines():
        k, _, v = line.partition(":")
        m = re.match(r"\s*(\d+)\s*kB", v)
        if m:
            vals[k] = int(m.group(1)) * 1024
    return {"mem_total_bytes": vals.get("MemTotal"), "mem_available_bytes": vals.get("MemAvailable"),
            "swap_total_bytes": vals.get("SwapTotal"), "swap_free_bytes": vals.get("SwapFree")}
