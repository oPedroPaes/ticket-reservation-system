"""E1c - run_id, diretorio de resultados, manifesto, snapshot e status da execucao."""

from __future__ import annotations

import json
import os
import re
import secrets
from dataclasses import asdict, is_dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Mapping

from .config import ConfigError, ExperimentConfig

RUN_STATES = (
    "created", "preparing", "running", "draining", "stabilizing", "verifying",
    "finished", "failed_preparation", "failed", "invalid_instrumental",
)
TERMINAL_STATES = {"finished", "failed_preparation", "failed", "invalid_instrumental"}
_SECRET = re.compile(r"(pass(word|wd)?|secret|token|credential|api[_-]?key|private[_-]?key)", re.I)
_URL_CRED = re.compile(r"(\w+://)([^/\s:@]+):([^/\s@]+)@")


class ResultsError(RuntimeError):
    pass


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def make_run_id(cfg: ExperimentConfig, now: datetime | None = None, rand: str | None = None) -> str:
    now = now or utc_now()
    rand = rand or secrets.token_hex(2)
    return f"{now:%Y%m%dT%H%M%SZ}-{cfg.scenario}-{cfg.profile.name}-r{cfg.repetition}-{rand}"


def scrub(value: Any) -> Any:
    """Remove segredos de estruturas JSON (por nome de chave) e credenciais em URLs."""
    if isinstance(value, Mapping):
        return {k: ("[REDACTED]" if _SECRET.search(str(k)) else scrub(v)) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [scrub(v) for v in value]
    if isinstance(value, str):
        return _URL_CRED.sub(r"\1[REDACTED]@", value)
    return value


def _plain(value: Any) -> Any:
    if is_dataclass(value) and not isinstance(value, type):
        return {k: _plain(v) for k, v in asdict(value).items()}
    if isinstance(value, Mapping):
        return {str(k): _plain(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [_plain(v) for v in value]
    if isinstance(value, Path):
        return value.name  # nunca registrar caminhos absolutos da maquina
    return value


def write_json_atomic(path: Path, data: Any, *, overwrite: bool = True) -> None:
    path = Path(path)
    if not overwrite and path.exists():
        raise ResultsError(f"{path.name} ja existe; resultados nao sao sobrescritos")
    tmp = path.with_name(path.name + f".tmp{os.getpid()}")
    with open(tmp, "w", encoding="utf-8") as fh:
        json.dump(data, fh, ensure_ascii=False, indent=2, sort_keys=True)
        fh.flush()
        os.fsync(fh.fileno())
    os.replace(tmp, path)


def create_run_dir(results_root: Path, run_id: str) -> Path:
    """Cria tests/results/{run_id}/; falha se ja existir (sem sobrescrita)."""
    if not re.fullmatch(r"[A-Za-z0-9._-]+", run_id):
        raise ResultsError("run_id invalido")
    root = Path(results_root)
    root.mkdir(parents=True, exist_ok=True)
    run_dir = root / run_id
    try:
        run_dir.mkdir()
    except FileExistsError as exc:
        raise ResultsError(f"diretorio de resultados ja existe: {run_id}") from exc
    (run_dir / "logs").mkdir()
    return run_dir


def build_manifest(
    cfg: ExperimentConfig,
    run_id: str,
    *,
    created_at: datetime,
    system_commit: str | None,
    infra_commit: str | None,
    dependencies: Mapping[str, str] | None = None,
    images: Mapping[str, str] | None = None,
    hardware: Mapping[str, Any] | None = None,
    resource_limits: Mapping[str, Any] | None = None,
) -> dict:
    """Campos ausentes ficam null (nunca inventados)."""
    return scrub({
        "run_id": run_id,
        "created_at_utc": iso(created_at),
        "scenario": cfg.scenario,
        "profile": _plain(cfg.profile),
        "repetition": cfg.repetition,
        "seeds": {"load_seed": cfg.load_seed, "payment_seed": cfg.contract.payment_seed},
        "contract_params": _plain(cfg.contract),
        "system_commit": system_commit,
        "infra_commit": infra_commit,
        "dependencies": dict(dependencies) if dependencies else None,
        "images": dict(images) if images else None,
        "hardware": dict(hardware) if hardware else None,
        "resource_limits": dict(resource_limits) if resource_limits else None,
        "official": cfg.profile.official_ready,
        "pending_calibration": cfg.profile.pending_calibration,
        "phases": {},
        "errors": [],
        "limitations": [],
    })


class RunRecorder:
    """Escreve manifest.json, config_snapshot.json e run_status.json de uma execucao."""

    def __init__(self, run_dir: Path, manifest: dict):
        self.run_dir = Path(run_dir)
        self.manifest = manifest
        self.status: dict[str, Any] = {"state": "created", "history": []}
        write_json_atomic(self.run_dir / "manifest.json", manifest, overwrite=False)
        self._flush_status("created")

    def write_config_snapshot(self, effective: Mapping[str, Any]) -> None:
        write_json_atomic(self.run_dir / "config_snapshot.json", scrub(_plain(effective)), overwrite=False)

    def set_state(self, state: str, note: str | None = None) -> None:
        if state not in RUN_STATES:
            raise ResultsError(f"estado invalido {state!r}")
        if self.status["state"] in TERMINAL_STATES:
            raise ResultsError(f"execucao ja terminou em {self.status['state']}")
        self._flush_status(state, note)

    def _flush_status(self, state: str, note: str | None = None) -> None:
        status = {**self.status, "state": state, "history": [
            *self.status["history"], {"state": state, "at_utc": iso(utc_now()), "note": note},
        ]}
        write_json_atomic(self.run_dir / "run_status.json", status)
        self.status = status

    def mark_phase(self, name: str, **fields: Any) -> None:
        self.manifest["phases"][name] = {**fields, "at_utc": iso(utc_now())}
        write_json_atomic(self.run_dir / "manifest.json", self.manifest)

    def add_error(self, message: str) -> None:
        self.manifest["errors"].append(scrub(message))
        write_json_atomic(self.run_dir / "manifest.json", self.manifest)

    def add_limitation(self, message: str) -> None:
        self.manifest["limitations"].append(message)
        write_json_atomic(self.run_dir / "manifest.json", self.manifest)



def effective_container_resources(records: Mapping[str, Any]) -> dict:
    """Extrai somente metadados permitidos do inventário Docker autorizado."""
    if not records:
        raise ResultsError("Inventário de recursos vazio.")
    images, limits = {}, {}
    for service, row in records.items():
        image = row.get("Image")
        container_id = row.get("Id")
        host = row["HostConfig"]
        if not isinstance(image, str) or not image or not isinstance(container_id, str) or not container_id:
            raise ResultsError(f"Identidade de recurso ausente: {service}")
        cpu, memory = host.get("NanoCpus"), host.get("Memory")
        if any(type(value) is not int or value < 0 for value in (cpu, memory)):
            raise ResultsError(f"Limites de recursos inválidos: {service}")
        images[service] = image
        limits[service] = {
            "container_id": container_id,
            "nano_cpus": cpu,
            "memory_bytes": memory,
            "memory_swap_bytes": host.get("MemorySwap"),
            "cpu_quota": host.get("CpuQuota"),
            "cpu_period": host.get("CpuPeriod"),
            "cpuset_cpus": host.get("CpusetCpus"),
        }
    return {"images": images, "resource_limits": limits}
