"""Autorização explícita de uma rodada oficial após o freeze experimental."""
from __future__ import annotations

import hashlib
import json
import platform
from pathlib import Path

from .config import ConfigError

FROZEN_PROFILES = "tests/config/experiment_profiles_frozen.yaml"


def authorize_official(cfg, params, freeze_path, metadata, *, root: Path, host=None):
    """Valida a aprovação registrada; não altera parâmetros ou evidências."""
    def require(condition, message):
        if not condition:
            raise ConfigError(message)

    require(freeze_path is not None, "Official execution blocked until experimental freeze")
    raw = Path(freeze_path).read_bytes()
    freeze = json.loads(raw)
    approvers = freeze.get("approved_by", [])
    require(freeze.get("approved") is True and isinstance(approvers, list)
            and len(approvers) == 2 and all(isinstance(v, str) and v.strip() for v in approvers)
            and len(set(approvers)) == 2, "Freeze sem aprovação explícita dos dois autores")
    require(not metadata["dirty"] and freeze.get("commit") == metadata["head"],
            "Commit ou árvore de trabalho divergente do freeze")
    require(cfg.profile.official_ready, "Perfil não aprovado ou não calibrado")
    require(params["capacity"] == cfg.profile.capacity and params["price"] == cfg.profile.price,
            "Parâmetros divergem do perfil congelado")
    require(not params["pending_parameters"], "Parâmetros pendentes")
    frozen_hash = hashlib.sha256((root / FROZEN_PROFILES).read_bytes()).hexdigest()
    require(freeze.get("profiles_sha256") == frozen_hash, "Perfis divergentes do freeze")
    key = (cfg.profile.name, cfg.repetition, cfg.scenario)
    matches = [r for r in freeze.get("runs", [])
               if (r.get("profile"), r.get("repetition"), r.get("scenario")) == key]
    require(len(matches) == 1, "Rodada ausente ou duplicada no freeze")
    row = matches[0]
    node = host if host is not None else platform.node()
    require(row.get("host") == node, "Host não autorizado para a rodada")
    require(row.get("load_seed") == cfg.load_seed, "Semente divergente do freeze")
    require(row.get("duplicate_count") == params["duplicate_count"],
            "Quantidade de duplicatas divergente do freeze")
    return {"sha256": hashlib.sha256(raw).hexdigest(), "host": node,
            "block": row["block"], "position": row["position"]}
