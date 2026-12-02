import hashlib
import json
from dataclasses import replace

import pytest

from tests.experiment.config import ConfigError, ContractParams, build_config, load_profiles
from tests.experiment.freeze import FROZEN_PROFILES, authorize_official
from tests.unit.experiment.test_config import ENV, PROFILES


@pytest.fixture
def frozen(tmp_path):
    contract = ContractParams.from_env_values(ENV)
    cfg = build_config(scenario="A", profile_name="perf_u50_high",
                       profiles=load_profiles(PROFILES, contract), contract=contract)
    cfg = replace(cfg, profile=replace(cfg.profile, capacity=100000, price="100.00", status="approved"))
    path = tmp_path / FROZEN_PROFILES
    path.parent.mkdir(parents=True)
    path.write_text("frozen")
    params = {"capacity": 100000, "price": "100.00", "duplicate_count": None, "pending_parameters": []}
    meta = {"head": "a" * 40, "dirty": False}
    plan = {"approved": True, "approved_by": ["autor1", "autor2"], "commit": meta["head"],
            "profiles_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            "runs": [{"profile": cfg.profile.name, "repetition": 0, "scenario": "A", "host": "host1",
                      "load_seed": 2026, "duplicate_count": None, "block": 0, "position": 0}]}
    fp = tmp_path / "freeze.json"
    return cfg, params, meta, plan, fp


def check(frozen):
    cfg, params, meta, plan, fp = frozen
    fp.write_text(json.dumps(plan))
    return authorize_official(cfg, params, fp, meta, root=fp.parent, host="host1")


def test_freeze_approved(frozen):
    assert check(frozen)["host"] == "host1"


@pytest.mark.parametrize("key,value", [("approved", False), ("approved_by", ["a", "a"]),
                                        ("commit", "wrong"), ("profiles_sha256", "wrong"), ("runs", [])])
def test_freeze_rejects_invalid_plan(frozen, key, value):
    frozen[3][key] = value
    with pytest.raises(ConfigError):
        check(frozen)


@pytest.mark.parametrize("key,value", [("host", "wrong"), ("load_seed", 7), ("duplicate_count", 20)])
def test_freeze_rejects_mismatched_run(frozen, key, value):
    frozen[3]["runs"][0][key] = value
    with pytest.raises(ConfigError):
        check(frozen)


def test_freeze_rejects_dirty(frozen):
    frozen[2]["dirty"] = True
    with pytest.raises(ConfigError):
        check(frozen)


def test_freeze_rejects_override(frozen):
    frozen[1]["capacity"] = 42
    with pytest.raises(ConfigError):
        check(frozen)
