import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

from tests.experiment.config import ContractParams, build_config, load_profiles
from tests.experiment.manifest import (
    ResultsError, RunRecorder, build_manifest, create_run_dir, make_run_id, scrub,
    write_json_atomic,
)
from tests.unit.experiment.test_config import ENV, PROFILES

NOW = datetime(2026, 12, 1, 3, 4, 5, tzinfo=timezone.utc)


@pytest.fixture()
def cfg():
    c = ContractParams.from_env_values(ENV)
    return build_config(scenario="B", profile_name="perf_u50_high",
                        profiles=load_profiles(PROFILES, c), contract=c, repetition=1)


def test_run_id_and_manifest(cfg, tmp_path):
    rid = make_run_id(cfg, NOW, "ab12")
    assert rid == "20261201T030405Z-B-perf_u50_high-r1-ab12"
    m = build_manifest(cfg, rid, created_at=NOW, system_commit=None, infra_commit="abc")
    assert m["seeds"] == {"load_seed": 2027, "payment_seed": "7f3a9c2e81d64b05"}
    assert m["system_commit"] is None and m["hardware"] is None   # nunca inventado
    assert m["official"] is False and m["pending_calibration"] == ["capacity", "price"]
    assert m["created_at_utc"] == "2026-12-01T03:04:05.000Z"


def test_no_overwrite_and_no_absolute_paths(cfg, tmp_path):
    rid = make_run_id(cfg, NOW, "ab12")
    d = create_run_dir(tmp_path, rid)
    assert (d / "logs").is_dir()
    with pytest.raises(ResultsError):
        create_run_dir(tmp_path, rid)
    with pytest.raises(ResultsError):
        create_run_dir(tmp_path, "../x")
    rec = RunRecorder(d, build_manifest(cfg, rid, created_at=NOW, system_commit="s", infra_commit="i"))
    with pytest.raises(ResultsError):
        RunRecorder(d, {})  # manifest.json ja existe
    rec.write_config_snapshot({"results": Path("/home/me/x"), "db_password": "p",
                               "dsn": "postgresql://u:pw@h/db"})
    snap = json.loads((d / "config_snapshot.json").read_text())
    assert snap["results"] == "x" and snap["db_password"] == "[REDACTED]"
    assert "pw" not in snap["dsn"]
    with pytest.raises(ResultsError):
        rec.write_config_snapshot({})


def test_status_machine(cfg, tmp_path):
    d = create_run_dir(tmp_path, "r1")
    rec = RunRecorder(d, build_manifest(cfg, "r1", created_at=NOW, system_commit=None, infra_commit=None))
    rec.set_state("preparing"); rec.set_state("running"); rec.mark_phase("measure_start", offset_s=80)
    rec.add_error("falha x user:pw@h"); rec.add_limitation("laco fechado")
    rec.set_state("failed", "ex")
    with pytest.raises(ResultsError):
        rec.set_state("running")
    with pytest.raises(ResultsError):
        RunRecorder(create_run_dir(tmp_path, "r2"), {}).set_state("bogus")
    st = json.loads((d / "run_status.json").read_text())
    assert [h["state"] for h in st["history"]] == ["created", "preparing", "running", "failed"]
    mf = json.loads((d / "manifest.json").read_text())
    assert mf["phases"]["measure_start"]["offset_s"] == 80 and mf["limitations"] == ["laco fechado"]


def test_scrub_and_atomic(tmp_path):
    assert scrub({"a": {"api_key": 1, "idempotency_key": "k"}})["a"]["api_key"] == "[REDACTED]"
    p = tmp_path / "x.json"
    write_json_atomic(p, {"a": 1}); write_json_atomic(p, {"a": 2})
    with pytest.raises(ResultsError):
        write_json_atomic(p, {}, overwrite=False)
    assert json.loads(p.read_text()) == {"a": 2}
    assert not list(tmp_path.glob("*.tmp*"))



def test_effective_resources_omit_secrets_and_preserve_limits():
    from tests.experiment.manifest import effective_container_resources

    records = {"app": {"Image": "sha256:abc", "Id": "container",
                       "Config": {"Env": ["PASSWORD=secret"]},
                       "HostConfig": {"NanoCpus": 1000000000, "Memory": 2000000000}}}
    result = effective_container_resources(records)
    assert result["images"] == {"app": "sha256:abc"}
    assert result["resource_limits"]["app"]["nano_cpus"] == 1000000000
    assert result["resource_limits"]["app"]["memory_bytes"] == 2000000000
    assert result["resource_limits"]["app"]["memory_swap_bytes"] is None
    assert "secret" not in str(result)


@pytest.mark.parametrize("value", [None, -1, True, "100"])
def test_invalid_resource_limits(value):
    from tests.experiment.manifest import effective_container_resources

    with pytest.raises(ResultsError):
        effective_container_resources({"app": {"Image": "image", "Id": "container",
                                              "HostConfig": {"NanoCpus": value, "Memory": 0}}})
