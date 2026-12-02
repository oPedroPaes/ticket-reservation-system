from pathlib import Path

import pytest

from tests.experiment.config import (
    ConfigError, ContractParams, build_config, load_profiles, parse_env_file,
    parse_profile, select_scenario,
)

ROOT = Path(__file__).resolve().parents[3]
PROFILES = ROOT / "tests" / "config" / "experiment_profiles.yaml"

ENV = {
    "LOAD_SEED": "2026", "CLIENT_TIMEOUT_S": "10", "POLL_INTERVAL_MS": "100",
    "POLL_TIMEOUT_S": "90", "E2E_SAMPLE_RATE": "1.0",
    "PAYMENT_SEED": "7f3a9c2e81d64b05",
    "IDEMPOTENCY_NAMESPACE": "b981123e-5105-4e08-9621-fb457670a1d0",
}


@pytest.fixture()
def contract():
    return ContractParams.from_env_values(ENV)


@pytest.fixture()
def profiles(contract):
    return load_profiles(PROFILES, contract)


def base(**over):
    raw = dict(kind="performance", users=50, ramp_per_s=10, warmup_s=30, steady_s=120,
               events=1, contention="high", quantity_min=1, quantity_max=4, wait_ms=100,
               catalog_ratio=5, repetitions=5)
    raw.update(over)
    return raw


def test_contract_values(contract):
    assert contract.load_seed == 2026 and contract.poll_timeout_s == 90
    assert contract.seed_for_repetition(3) == 2029
    with pytest.raises(ConfigError):
        contract.seed_for_repetition(-1)


@pytest.mark.parametrize("key,value", [
    ("LOAD_SEED", "x"), ("POLL_INTERVAL_MS", "0"), ("E2E_SAMPLE_RATE", "1.5"),
    ("CLIENT_TIMEOUT_S", "-1"), ("PAYMENT_SEED", ""),
    ("CLIENT_TIMEOUT_S", "nan"), ("CLIENT_TIMEOUT_S", "inf"),
    ("POLL_TIMEOUT_S", "nan"), ("POLL_TIMEOUT_S", "inf"),
])
def test_contract_rejects_invalid(key, value):
    with pytest.raises(ConfigError):
        ContractParams.from_env_values({**ENV, key: value})


def test_contract_missing_key():
    env = dict(ENV); del env["PAYMENT_SEED"]
    with pytest.raises(ConfigError, match="ausentes"):
        ContractParams.from_env_values(env)


def test_parse_env_file(tmp_path):
    f = tmp_path / "e.env"
    f.write_text("# c\nA=1\n\nB = 'x'\n")
    assert parse_env_file(f) == {"A": "1", "B": "x"}
    f.write_text("semigual\n")
    with pytest.raises(ConfigError):
        parse_env_file(f)


def test_all_shipped_profiles_load_and_are_not_official(profiles):
    assert len(profiles) == 17
    assert all(p.status == "proposed" and not p.official_ready for p in profiles.values())
    assert profiles["perf_u500_high"].ramp_duration_s == 50
    assert profiles["perf_u500_low"].events == 10
    assert profiles["perf_u200_high"].pending_calibration == ["capacity", "price"]
    assert profiles["finite_u500"].pending_calibration == []
    assert profiles["fault_http_duplicate"].fault.duplicate_rate == 0.10


def test_contract_override_forbidden(contract):
    with pytest.raises(ConfigError, match="contratuais"):
        parse_profile("p", base(poll_timeout_s=30), contract)
    with pytest.raises(ConfigError, match="contratuais"):
        parse_profile("p", base(LOAD_SEED=1), contract)


@pytest.mark.parametrize("over", [
    dict(users=0), dict(users=True), dict(ramp_per_s=0), dict(steady_s=0),
    dict(warmup_s=-1), dict(kind="x"), dict(contention="mid"), dict(events=10),
    dict(quantity_min=5), dict(quantity_max=101), dict(wait_ms=-1),
    dict(repetitions=0), dict(capacity=0), dict(price="10.001"), dict(price=10),
    dict(price="-1.00"), dict(status="final"),
    dict(capacity=1000, price="100000000.00"),   # F3
    dict(fault={"name": "redis_restart", "inject_at_s": 30, "duration_s": 10}),  # fault em perf
])
def test_invalid_profiles(contract, over):
    with pytest.raises(ConfigError):
        parse_profile("p", base(**over), contract)


def test_finite_stock_requires_capacity(contract):
    with pytest.raises(ConfigError, match="finite_stock"):
        parse_profile("p", base(kind="finite_stock"), contract)
    p = parse_profile("p", base(kind="finite_stock", capacity=1000, price="100.00"), contract)
    assert p.pending_calibration == []


def test_fault_rules(contract):
    f = base(kind="fault", steady_s=180)
    with pytest.raises(ConfigError, match="exige bloco fault"):
        parse_profile("p", f, contract)
    with pytest.raises(ConfigError, match="desconhecida"):
        parse_profile("p", {**f, "fault": {"name": "x", "inject_at_s": 1}}, contract)
    with pytest.raises(ConfigError, match="duplicate"):
        parse_profile("p", {**f, "fault": {"name": "http_duplicate", "inject_at_s": 30}}, contract)
    with pytest.raises(ConfigError, match="so valem"):
        parse_profile("p", {**f, "fault": {"name": "app_kill", "inject_at_s": 30,
                                           "duration_s": 5, "duplicate_rate": 0.1}}, contract)
    with pytest.raises(ConfigError, match="margem"):
        parse_profile("p", {**f, "fault": {"name": "app_kill", "inject_at_s": 150,
                                           "duration_s": 40}}, contract)


def test_build_config_scenario_applicability(profiles, contract):
    cfg = build_config(scenario="C", profile_name="fault_broker_offline",
                       profiles=profiles, contract=contract, repetition=2)
    assert cfg.load_seed == 2028
    with pytest.raises(ConfigError, match="nao se aplica"):
        build_config(scenario="A", profile_name="fault_redis_restart",
                     profiles=profiles, contract=contract)
    with pytest.raises(ConfigError, match="nao se aplica"):
        build_config(scenario="B", profile_name="fault_amqp_duplicate",
                     profiles=profiles, contract=contract)
    for s in "ABC":
        build_config(scenario=s, profile_name="perf_u50_low", profiles=profiles, contract=contract)
    with pytest.raises(ConfigError, match="repeticao"):
        build_config(scenario="A", profile_name="fault_app_kill",
                     profiles=profiles, contract=contract, repetition=3)
    with pytest.raises(ConfigError, match="desconhecido"):
        build_config(scenario="A", profile_name="nope", profiles=profiles, contract=contract)
    with pytest.raises(ConfigError, match="cenario"):
        build_config(scenario="D", profile_name="perf_u50_low", profiles=profiles, contract=contract)


def test_select_scenario():
    assert select_scenario({"SCENARIO": "B"}) == "B"
    for bad in ({}, {"SCENARIO": "b"}, {"SCENARIO": "AB"}):
        with pytest.raises(ConfigError):
            select_scenario(bad)


def test_load_profiles_bad_file(tmp_path, contract):
    f = tmp_path / "p.yaml"
    f.write_text("other: 1\n")
    with pytest.raises(ConfigError):
        load_profiles(f, contract)
    f.write_text("profiles: {}\n")
    with pytest.raises(ConfigError):
        load_profiles(f, contract)


def test_real_common_env_is_compatible():
    env = ROOT / "common.env"
    assert env.is_file(), "Project common.env is missing"
    c = ContractParams.from_env_file(env)
    assert c.payment_seed == "7f3a9c2e81d64b05" and c.poll_timeout_s == 90
