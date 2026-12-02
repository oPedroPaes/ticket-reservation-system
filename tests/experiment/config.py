"""E1a - Configuracao e validacao de perfis experimentais.

Fonte dos parametros contratuais: common.env (CTC v0.9 secao 11.2). Perfis
(tests/config/experiment_profiles.yaml) so podem definir parametros de
experimento; qualquer tentativa de sobrescrever parametro contratual e erro.
Todos os valores de perfil sao PROPOSTOS (Testes v0.4) ate aprovacao/piloto.
"""

from __future__ import annotations

import math
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Mapping

SCENARIOS = ("A", "B", "C")
PROFILE_KINDS = ("performance", "finite_stock", "fault")
CONTENTION = {"high": 1, "low": 10}  # numero de eventos por nivel
FAULTS = {
    # nome: cenarios aplicaveis (CTC secao 13)
    "http_duplicate": ("A", "B", "C"),
    "payment_slow": ("A", "B", "C"),
    "payment_unavailable": ("A", "B", "C"),
    "app_kill": ("A", "B", "C"),
    "postgres_restart": ("A", "B", "C"),
    "redis_restart": ("B", "C"),
    "payment_worker_down": ("C",),
    "amqp_duplicate": ("C",),
    "broker_offline": ("C",),
}
MAX_QUANTITY = 100  # QA-1

# Parametros contratuais lidos de common.env: perfis nao podem redefini-los.
CONTRACT_KEYS = (
    "LOAD_SEED",
    "CLIENT_TIMEOUT_S",
    "POLL_INTERVAL_MS",
    "POLL_TIMEOUT_S",
    "E2E_SAMPLE_RATE",
    "PAYMENT_SEED",
    "IDEMPOTENCY_NAMESPACE",
)
_CONTRACT_NAMES = {k.lower() for k in CONTRACT_KEYS}


class ConfigError(ValueError):
    """Configuracao invalida; deve impedir qualquer acao do runner."""


# --------------------------------------------------------------------------
# common.env
# --------------------------------------------------------------------------

def parse_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for number, raw in enumerate(Path(path).read_text(encoding="utf-8").splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if "=" not in line:
            raise ConfigError(f"{path}:{number}: linha invalida")
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip().strip('"').strip("'")
    return values


@dataclass(frozen=True, slots=True)
class ContractParams:
    load_seed: int
    client_timeout_s: float
    poll_interval_ms: int
    poll_timeout_s: float
    e2e_sample_rate: float
    payment_seed: str
    idempotency_namespace: str

    @classmethod
    def from_env_values(cls, env: Mapping[str, str]) -> "ContractParams":
        missing = [k for k in CONTRACT_KEYS if k not in env]
        if missing:
            raise ConfigError(f"parametros contratuais ausentes: {missing}")
        try:
            params = cls(
                load_seed=int(env["LOAD_SEED"]),
                client_timeout_s=float(env["CLIENT_TIMEOUT_S"]),
                poll_interval_ms=int(env["POLL_INTERVAL_MS"]),
                poll_timeout_s=float(env["POLL_TIMEOUT_S"]),
                e2e_sample_rate=float(env["E2E_SAMPLE_RATE"]),
                payment_seed=env["PAYMENT_SEED"],
                idempotency_namespace=env["IDEMPOTENCY_NAMESPACE"],
            )
        except ValueError as exc:
            raise ConfigError(f"parametro contratual invalido: {exc}") from exc
        if any(
            not math.isfinite(value) or value <= 0
            for value in (params.client_timeout_s, params.poll_timeout_s)
        ):
            raise ConfigError("timeouts devem ser finitos e positivos")
        if params.poll_interval_ms <= 0:
            raise ConfigError("POLL_INTERVAL_MS deve ser positivo")
        if not 0.0 <= params.e2e_sample_rate <= 1.0:
            raise ConfigError("E2E_SAMPLE_RATE fora de [0, 1]")
        if not params.payment_seed or not params.idempotency_namespace:
            raise ConfigError("seed/namespace vazios")
        return params

    @classmethod
    def from_env_file(cls, path: Path) -> "ContractParams":
        return cls.from_env_values(parse_env_file(path))

    def seed_for_repetition(self, repetition: int) -> int:
        """CTC 11.2: repeticao r (a partir de 0) usa LOAD_SEED + r."""
        if repetition < 0:
            raise ConfigError("repeticao deve ser >= 0")
        return self.load_seed + repetition


# --------------------------------------------------------------------------
# Perfis
# --------------------------------------------------------------------------

@dataclass(frozen=True, slots=True)
class FaultSpec:
    name: str
    inject_at_s: float            # relativo ao inicio da carga estavel (t=0)
    duration_s: float | None      # nominal; None para intervencao pontual
    duplicate_rate: float | None = None     # so http_duplicate
    duplicate_window_s: float | None = None

    @property
    def applies_to(self) -> tuple[str, ...]:
        return FAULTS[self.name]


@dataclass(frozen=True, slots=True)
class LoadProfile:
    name: str
    kind: str
    users: int
    ramp_per_s: float
    warmup_s: float
    steady_s: float
    events: int
    contention: str
    quantity_min: int
    quantity_max: int
    wait_ms: int
    catalog_ratio: int            # 1 consulta de catalogo a cada N compras (0 = nunca)
    repetitions: int
    capacity: int | None          # None = a calibrar no piloto
    price: str | None             # string decimal; None = a calibrar
    fault: FaultSpec | None = None
    status: str = "proposed"      # proposed | approved
    drain_deadline_s: float = 90.0

    @property
    def ramp_duration_s(self) -> float:
        return math.ceil(self.users / self.ramp_per_s)

    @property
    def pending_calibration(self) -> list[str]:
        pending = []
        if self.capacity is None:
            pending.append("capacity")
        if self.price is None:
            pending.append("price")
        return pending

    @property
    def official_ready(self) -> bool:
        """Falso enquanto proposta ou com valores a calibrar no piloto."""
        return self.status == "approved" and not self.pending_calibration

    def applies_to(self, scenario: str) -> bool:
        return self.fault is None or scenario in self.fault.applies_to


def _require(mapping: Mapping[str, Any], key: str, where: str) -> Any:
    if key not in mapping:
        raise ConfigError(f"{where}: campo obrigatorio ausente: {key}")
    return mapping[key]


def _number(value: Any, where: str, *, minimum: float, exclusive: bool = False) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ConfigError(f"{where}: numero esperado, recebido {value!r}")
    if not math.isfinite(value):
        raise ConfigError(f"{where}: valor nao finito")
    if value < minimum or (exclusive and value == minimum):
        raise ConfigError(f"{where}: valor {value} fora do limite ({minimum})")
    return float(value)


def _integer(value: Any, where: str, *, minimum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ConfigError(f"{where}: inteiro esperado, recebido {value!r}")
    if value < minimum:
        raise ConfigError(f"{where}: valor {value} < {minimum}")
    return value


def _parse_fault(raw: Mapping[str, Any], where: str) -> FaultSpec:
    name = _require(raw, "name", where)
    if name not in FAULTS:
        raise ConfigError(f"{where}: falha desconhecida {name!r}")
    inject = _number(_require(raw, "inject_at_s", where), f"{where}.inject_at_s", minimum=0)
    duration = raw.get("duration_s")
    if duration is not None:
        duration = _number(duration, f"{where}.duration_s", minimum=0, exclusive=True)
    rate = raw.get("duplicate_rate")
    window = raw.get("duplicate_window_s")
    if name == "http_duplicate":
        if rate is None or window is None:
            raise ConfigError(f"{where}: http_duplicate exige duplicate_rate e duplicate_window_s")
        rate = _number(rate, f"{where}.duplicate_rate", minimum=0, exclusive=True)
        if rate > 1:
            raise ConfigError(f"{where}: duplicate_rate > 1")
        window = _number(window, f"{where}.duplicate_window_s", minimum=0, exclusive=True)
    elif rate is not None or window is not None:
        raise ConfigError(f"{where}: campos de duplicata so valem para http_duplicate")
    return FaultSpec(name, inject, duration, rate, window)


def parse_profile(name: str, raw: Mapping[str, Any], contract: ContractParams) -> LoadProfile:
    where = f"perfil {name!r}"
    if not isinstance(raw, Mapping):
        raise ConfigError(f"{where}: mapeamento esperado")
    clash = sorted(k for k in raw if str(k).lower() in _CONTRACT_NAMES)
    if clash:
        raise ConfigError(f"{where}: parametros contratuais nao podem ser sobrescritos: {clash}")

    kind = _require(raw, "kind", where)
    if kind not in PROFILE_KINDS:
        raise ConfigError(f"{where}: kind invalido {kind!r}")
    contention = _require(raw, "contention", where)
    if contention not in CONTENTION:
        raise ConfigError(f"{where}: contention invalida {contention!r}")
    events = _integer(_require(raw, "events", where), f"{where}.events", minimum=1)
    if kind != "finite_stock" and events != CONTENTION[contention]:
        raise ConfigError(
            f"{where}: contention {contention!r} exige {CONTENTION[contention]} evento(s), recebido {events}"
        )
    users = _integer(_require(raw, "users", where), f"{where}.users", minimum=1)
    ramp = _number(_require(raw, "ramp_per_s", where), f"{where}.ramp_per_s", minimum=0, exclusive=True)
    warmup = _number(_require(raw, "warmup_s", where), f"{where}.warmup_s", minimum=0)
    steady = _number(_require(raw, "steady_s", where), f"{where}.steady_s", minimum=0, exclusive=True)
    qmin = _integer(_require(raw, "quantity_min", where), f"{where}.quantity_min", minimum=1)
    qmax = _integer(_require(raw, "quantity_max", where), f"{where}.quantity_max", minimum=1)
    if qmin > qmax or qmax > MAX_QUANTITY:
        raise ConfigError(f"{where}: quantidade deve satisfazer 1 <= min <= max <= {MAX_QUANTITY}")
    wait = _integer(_require(raw, "wait_ms", where), f"{where}.wait_ms", minimum=0)
    catalog = _integer(_require(raw, "catalog_ratio", where), f"{where}.catalog_ratio", minimum=0)
    reps = _integer(_require(raw, "repetitions", where), f"{where}.repetitions", minimum=1)

    capacity = raw.get("capacity")
    if capacity is not None:
        capacity = _integer(capacity, f"{where}.capacity", minimum=1)
    price = raw.get("price")
    if price is not None:
        if not isinstance(price, str):
            raise ConfigError(f"{where}: price deve ser string decimal")
        _check_price(price, where)
    if kind == "finite_stock" and capacity is None:
        raise ConfigError(f"{where}: finite_stock exige capacity definida (esgotamento intencional)")
    if capacity is not None and price is not None:
        _check_f3(capacity, price, where)

    fault = None
    if "fault" in raw and raw["fault"] is not None:
        fault = _parse_fault(raw["fault"], f"{where}.fault")
    if kind == "fault" and fault is None:
        raise ConfigError(f"{where}: kind=fault exige bloco fault")
    if kind != "fault" and fault is not None:
        raise ConfigError(f"{where}: bloco fault so e permitido em kind=fault")
    if fault is not None:
        end = fault.inject_at_s + (fault.duration_s or fault.duplicate_window_s or 0)
        if end >= steady:
            raise ConfigError(
                f"{where}: falha termina em {end}s, sem margem dentro da carga estavel ({steady}s)"
            )

    status = raw.get("status", "proposed")
    if status not in ("proposed", "approved"):
        raise ConfigError(f"{where}: status invalido {status!r}")
    drain = _number(
        raw.get("drain_deadline_s", contract.poll_timeout_s),
        f"{where}.drain_deadline_s",
        minimum=0,
        exclusive=True,
    )
    return LoadProfile(
        name=name, kind=kind, users=users, ramp_per_s=ramp, warmup_s=warmup, steady_s=steady,
        events=events, contention=contention, quantity_min=qmin, quantity_max=qmax,
        wait_ms=wait, catalog_ratio=catalog, repetitions=reps, capacity=capacity, price=price,
        fault=fault, status=status, drain_deadline_s=drain,
    )


def _check_price(price: str, where: str) -> None:
    from decimal import Decimal, InvalidOperation

    try:
        value = Decimal(price)
    except InvalidOperation as exc:
        raise ConfigError(f"{where}: price invalido {price!r}") from exc
    if not value.is_finite() or value < 0 or value != value.quantize(Decimal("0.01")):
        raise ConfigError(f"{where}: price deve ser >= 0 com no maximo 2 casas")


def _check_f3(capacity: int, price: str, where: str) -> None:
    """Regra F3 do CTC: min(capacity, 100) * price <= 9999999999.99."""
    from decimal import Decimal

    if Decimal(min(capacity, MAX_QUANTITY)) * Decimal(price) > Decimal("9999999999.99"):
        raise ConfigError(f"{where}: violacao da regra F3 (capacidade x preco)")


# --------------------------------------------------------------------------
# Carregamento
# --------------------------------------------------------------------------

def select_scenario(env: Mapping[str, str] | None = None) -> str:
    scenario = (env if env is not None else os.environ).get("SCENARIO", "")
    if scenario not in SCENARIOS:
        raise ConfigError(f"SCENARIO deve ser um de {SCENARIOS}, recebido {scenario!r}")
    return scenario


def load_profiles(path: Path, contract: ContractParams) -> dict[str, LoadProfile]:
    import yaml  # PyYAML ja consta em constraints.txt

    data = yaml.safe_load(Path(path).read_text(encoding="utf-8"))
    if not isinstance(data, Mapping) or "profiles" not in data:
        raise ConfigError(f"{path}: chave 'profiles' ausente")
    raw_profiles = data["profiles"]
    if not isinstance(raw_profiles, Mapping) or not raw_profiles:
        raise ConfigError(f"{path}: 'profiles' vazio ou invalido")
    return {name: parse_profile(name, raw, contract) for name, raw in raw_profiles.items()}


@dataclass(frozen=True, slots=True)
class ExperimentConfig:
    scenario: str
    profile: LoadProfile
    contract: ContractParams
    repetition: int = 0
    extra: dict[str, Any] = field(default_factory=dict)

    @property
    def load_seed(self) -> int:
        return self.contract.seed_for_repetition(self.repetition)


def build_config(
    *,
    scenario: str,
    profile_name: str,
    profiles: Mapping[str, LoadProfile],
    contract: ContractParams,
    repetition: int = 0,
) -> ExperimentConfig:
    if scenario not in SCENARIOS:
        raise ConfigError(f"cenario invalido {scenario!r}")
    if profile_name not in profiles:
        raise ConfigError(f"perfil desconhecido {profile_name!r}")
    profile = profiles[profile_name]
    if not profile.applies_to(scenario):
        raise ConfigError(
            f"perfil {profile_name!r} nao se aplica ao cenario {scenario} "
            f"(falha {profile.fault.name} so em {profile.fault.applies_to})"
        )
    if not 0 <= repetition < profile.repetitions:
        raise ConfigError(f"repeticao {repetition} fora de [0, {profile.repetitions})")
    contract.seed_for_repetition(repetition)
    return ExperimentConfig(scenario, profile, contract, repetition)
