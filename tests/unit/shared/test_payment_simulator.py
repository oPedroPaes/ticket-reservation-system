from __future__ import annotations

import asyncio
import dataclasses
import hashlib
import random
import time
import types
import uuid
from decimal import (
    ROUND_DOWN,
    Context,
    Decimal,
    Inexact,
    InvalidOperation,
    Overflow,
    Rounded,
    localcontext,
)
from fractions import Fraction

import pytest

from shared.payment import simulator
from shared.payment.simulator import (
    PaymentConfig,
    PaymentFaultMode,
    PaymentOutcome,
    PaymentPlan,
    PaymentSimulationError,
    PaymentTimeoutError,
    PaymentUnavailableError,
    plan_payment,
    simulate_payment,
)


DEFAULT_SEED = "7f3a9c2e81d64b05"
CTC_RATE = Decimal("0.90")
CTC_LAT_MIN = 50
CTC_LAT_MAX = 250
CTC_TIMEOUT = 2000

TWO_128 = 1 << 128

RID_PROMPT = uuid.UUID("46dce83f-a4f7-5e6e-8037-38f2e9bb356e")


def rid(n: int) -> uuid.UUID:

    return uuid.UUID(f"00000000-0000-0000-0000-{n:012d}")


def standard_config(**overrides) -> PaymentConfig:

    params = dict(
        seed=DEFAULT_SEED,
        approval_rate=CTC_RATE,
        latency_min_ms=CTC_LAT_MIN,
        latency_max_ms=CTC_LAT_MAX,
        timeout_ms=CTC_TIMEOUT,
    )
    params.update(overrides)
    return PaymentConfig(**params)


def reference_plan(
    seed: str,
    reservation_id: str,
    rate: Fraction,
    lat_min: int,
    lat_max: int,
) -> tuple[str, int]:


    hex_digest = hashlib.sha256(
        (seed + ":" + reservation_id).encode("utf-8")
    ).hexdigest()
    assert len(hex_digest) == 64
    approval = int(hex_digest[:32], 16)
    latency = int(hex_digest[32:], 16)
    outcome = (
        "APPROVED" if Fraction(approval, TWO_128) < rate else "REJECTED"
    )
    width = lat_max - lat_min + 1
    return outcome, lat_min + (latency * width) // TWO_128


def digest_for(approval: int, latency: int) -> bytes:

    return approval.to_bytes(16, "big") + latency.to_bytes(16, "big")


class _FakeSha256:
    def __init__(self, raw: bytes) -> None:
        self._raw = raw

    def digest(self) -> bytes:
        return self._raw


def force_digest(monkeypatch, raw: bytes) -> list[bytes]:

    seen: list[bytes] = []

    def fake_sha256(payload: bytes = b"", **_kw):
        seen.append(payload)
        return _FakeSha256(raw)

    monkeypatch.setattr(
        simulator, "hashlib", types.SimpleNamespace(sha256=fake_sha256)
    )
    return seen


REAL_SLEEP = asyncio.sleep
REAL_TIMEOUT = asyncio.timeout


class AsyncioSpy:


    def __init__(self, sleep_impl=None) -> None:
        self.sleep_calls: list[float] = []
        self.timeout_calls: list[float] = []
        self._sleep_impl = sleep_impl
        self.sleep_started = None

    async def sleep(self, delay):
        self.sleep_calls.append(delay)
        if self.sleep_started is not None:
            self.sleep_started.set()
        if self._sleep_impl is None:
            return None
        return await self._sleep_impl(delay)

    def timeout(self, delay):
        self.timeout_calls.append(delay)
        return REAL_TIMEOUT(delay)

    def install(self, monkeypatch) -> "AsyncioSpy":
        monkeypatch.setattr(
            simulator,
            "asyncio",
            types.SimpleNamespace(sleep=self.sleep, timeout=self.timeout),
        )
        return self


async def real_sleep(delay):
    await REAL_SLEEP(delay)


def fast_config(**overrides) -> PaymentConfig:

    params = dict(
        seed=DEFAULT_SEED,
        approval_rate=CTC_RATE,
        latency_min_ms=0,
        latency_max_ms=10,
        timeout_ms=60,
    )
    params.update(overrides)
    return PaymentConfig(**params)


def sample_ids(count: int, tag: str = "amostra") -> list[uuid.UUID]:

    return [
        uuid.UUID(hashlib.md5(f"{tag}-{i}".encode()).hexdigest())
        for i in range(count)
    ]


def test_default_config_numeric_values_match_ctc():
    cfg = PaymentConfig()
    assert cfg.approval_rate == Decimal("0.90")
    assert isinstance(cfg.approval_rate, Decimal)
    assert cfg.latency_min_ms == 50
    assert cfg.latency_max_ms == 250
    assert cfg.timeout_ms == 2000


def test_default_config_seed_matches_current_decision():
    assert PaymentConfig().seed == DEFAULT_SEED


def test_prompt_vectors_with_default_config_object():
    cfg = PaymentConfig()
    assert plan_payment(RID_PROMPT, cfg) == PaymentPlan(
        PaymentOutcome.APPROVED, 208
    )
    assert plan_payment(rid(1), cfg) == PaymentPlan(
        PaymentOutcome.REJECTED, 131
    )
    assert plan_payment(rid(2), cfg) == PaymentPlan(
        PaymentOutcome.APPROVED, 84
    )


def test_default_config_is_valid_and_self_consistent():
    cfg = PaymentConfig()
    assert cfg.latency_min_ms <= cfg.latency_max_ms < cfg.timeout_ms
    assert isinstance(cfg.seed, str) and cfg.seed


def test_config_is_immutable():
    cfg = standard_config()
    for name, value in (
        ("seed", "outra"),
        ("approval_rate", Decimal("0.5")),
        ("latency_min_ms", 1),
        ("latency_max_ms", 2),
        ("timeout_ms", 3),
    ):
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(cfg, name, value)
    with pytest.raises((AttributeError, TypeError)):
        cfg.novo_atributo = 1
    assert not hasattr(cfg, "novo_atributo")
    with pytest.raises(AttributeError):
        del cfg.seed
    assert not hasattr(cfg, "__dict__")


def test_config_equality_and_hash_follow_values():
    a, b = standard_config(), standard_config()
    assert a == b and hash(a) == hash(b)
    assert a != standard_config(seed="outra")
    assert len({a, b}) == 1


def test_replace_revalidates_through_post_init():
    cfg = standard_config()
    assert dataclasses.replace(cfg, timeout_ms=3000).timeout_ms == 3000
    with pytest.raises(ValueError):
        dataclasses.replace(cfg, latency_max_ms=cfg.timeout_ms)
    with pytest.raises(ValueError):
        dataclasses.replace(cfg, seed="")


@pytest.mark.parametrize(
    "seed", ["", None, 0, 123, 1.5, b"tcc", ["tcc"], ("tcc",), object()]
)
def test_invalid_seed_is_rejected(seed):
    with pytest.raises(ValueError):
        standard_config(seed=seed)


@pytest.mark.parametrize(
    "rate", ["0", "0.0", "0.5", "0.90", "1", "1.0", "0.000000000000000001"]
)
def test_valid_approval_rate_boundaries_are_accepted(rate):
    assert standard_config(approval_rate=Decimal(rate)).approval_rate == Decimal(
        rate
    )


@pytest.mark.parametrize(
    "rate",
    [
        "-0.0000000000000000000000001",
        "-1",
        "1.0000000000000000000000001",
        "1.01",
        "2",
        "1E+3",
        "-1E-400",
    ],
)
def test_approval_rate_outside_unit_interval_is_rejected(rate):
    with pytest.raises(ValueError):
        standard_config(approval_rate=Decimal(rate))


@pytest.mark.parametrize(
    "rate",
    ["NaN", "-NaN", "sNaN", "-sNaN", "Infinity", "-Infinity", "Inf"],
)
def test_non_finite_approval_rate_is_rejected(rate):
    with pytest.raises(ValueError):
        standard_config(approval_rate=Decimal(rate))


@pytest.mark.parametrize("ctx", [
    Context(prec=1),
    Context(prec=28, traps=[InvalidOperation, Overflow, Inexact, Rounded]),
])
def test_non_finite_rate_is_value_error_even_with_trapping_context(ctx):


    with localcontext(ctx):
        for raw in ("NaN", "sNaN", "Infinity", "-Infinity"):
            with pytest.raises(ValueError):
                standard_config(approval_rate=Decimal(raw))


@pytest.mark.parametrize(
    "rate",
    [0.9, 0.0, 1.0, 1, 0, "0.9", None, True, False, Fraction(9, 10), [0.9]],
)
def test_incompatible_approval_rate_types_are_rejected(rate):
    with pytest.raises(ValueError):
        standard_config(approval_rate=rate)


@pytest.mark.parametrize("field", ["latency_min_ms", "latency_max_ms",
                                   "timeout_ms"])
@pytest.mark.parametrize(
    "value", [True, False, 50.0, 1.5, "50", None, Decimal("50"), b"5"]
)
def test_integer_fields_reject_bool_and_non_int(field, value):
    with pytest.raises(ValueError):
        standard_config(**{field: value})


@pytest.mark.parametrize("value", [-1, -250, -(10**9)])
def test_negative_min_latency_is_rejected(value):
    with pytest.raises(ValueError):
        standard_config(latency_min_ms=value)


def test_negative_max_latency_is_rejected():
    with pytest.raises(ValueError):
        standard_config(latency_min_ms=0, latency_max_ms=-1)


@pytest.mark.parametrize("lat_min,lat_max", [(51, 50), (250, 0), (1, 0)])
def test_max_latency_below_min_is_rejected(lat_min, lat_max):
    with pytest.raises(ValueError):
        standard_config(latency_min_ms=lat_min, latency_max_ms=lat_max)


@pytest.mark.parametrize("timeout", [0, -1, -2000])
def test_non_positive_timeout_is_rejected(timeout):
    with pytest.raises(ValueError):
        standard_config(timeout_ms=timeout)


@pytest.mark.parametrize("timeout", [250, 249, 100, 1])
def test_timeout_not_above_max_latency_is_rejected(timeout):

    with pytest.raises(ValueError):
        standard_config(latency_max_ms=250, timeout_ms=timeout)


def test_timeout_just_above_max_latency_is_accepted():
    cfg = standard_config(latency_max_ms=250, timeout_ms=251)
    assert cfg.timeout_ms == 251


def test_equal_min_max_and_zero_latency_are_valid_configs():
    assert standard_config(latency_min_ms=7, latency_max_ms=7).latency_max_ms == 7
    zero = standard_config(latency_min_ms=0, latency_max_ms=0, timeout_ms=1)
    assert (zero.latency_min_ms, zero.latency_max_ms) == (0, 0)


def test_config_validation_is_independent_of_decimal_context():
    hostile = [
        Context(prec=1, rounding=ROUND_DOWN),
        Context(prec=3, Emax=5, Emin=-5),
        Context(prec=28, traps=[Inexact, Rounded, Overflow]),
    ]
    for ctx in hostile:
        with localcontext(ctx):
            assert standard_config().approval_rate == Decimal("0.90")
            with pytest.raises(ValueError):
                standard_config(approval_rate=Decimal("1.0000000000000000001"))


def test_error_messages_do_not_leak_the_seed():
    secret = "SEED-MUITO-SECRETA-123"
    with pytest.raises(ValueError) as info:
        PaymentConfig(seed=secret, latency_min_ms=-1)
    assert secret not in str(info.value)


def test_seed_that_cannot_be_utf8_encoded_is_rejected_by_config():
    with pytest.raises(ValueError):
        PaymentConfig(seed="\ud800abc")


PROMPT_VECTORS = [
    (RID_PROMPT, PaymentOutcome.APPROVED, 208),
    (rid(1), PaymentOutcome.REJECTED, 131),
    (rid(2), PaymentOutcome.APPROVED, 84),
]


EXTRA_VECTORS = [
    (rid(117), PaymentOutcome.APPROVED, 250),
    (rid(415), PaymentOutcome.APPROVED, 50),
    (rid(3), PaymentOutcome.APPROVED, 152),
    (rid(7), PaymentOutcome.APPROVED, 109),
    (rid(12), PaymentOutcome.APPROVED, 249),
    (rid(15), PaymentOutcome.APPROVED, 184),
    (rid(17), PaymentOutcome.APPROVED, 76),
    (rid(40), PaymentOutcome.APPROVED, 97),
    (
        uuid.UUID("ffffffff-ffff-ffff-ffff-ffffffffffff"),
        PaymentOutcome.APPROVED,
        65,
    ),
]


@pytest.mark.parametrize("reservation_id,outcome,latency",
                         PROMPT_VECTORS + EXTRA_VECTORS)
def test_fixed_vectors_with_default_seed(reservation_id, outcome, latency):
    plan = plan_payment(reservation_id, standard_config())
    assert plan == PaymentPlan(outcome, latency)

    assert reference_plan(
        DEFAULT_SEED, str(reservation_id), Fraction(9, 10), 50, 250
    ) == (outcome.value, latency)


def test_default_and_explicit_standard_config_produce_same_plan():
    assert plan_payment(RID_PROMPT, PaymentConfig()) == plan_payment(
        RID_PROMPT, standard_config()
    )


def test_vectors_with_other_seed_and_non_ascii_seed():
    other = standard_config(seed="outra-seed")
    assert plan_payment(rid(1), other) == PaymentPlan(
        PaymentOutcome.APPROVED, 153
    )
    unicode_seed = standard_config(seed="sêed-ç-€")
    assert plan_payment(rid(1), unicode_seed) == PaymentPlan(
        PaymentOutcome.APPROVED, 145
    )


def test_changing_seed_changes_reference_results():
    a, b = standard_config(), standard_config(seed="outra-seed")
    assert plan_payment(rid(1), a) != plan_payment(rid(1), b)
    ids = sample_ids(300)
    differing = sum(plan_payment(i, a) != plan_payment(i, b) for i in ids)
    assert differing > 250


def test_payload_is_seed_colon_canonical_uuid_in_utf8(monkeypatch):
    seen = force_digest(monkeypatch, digest_for(0, 0))
    plan_payment(RID_PROMPT, standard_config())
    plan_payment(uuid.UUID("46DCE83F-A4F7-5E6E-8037-38F2E9BB356E"),
                 standard_config(seed="sêed-ç-€"))
    assert seen == [
        b"7f3a9c2e81d64b05:46dce83f-a4f7-5e6e-8037-38f2e9bb356e",
        "sêed-ç-€:46dce83f-a4f7-5e6e-8037-38f2e9bb356e".encode("utf-8"),
    ]


def test_plan_is_repeatable_and_returns_value_object():
    cfg = standard_config()
    first = plan_payment(RID_PROMPT, cfg)
    for _ in range(50):
        assert plan_payment(RID_PROMPT, cfg) == first
    assert isinstance(first, PaymentPlan)
    assert isinstance(first.outcome, PaymentOutcome)
    assert type(first.latency_ms) is int
    with pytest.raises(dataclasses.FrozenInstanceError):
        first.latency_ms = 1


def test_equal_configs_built_separately_give_same_plan():
    ids = sample_ids(50)
    assert [plan_payment(i, standard_config()) for i in ids] == [
        plan_payment(i, standard_config()) for i in ids
    ]


def test_plan_matches_independent_oracle_on_many_ids_and_configs():
    configs = [
        standard_config(),
        standard_config(approval_rate=Decimal("0.5")),
        standard_config(approval_rate=Decimal("0.123456789")),
        standard_config(latency_min_ms=0, latency_max_ms=1, timeout_ms=5),
        standard_config(latency_min_ms=1000, latency_max_ms=1999),
        standard_config(seed="x"),
    ]
    for cfg in configs:
        rate = Fraction(cfg.approval_rate)
        for i in sample_ids(400, tag=cfg.seed + str(cfg.approval_rate)):
            expected = reference_plan(
                cfg.seed, str(i), rate, cfg.latency_min_ms, cfg.latency_max_ms
            )
            got = plan_payment(i, cfg)
            assert (got.outcome.value, got.latency_ms) == expected


def test_result_is_independent_of_execution_order():
    ids = sample_ids(200)
    cfg = standard_config()
    forward = {i: plan_payment(i, cfg) for i in ids}
    shuffled = ids[:]
    random.Random(7).shuffle(shuffled)
    backward = {i: plan_payment(i, cfg) for i in reversed(shuffled)}
    assert forward == backward


def test_result_is_independent_of_global_random_state(monkeypatch):
    cfg = standard_config()
    ids = sample_ids(100)
    baseline = [plan_payment(i, cfg) for i in ids]

    random.seed(1)
    after_seed_1 = [plan_payment(i, cfg) for i in ids]
    random.seed(999999)
    random.random()
    after_seed_2 = [plan_payment(i, cfg) for i in ids]
    assert baseline == after_seed_1 == after_seed_2

    def forbidden(*_a, **_k):
        raise AssertionError("o simulador não pode consumir aleatoriedade")

    for name in ("random", "randint", "randrange", "choice", "getrandbits",
                 "uniform", "shuffle"):
        monkeypatch.setattr(random, name, forbidden)
    assert [plan_payment(i, cfg) for i in ids] == baseline


def test_plan_does_not_consume_global_random_stream():
    random.seed(12345)
    expected_next = random.random()
    random.seed(12345)
    plan_payment(RID_PROMPT, standard_config())
    assert random.random() == expected_next


def test_result_is_independent_of_clock(monkeypatch):
    cfg = standard_config()
    baseline = plan_payment(RID_PROMPT, cfg)
    monkeypatch.setattr(time, "time", lambda: 0.0)
    monkeypatch.setattr(time, "monotonic", lambda: 0.0)
    monkeypatch.setattr(time, "perf_counter", lambda: 0.0)
    assert plan_payment(RID_PROMPT, cfg) == baseline


HOSTILE_CONTEXTS = [
    Context(prec=1),
    Context(prec=2, rounding=ROUND_DOWN),
    Context(prec=5, Emax=3, Emin=-3),
    Context(prec=100),
    Context(prec=28, traps=[InvalidOperation, Overflow, Inexact, Rounded]),
]


@pytest.mark.parametrize("ctx", HOSTILE_CONTEXTS)
def test_plan_is_independent_of_global_decimal_context(ctx):
    cfg_rates = [Decimal("0.90"), Decimal("0.123456789012345678901234567890")]
    expected = {}
    for rate in cfg_rates:
        cfg = standard_config(approval_rate=rate)
        expected[rate] = [plan_payment(i, cfg) for i in sample_ids(60)]
    with localcontext(ctx):
        for rate in cfg_rates:
            cfg = standard_config(approval_rate=rate)
            assert [plan_payment(i, cfg) for i in sample_ids(60)] == (
                expected[rate]
            )

            assert cfg.approval_rate == rate


@pytest.mark.parametrize("ctx", HOSTILE_CONTEXTS)
def test_plan_does_not_alter_global_decimal_context(ctx):
    with localcontext(ctx) as active:
        before = (active.prec, active.rounding, active.Emax, active.Emin,
                  dict(active.traps), dict(active.flags))
        plan_payment(RID_PROMPT, standard_config())
        after = (active.prec, active.rounding, active.Emax, active.Emin,
                 dict(active.traps), dict(active.flags))
    assert before == after


@pytest.mark.parametrize(
    "bad", [None, "46dce83f-a4f7-5e6e-8037-38f2e9bb356e", 1,
            b"46dce83fa4f75e6e803738f2e9bb356e", object()]
)
def test_plan_requires_uuid_instance(bad):
    with pytest.raises(TypeError):
        plan_payment(bad, standard_config())


def test_rate_zero_only_rejects_and_rate_one_only_approves():
    ids = sample_ids(1500)
    zero = standard_config(approval_rate=Decimal("0"))
    one = standard_config(approval_rate=Decimal("1"))
    assert {plan_payment(i, zero).outcome for i in ids} == {
        PaymentOutcome.REJECTED
    }
    assert {plan_payment(i, one).outcome for i in ids} == {
        PaymentOutcome.APPROVED
    }


@pytest.mark.parametrize("zero", ["0", "0.0", "0E+5", "-0"])
def test_rate_zero_spellings_reject_even_with_zero_digest(monkeypatch, zero):
    force_digest(monkeypatch, digest_for(0, 0))
    cfg = standard_config(approval_rate=Decimal(zero))
    assert plan_payment(rid(1), cfg).outcome is PaymentOutcome.REJECTED


def test_rate_one_approves_even_with_maximum_digest(monkeypatch):
    force_digest(monkeypatch, digest_for(TWO_128 - 1, TWO_128 - 1))
    cfg = standard_config(approval_rate=Decimal("1"))
    assert plan_payment(rid(1), cfg).outcome is PaymentOutcome.APPROVED


@pytest.mark.parametrize(
    "rate",
    ["0.5", "0.90", "0.25", "0.1", "0.999999", "0.000001"],
)
def test_exact_threshold_with_controlled_digest(monkeypatch, rate):

    frac = Fraction(Decimal(rate))

    last_approved = (frac.numerator * TWO_128 - 1) // frac.denominator
    assert Fraction(last_approved, TWO_128) < frac
    assert Fraction(last_approved + 1, TWO_128) >= frac

    cfg = standard_config(approval_rate=Decimal(rate))
    force_digest(monkeypatch, digest_for(last_approved, 0))
    assert plan_payment(rid(1), cfg).outcome is PaymentOutcome.APPROVED
    force_digest(monkeypatch, digest_for(last_approved + 1, 0))
    assert plan_payment(rid(1), cfg).outcome is PaymentOutcome.REJECTED


def test_threshold_is_strict_when_it_falls_exactly_on_an_integer(monkeypatch):

    cfg = standard_config(approval_rate=Decimal("0.5"))
    force_digest(monkeypatch, digest_for(1 << 127, 0))
    assert plan_payment(rid(1), cfg).outcome is PaymentOutcome.REJECTED
    force_digest(monkeypatch, digest_for((1 << 127) - 1, 0))
    assert plan_payment(rid(1), cfg).outcome is PaymentOutcome.APPROVED


def test_threshold_has_no_float_rounding(monkeypatch):

    rate = Decimal("0.5000000000000000000000000000000000001")
    cfg = standard_config(approval_rate=rate)
    frac = Fraction(rate)
    last_approved = (frac.numerator * TWO_128 - 1) // frac.denominator
    assert last_approved > (1 << 127)
    force_digest(monkeypatch, digest_for(1 << 127, 0))
    assert plan_payment(rid(1), cfg).outcome is PaymentOutcome.APPROVED
    force_digest(monkeypatch, digest_for(last_approved, 0))
    assert plan_payment(rid(1), cfg).outcome is PaymentOutcome.APPROVED
    force_digest(monkeypatch, digest_for(last_approved + 1, 0))
    assert plan_payment(rid(1), cfg).outcome is PaymentOutcome.REJECTED


def test_approval_uses_first_half_and_latency_uses_last_half(monkeypatch):
    cfg = standard_config(approval_rate=Decimal("0.5"))

    force_digest(monkeypatch, digest_for(0, TWO_128 - 1))
    plan = plan_payment(rid(1), cfg)
    assert (plan.outcome, plan.latency_ms) == (PaymentOutcome.APPROVED, 250)

    force_digest(monkeypatch, digest_for(TWO_128 - 1, 0))
    plan = plan_payment(rid(1), cfg)
    assert (plan.outcome, plan.latency_ms) == (PaymentOutcome.REJECTED, 50)


def test_partition_is_big_endian(monkeypatch):
    cfg = standard_config(approval_rate=Decimal("0.5"))


    raw = bytes(15) + b"\xff" + bytes(16)
    force_digest(monkeypatch, raw)
    assert plan_payment(rid(1), cfg).outcome is PaymentOutcome.APPROVED

    raw = b"\xff" + bytes(31)
    force_digest(monkeypatch, raw)
    assert plan_payment(rid(1), cfg).outcome is PaymentOutcome.REJECTED

    raw = bytes(31) + b"\xff"
    force_digest(monkeypatch, raw)
    assert plan_payment(rid(1), cfg).latency_ms == 50

    raw = bytes(16) + b"\xff" + bytes(15)
    force_digest(monkeypatch, raw)
    assert plan_payment(rid(1), cfg).latency_ms == 250


def test_default_rate_produces_both_outcomes_with_plausible_proportion():
    ids = sample_ids(3000)
    cfg = standard_config()
    outcomes = [plan_payment(i, cfg).outcome for i in ids]
    approved = outcomes.count(PaymentOutcome.APPROVED)
    rejected = outcomes.count(PaymentOutcome.REJECTED)
    assert approved > 0 and rejected > 0
    assert approved + rejected == len(ids)


    assert 0.86 <= approved / len(ids) <= 0.94


def test_latency_always_within_configured_bounds():
    cfg = standard_config()
    values = [plan_payment(i, cfg).latency_ms for i in sample_ids(3000)]
    assert min(values) >= 50 and max(values) <= 250
    assert len(set(values)) > 150


@pytest.mark.parametrize(
    "lat_min,lat_max",
    [(0, 0), (0, 1), (7, 7), (50, 250), (1000, 1000), (0, 1999)],
)
def test_latency_respects_custom_bounds(lat_min, lat_max):
    cfg = standard_config(latency_min_ms=lat_min, latency_max_ms=lat_max,
                     timeout_ms=max(lat_max + 1, 2000))
    values = {plan_payment(i, cfg).latency_ms for i in sample_ids(500)}
    assert all(lat_min <= v <= lat_max for v in values)


def test_latency_bounds_are_inclusive(monkeypatch):
    cfg = standard_config()
    force_digest(monkeypatch, digest_for(0, 0))
    assert plan_payment(rid(1), cfg).latency_ms == 50
    force_digest(monkeypatch, digest_for(0, TWO_128 - 1))
    assert plan_payment(rid(1), cfg).latency_ms == 250


def test_latency_partition_boundaries_for_range_of_201_values(monkeypatch):
    cfg = standard_config()
    width = 201
    for k in range(0, width, 20):

        smallest = -(-k * TWO_128 // width)
        largest = ((k + 1) * TWO_128 - 1) // width
        force_digest(monkeypatch, digest_for(0, smallest))
        assert plan_payment(rid(1), cfg).latency_ms == 50 + k
        force_digest(monkeypatch, digest_for(0, largest))
        assert plan_payment(rid(1), cfg).latency_ms == 50 + k
        if k > 0:
            force_digest(monkeypatch, digest_for(0, smallest - 1))
            assert plan_payment(rid(1), cfg).latency_ms == 50 + k - 1


def test_equal_min_and_max_always_yield_that_latency(monkeypatch):
    cfg = standard_config(latency_min_ms=123, latency_max_ms=123)
    for raw in (0, 1, TWO_128 // 2, TWO_128 - 1):
        force_digest(monkeypatch, digest_for(0, raw))
        assert plan_payment(rid(1), cfg).latency_ms == 123


def test_zero_latency_config(monkeypatch):
    cfg = standard_config(latency_min_ms=0, latency_max_ms=0, timeout_ms=1)
    assert {plan_payment(i, cfg).latency_ms for i in sample_ids(200)} == {0}


async def _run_with_spy(monkeypatch, cfg, reservation_id, mode=None,
                        sleep_impl=None):
    spy = AsyncioSpy(sleep_impl).install(monkeypatch)
    if mode is None:
        result = await simulate_payment(reservation_id, cfg)
    else:
        result = await simulate_payment(reservation_id, cfg, mode)
    return spy, result


@pytest.mark.asyncio
@pytest.mark.parametrize("reservation_id,outcome,latency",
                         PROMPT_VECTORS + EXTRA_VECTORS)
async def test_sleep_receives_latency_converted_to_seconds(
    monkeypatch, reservation_id, outcome, latency
):
    spy, result = await _run_with_spy(monkeypatch, standard_config(),
                                      reservation_id)
    assert result is outcome
    assert spy.sleep_calls == [pytest.approx(latency / 1000, rel=1e-12)]
    assert spy.sleep_calls[0] < 1


@pytest.mark.asyncio
async def test_timeout_context_receives_timeout_converted_to_seconds(
    monkeypatch,
):
    spy, _ = await _run_with_spy(monkeypatch, standard_config(timeout_ms=2500),
                                 rid(1))
    assert spy.timeout_calls == [pytest.approx(2.5, rel=1e-12)]


@pytest.mark.asyncio
async def test_default_mode_is_normal(monkeypatch):
    spy, result = await _run_with_spy(monkeypatch, standard_config(), rid(1))
    assert result is PaymentOutcome.REJECTED
    assert len(spy.sleep_calls) == 1


@pytest.mark.asyncio
async def test_wait_is_asynchronous_and_does_not_block_event_loop():
    cfg = fast_config(latency_min_ms=100, latency_max_ms=100, timeout_ms=500)
    ticks = 0
    stop = False

    async def ticker():
        nonlocal ticks
        while not stop:
            await REAL_SLEEP(0.005)
            ticks += 1

    task = asyncio.ensure_future(ticker())
    await simulate_payment(rid(1), cfg)
    stop = True
    await task


    assert ticks >= 5


@pytest.mark.asyncio
async def test_many_waits_overlap_instead_of_adding_up():
    cfg = fast_config(latency_min_ms=100, latency_max_ms=100, timeout_ms=500)
    start = time.perf_counter()
    results = await asyncio.gather(
        *(simulate_payment(i, cfg) for i in sample_ids(40))
    )
    elapsed = time.perf_counter() - start
    assert len(results) == 40
    assert elapsed < 2.0


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", [PaymentFaultMode.NORMAL, "normal"])
async def test_normal_mode_waits_planned_latency_then_returns_outcome(
    monkeypatch, mode
):
    spy, result = await _run_with_spy(monkeypatch, standard_config(), rid(1),
                                      mode)
    assert result is PaymentOutcome.REJECTED
    assert spy.sleep_calls == [pytest.approx(0.131, rel=1e-12)]


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", [PaymentFaultMode.UNAVAILABLE,
                                  "unavailable"])
async def test_unavailable_mode_raises_immediately_without_sleeping(
    monkeypatch, mode
):
    async def must_not_sleep(_delay):
        raise AssertionError("sleep não pode ser chamado em unavailable")

    spy = AsyncioSpy(must_not_sleep).install(monkeypatch)
    with pytest.raises(PaymentUnavailableError):
        await simulate_payment(rid(1), standard_config(), mode)
    assert spy.sleep_calls == []
    assert spy.timeout_calls == []


@pytest.mark.asyncio
async def test_unavailable_mode_fails_even_for_ids_that_would_be_rejected(
    monkeypatch,
):
    AsyncioSpy().install(monkeypatch)
    with pytest.raises(PaymentUnavailableError):
        await simulate_payment(rid(15), standard_config(),
                               PaymentFaultMode.UNAVAILABLE)


@pytest.mark.asyncio
async def test_unavailable_mode_is_fast_with_real_loop():
    cfg = standard_config()
    start = time.perf_counter()
    with pytest.raises(PaymentUnavailableError):
        await simulate_payment(rid(1), cfg, PaymentFaultMode.UNAVAILABLE)
    assert time.perf_counter() - start < 0.05


@pytest.mark.asyncio
async def test_slow_mode_uses_timeout_plus_1000_ms_and_times_out(monkeypatch):
    cfg = fast_config(timeout_ms=60)
    spy = AsyncioSpy(real_sleep).install(monkeypatch)
    start = time.perf_counter()
    with pytest.raises(PaymentTimeoutError):
        await simulate_payment(rid(1), cfg, PaymentFaultMode.SLOW)
    elapsed = time.perf_counter() - start
    assert spy.sleep_calls == [pytest.approx(1.060, rel=1e-12)]
    assert spy.timeout_calls == [pytest.approx(0.060, rel=1e-12)]

    assert elapsed < 0.9


@pytest.mark.asyncio
@pytest.mark.parametrize("timeout_ms", [20, 100, 2000])
async def test_slow_latency_follows_configured_timeout(monkeypatch,
                                                      timeout_ms):

    cfg = standard_config(latency_min_ms=0, latency_max_ms=10,
                     timeout_ms=timeout_ms)
    spy = AsyncioSpy().install(monkeypatch)
    result = await simulate_payment(rid(1), cfg, "slow")
    assert spy.sleep_calls == [
        pytest.approx((timeout_ms + 1000) / 1000, rel=1e-12)
    ]
    assert isinstance(result, PaymentOutcome)


@pytest.mark.asyncio
async def test_slow_mode_does_not_use_planned_latency(monkeypatch):
    cfg = fast_config(latency_min_ms=0, latency_max_ms=0, timeout_ms=60)
    spy = AsyncioSpy().install(monkeypatch)
    await simulate_payment(rid(1), cfg, PaymentFaultMode.SLOW)
    assert spy.sleep_calls != [0.0]
    assert spy.sleep_calls == [pytest.approx(1.06, rel=1e-12)]


@pytest.mark.asyncio
async def test_timeout_is_enforced_in_normal_mode_too(monkeypatch):


    cfg = fast_config(latency_min_ms=5, latency_max_ms=5, timeout_ms=50)

    async def long_wait(_delay):
        await REAL_SLEEP(0.4)

    AsyncioSpy(long_wait).install(monkeypatch)
    start = time.perf_counter()
    with pytest.raises(PaymentTimeoutError):
        await simulate_payment(rid(1), cfg, PaymentFaultMode.NORMAL)
    assert time.perf_counter() - start < 0.3


@pytest.mark.asyncio
async def test_timeout_error_chains_original_timeout():
    cfg = fast_config(timeout_ms=40)
    with pytest.raises(PaymentTimeoutError) as info:
        await simulate_payment(rid(1), cfg, PaymentFaultMode.SLOW)
    assert isinstance(info.value.__cause__, TimeoutError)


@pytest.mark.asyncio
async def test_normal_mode_with_real_sleep_returns_before_timeout():
    cfg = fast_config(latency_min_ms=10, latency_max_ms=10, timeout_ms=500)
    assert await simulate_payment(rid(1), cfg) in set(PaymentOutcome)


@pytest.mark.parametrize(
    "mode", ["NORMAL", "Slow", "fast", "", " normal", "normal ", None, 0,
             1, True, object()]
)
@pytest.mark.asyncio
async def test_invalid_mode_is_rejected_without_waiting(monkeypatch, mode):
    async def must_not_sleep(_delay):
        raise AssertionError("não deve esperar com modo inválido")

    spy = AsyncioSpy(must_not_sleep).install(monkeypatch)
    with pytest.raises(ValueError):
        await simulate_payment(rid(1), standard_config(), mode)
    assert spy.sleep_calls == []


@pytest.mark.asyncio
async def test_invalid_reservation_id_raises_type_error_in_every_mode(
    monkeypatch,
):
    AsyncioSpy().install(monkeypatch)
    for mode in PaymentFaultMode:
        with pytest.raises(TypeError):
            await simulate_payment("não-é-uuid", standard_config(), mode)


def test_fault_mode_and_outcome_values_match_contract():
    assert {m.value for m in PaymentFaultMode} == {
        "normal", "slow", "unavailable"
    }
    assert {o.value for o in PaymentOutcome} == {"APPROVED", "REJECTED"}
    assert PaymentFaultMode("slow") is PaymentFaultMode.SLOW


def test_technical_failures_are_distinct_from_business_rejection():

    assert issubclass(PaymentTimeoutError, PaymentSimulationError)
    assert issubclass(PaymentUnavailableError, PaymentSimulationError)
    assert not issubclass(PaymentTimeoutError, PaymentUnavailableError)
    assert not issubclass(PaymentUnavailableError, PaymentTimeoutError)
    assert issubclass(PaymentSimulationError, Exception)

    assert not issubclass(PaymentSimulationError, ValueError)
    assert not issubclass(PaymentTimeoutError, TimeoutError)

    assert "TIMEOUT" not in PaymentOutcome.__members__
    assert not any(
        isinstance(e, PaymentOutcome)
        for e in (PaymentTimeoutError(), PaymentUnavailableError())
    )


@pytest.mark.asyncio
async def test_business_rejection_is_returned_not_raised(monkeypatch):
    AsyncioSpy().install(monkeypatch)
    result = await simulate_payment(rid(1), standard_config())
    assert result is PaymentOutcome.REJECTED


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", [PaymentFaultMode.NORMAL,
                                  PaymentFaultMode.SLOW])
async def test_external_cancellation_propagates_as_cancelled_error(
    monkeypatch, mode
):
    cfg = fast_config(latency_min_ms=200, latency_max_ms=200, timeout_ms=1000)
    spy = AsyncioSpy(real_sleep)
    spy.sleep_started = asyncio.Event()
    spy.install(monkeypatch)
    task = asyncio.ensure_future(simulate_payment(rid(1), cfg, mode))
    await asyncio.wait_for(spy.sleep_started.wait(), 1)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert task.cancelled()


@pytest.mark.asyncio
async def test_cancellation_is_not_translated_to_timeout_error():
    cfg = fast_config(latency_min_ms=200, latency_max_ms=200, timeout_ms=1000)
    task = asyncio.ensure_future(simulate_payment(rid(1), cfg))
    await REAL_SLEEP(0.02)
    task.cancel()
    outcome = None
    try:
        await task
    except asyncio.CancelledError:
        outcome = "cancelled"
    except PaymentSimulationError:
        outcome = "converted"
    assert outcome == "cancelled"


@pytest.mark.asyncio
async def test_cancelling_one_simulation_does_not_affect_another():
    cfg = fast_config(latency_min_ms=100, latency_max_ms=100, timeout_ms=1000)
    victim = asyncio.ensure_future(simulate_payment(rid(1), cfg))
    survivor = asyncio.ensure_future(simulate_payment(rid(2), cfg))
    await REAL_SLEEP(0.02)
    victim.cancel()
    assert await survivor is PaymentOutcome.APPROVED
    with pytest.raises(asyncio.CancelledError):
        await victim


@pytest.mark.asyncio
async def test_concurrent_simulations_are_deterministic():
    cfg = fast_config(latency_min_ms=0, latency_max_ms=20, timeout_ms=200)
    ids = sample_ids(120, tag="conc")
    expected = [plan_payment(i, cfg).outcome for i in ids]
    first = await asyncio.gather(*(simulate_payment(i, cfg) for i in ids))
    second = await asyncio.gather(
        *(simulate_payment(i, cfg) for i in reversed(ids))
    )
    assert first == expected
    assert list(reversed(second)) == expected


@pytest.mark.asyncio
async def test_modes_of_concurrent_calls_do_not_interfere():
    cfg = fast_config(latency_min_ms=0, latency_max_ms=20, timeout_ms=100)
    ids = sample_ids(90, tag="modos")
    modes = [PaymentFaultMode.NORMAL, PaymentFaultMode.SLOW,
             PaymentFaultMode.UNAVAILABLE] * 30
    results = await asyncio.gather(
        *(simulate_payment(i, cfg, m) for i, m in zip(ids, modes)),
        return_exceptions=True,
    )
    for i, mode, result in zip(ids, modes, results):
        if mode is PaymentFaultMode.NORMAL:
            assert result is plan_payment(i, cfg).outcome
        elif mode is PaymentFaultMode.SLOW:
            assert type(result) is PaymentTimeoutError
        else:
            assert type(result) is PaymentUnavailableError


@pytest.mark.asyncio
async def test_same_reservation_with_different_modes_concurrently():
    cfg = fast_config(latency_min_ms=0, latency_max_ms=10, timeout_ms=100)
    normal, slow, unavailable = await asyncio.gather(
        simulate_payment(rid(1), cfg, PaymentFaultMode.NORMAL),
        simulate_payment(rid(1), cfg, PaymentFaultMode.SLOW),
        simulate_payment(rid(1), cfg, PaymentFaultMode.UNAVAILABLE),
        return_exceptions=True,
    )
    assert normal is PaymentOutcome.REJECTED
    assert type(slow) is PaymentTimeoutError
    assert type(unavailable) is PaymentUnavailableError


@pytest.mark.asyncio
async def test_failure_in_one_call_leaves_no_state_for_the_next():
    cfg = fast_config(latency_min_ms=0, latency_max_ms=10, timeout_ms=60)
    baseline = await simulate_payment(rid(1), cfg)
    for mode in (PaymentFaultMode.UNAVAILABLE, PaymentFaultMode.SLOW):
        with pytest.raises(PaymentSimulationError):
            await simulate_payment(rid(1), cfg, mode)
        assert await simulate_payment(rid(1), cfg) is baseline


@pytest.mark.asyncio
async def test_simulation_does_not_mutate_shared_config():
    cfg = fast_config()
    snapshot = dataclasses.astuple(cfg)
    await asyncio.gather(
        *(simulate_payment(i, cfg, m)
          for i, m in zip(sample_ids(30),
                          list(PaymentFaultMode) * 10))
        , return_exceptions=True,
    )
    assert dataclasses.astuple(cfg) == snapshot


@pytest.mark.asyncio
async def test_different_configs_run_concurrently_without_crosstalk():
    cfg_all = fast_config(approval_rate=Decimal("1"))
    cfg_none = fast_config(approval_rate=Decimal("0"))
    ids = sample_ids(60, tag="cfgs")
    a, b = await asyncio.gather(
        asyncio.gather(*(simulate_payment(i, cfg_all) for i in ids)),
        asyncio.gather(*(simulate_payment(i, cfg_none) for i in ids)),
    )
    assert set(a) == {PaymentOutcome.APPROVED}
    assert set(b) == {PaymentOutcome.REJECTED}


def test_module_has_no_mutable_global_state():
    mutable_types = (list, dict, set, bytearray)
    offenders = [
        name
        for name, value in vars(simulator).items()
        if not name.startswith("__") and isinstance(value, mutable_types)
    ]
    assert offenders == []

    assert simulator.SLOW_MODE_EXTRA_MS == 1000
    assert simulator.HASH_PARTITION_BYTES == 16
    assert simulator.HASH_PARTITION_RANGE == 2**128


def test_functions_have_no_hidden_state_between_calls():
    cfg = standard_config()

    a = plan_payment(rid(1), cfg)
    plan_payment(rid(15), cfg)
    plan_payment(rid(2), standard_config(seed="x"))
    assert plan_payment(rid(1), cfg) == a
    assert not hasattr(plan_payment, "cache_info")
    assert plan_payment.__closure__ is None
