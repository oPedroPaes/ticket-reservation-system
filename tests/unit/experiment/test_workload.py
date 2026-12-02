import json
import threading
from collections import Counter

import pytest

from tests.experiment.config import ConfigError, ContractParams, load_profiles
from tests.experiment.workload import (
    IndexAllocator, WorkloadGenerator, idempotency_key, load_events, make_operation,
)
from tests.unit.experiment.test_config import ENV, PROFILES

IDS = [f"ev-{i}" for i in range(10)]


def op(seed, n, **kw):
    return make_operation(seed, n, event_ids=IDS, quantity_min=1, quantity_max=4, **kw)


def test_key_format_and_limits():
    assert idempotency_key(2026, 0) == "run2026-0"
    assert idempotency_key(2030, 123456789) == "run2030-123456789"
    with pytest.raises(ValueError):
        idempotency_key(2026, -1)
    with pytest.raises(ValueError):
        idempotency_key(2026, 10 ** 70)


def test_deterministic_independent_of_everything_else():
    a = [op(2026, n) for n in range(500)]
    b = [op(2026, n) for n in reversed(range(500))][::-1]
    assert a == b
    assert [o.n for o in a] == list(range(500))


def test_seed_changes_sequence_and_keys_never_collide_across_repetitions():
    s0 = [(o.event_index, o.quantity) for o in (op(2026, n) for n in range(200))]
    s1 = [(o.event_index, o.quantity) for o in (op(2027, n) for n in range(200))]
    assert s0 != s1
    keys = {op(2026 + r, n).idempotency_key for r in range(5) for n in range(300)}
    assert len(keys) == 1500


def test_distribution_roughly_uniform_and_in_range():
    ops = [op(2026, n) for n in range(20000)]
    qty = Counter(o.quantity for o in ops)
    assert set(qty) == {1, 2, 3, 4} and all(4500 < c < 5500 for c in qty.values())
    ev = Counter(o.event_index for o in ops)
    assert set(ev) == set(range(10)) and all(1700 < c < 2300 for c in ev.values())
    assert all(o.event_id == IDS[o.event_index] for o in ops)


def test_duplicate_and_sample_rates():
    ops = [op(2026, n, duplicate_rate=0.10, e2e_sample_rate=1.0) for n in range(20000)]
    assert all(o.e2e_sampled for o in ops)
    assert 0.09 < sum(o.duplicate_candidate for o in ops) / 20000 < 0.11
    none = [op(2026, n) for n in range(2000)]
    assert not any(o.duplicate_candidate for o in none)
    half = [op(2026, n, e2e_sample_rate=0.5) for n in range(20000)]
    assert 0.48 < sum(o.e2e_sampled for o in half) / 20000 < 0.52
    # mudar a taxa nao altera evento/quantidade
    assert [(o.event_id, o.quantity) for o in none[:100]] == [(o.event_id, o.quantity) for o in ops[:100]]


def test_bad_inputs():
    with pytest.raises(ValueError):
        make_operation(1, 0, event_ids=[], quantity_min=1, quantity_max=4)
    with pytest.raises(ValueError):
        make_operation(1, 0, event_ids=IDS, quantity_min=3, quantity_max=2)


def test_allocator_unique_across_threads():
    alloc = IndexAllocator()
    out, lock = [], threading.Lock()

    def work():
        got = [alloc.next() for _ in range(2000)]
        with lock:
            out.extend(got)

    ts = [threading.Thread(target=work) for _ in range(8)]
    [t.start() for t in ts]; [t.join() for t in ts]
    assert sorted(out) == list(range(16000))


def test_partition_disjoint():
    parts = [IndexAllocator.partition(k, 3) for k in range(3)]
    got = [{p.next() for _ in range(100)} for p in parts]
    assert got[0].isdisjoint(got[1]) and got[1].isdisjoint(got[2]) and got[0].isdisjoint(got[2])
    with pytest.raises(ValueError):
        IndexAllocator.partition(3, 3)


def events_json(tmp_path, n):
    p = tmp_path / "events.json"
    p.write_text(json.dumps([{"id": f"id{i}", "capacity": 100, "price": "20.00"} for i in range(n)]))
    return p


def test_generator_scenario_independent_and_phase_free(tmp_path):
    c = ContractParams.from_env_values(ENV)
    prof = load_profiles(PROFILES, c)["perf_u50_low"]
    ev = load_events(events_json(tmp_path, 10), expected_count=10)
    g1 = WorkloadGenerator(2026, prof, ev, 1.0)
    g2 = WorkloadGenerator(2026, prof, ev, 1.0)
    a = [g1.next_operation() for _ in range(50)]
    b = [g2.at(n) for n in range(50)]
    assert a == b
    assert len({o.idempotency_key for o in a}) == 50
    assert g1.should_issue_catalog_query(0) and not g1.should_issue_catalog_query(1)
    with pytest.raises(ConfigError):
        WorkloadGenerator(2026, prof, ev[:3], 1.0)


def test_duplicates_only_for_http_duplicate_profile(tmp_path):
    c = ContractParams.from_env_values(ENV)
    profs = load_profiles(PROFILES, c)
    ev = load_events(events_json(tmp_path, 1))
    plain = WorkloadGenerator(2026, profs["perf_u50_high"], ev, 1.0)
    dup = WorkloadGenerator(2026, profs["fault_http_duplicate"], ev, 1.0)
    assert not any(plain.at(n).duplicate_candidate for n in range(1000))
    assert 60 < sum(dup.at(n).duplicate_candidate for n in range(1000)) < 140


def test_load_events_validation(tmp_path):
    p = tmp_path / "e.json"
    for bad in ("[]", "{}", '[{"id":"a"}]', '[{"id":"a","capacity":1,"price":"1.00"},{"id":"a","capacity":1,"price":"1.00"}]'):
        p.write_text(bad)
        with pytest.raises(ConfigError):
            load_events(p)
    p.write_text('{"events":[{"id":"a","capacity":1,"price":"1.00"}]}')
    assert len(load_events(p)) == 1
    with pytest.raises(ConfigError):
        load_events(p, expected_count=2)
