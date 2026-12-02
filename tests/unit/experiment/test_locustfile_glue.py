"""Exercita o locustfile com stubs de locust/gevent. Prova a cola, NAO o Locust real."""
import importlib
import json
import sys
import types
from pathlib import Path

import pytest

from tests.unit.experiment.test_flow import PEND, CONF, RID
ROOT = Path(__file__).resolve().parents[3]


class FakeResp:
    def __init__(self, status, body, headers=None):
        self.status_code, self._body, self.headers, self.error = status, body, headers or {}, None
        self.result = None

    def json(self):
        return self._body

    def success(self):
        self.result = "ok"

    def failure(self, m):
        self.result = ("fail", m)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class FakeClient:
    def __init__(self):
        self.calls = []
        self.q = 1

    def request(self, method, url, name, json=None, headers=None, timeout=None, catch_response=False):
        self.calls.append((method, url, name))
        if name == "purchase":
            self.q = json["quantity"]
            return FakeResp(202, PEND)
        if name == "poll_reservation":
            return FakeResp(200, CONF)
        if name == "poll_tickets":
            return FakeResp(200, [{}] * self.q)
        return FakeResp(200, [])


@pytest.fixture()
def lf(tmp_path, monkeypatch):
    class Ev:
        def __init__(self):
            self.ls = []
            self.request = types.SimpleNamespace(fire=lambda **kw: fired.append(kw))
        def add_listener(self, f):
            self.ls.append(f); return f
    fired = []
    locust = types.ModuleType("locust")
    locust.HttpUser = type("HttpUser", (), {})
    locust.LoadTestShape = type("LoadTestShape", (), {})
    locust.constant = lambda x: ("constant", x)
    locust.task = lambda f: f
    locust.events = types.SimpleNamespace(test_start=Ev(), test_stop=Ev())
    gevent = types.ModuleType("gevent")
    gevent.sleep = lambda s: None
    gevent.spawn = lambda f, *a: types.SimpleNamespace(run=f(*a))
    gevent.joinall = lambda jobs: None
    monkeypatch.setitem(sys.modules, "locust", locust)
    monkeypatch.setitem(sys.modules, "gevent", gevent)
    ev = tmp_path / "events.json"
    ev.write_text(json.dumps([{"id": "e1", "capacity": 100, "price": "10.00"}]))
    run_dir = tmp_path / "run"; run_dir.mkdir()
    for k, v in dict(SCENARIO="C", PROFILE="perf_u50_high", REPETITION="0", RUN_ID="rid",
                     RUN_DIR=str(run_dir), EVENTS_FILE=str(ev), REPO_ROOT=str(ROOT),
                     COMMON_ENV=str(tmp_path / "common.env")).items():
        monkeypatch.setenv(k, v)
    (tmp_path / "common.env").write_text(
        "LOAD_SEED=2026\nCLIENT_TIMEOUT_S=10\nPOLL_INTERVAL_MS=100\nPOLL_TIMEOUT_S=90\nE2E_SAMPLE_RATE=1.0\n"
        "PAYMENT_SEED=7f3a9c2e81d64b05\nIDEMPOTENCY_NAMESPACE=b981123e-5105-4e08-9621-fb457670a1d0\n")
    monkeypatch.setenv("COMMON_ENV", "../../../.." and str(tmp_path / "common.env"))
    monkeypatch.setenv("REPO_ROOT", "/")      # caminhos absolutos prevalecem
    monkeypatch.setenv("TARGETS_FILE", str(ROOT / "tests/config/targets.yaml"))
    monkeypatch.setenv("PROFILES_FILE", str(ROOT / "tests/config/experiment_profiles.yaml"))
    sys.modules.pop("tests.performance.locustfile", None)
    mod = importlib.import_module("tests.performance.locustfile")
    mod._state.clear()
    return mod, fired, run_dir, locust


def test_user_task_writes_records_and_fires_e2e(lf):
    mod, fired, run_dir, locust = lf
    mod.events.test_start.ls[0](environment=types.SimpleNamespace(events=types.SimpleNamespace(request=types.SimpleNamespace(fire=lambda **kw: fired.append(kw)))))
    user = mod.PurchaseUser.__new__(mod.PurchaseUser)
    user.client = FakeClient()
    user.on_start()
    assert user.wait_time() == pytest.approx(0.1)
    for _ in range(3):
        user.purchase()
    mod.events.test_stop.ls[0](environment=None)
    rows = (run_dir / "purchases.csv").read_text().splitlines()
    reqs = (run_dir / "requests.csv").read_text().splitlines()
    assert len(rows) == 4 and all("CONFIRMED" in r for r in rows[1:])
    assert any("e2e_purchase" == f["name"] and f["request_type"] == "E2E" for f in fired) and len(fired) == 3
    assert {c[1].split(":")[2].split("/")[0] for c in user.client.calls} == {"8002", "8004"}  # reservation + ticket
    assert mod._state["gate"].inflight == 0
    assert any(",catalog," in l for l in reqs)    # n=0 emite consulta de catalogo
