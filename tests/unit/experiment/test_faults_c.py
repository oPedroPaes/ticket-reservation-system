import json

import pytest

from tests.experiment.config import FaultSpec
from tests.experiment.faults import wiring
from tests.experiment.faults.guards import GuardError, SafeDocker
from tests.experiment.faults.injectors import InjectionContext, build_injector
from tests.experiment.faults.timeline import FaultTimeline

PROJ = wiring.C_PROJECT


class FakeDockerC:
    def __init__(self, project=PROJ):
        self.calls, self.running, self.project = [], {}, project

    def __call__(self, args):
        self.calls.append(list(args))
        name = args[-1]
        svc = name.removeprefix(PROJ + "-").removesuffix("-1")
        if args[1] == "inspect" and "--format" in args:
            return 0, "true" if self.running.get(svc, True) else "false"
        if args[1] == "inspect":
            return 0, json.dumps([{"Config": {"Labels": {"com.docker.compose.project": self.project,
                                                         "com.docker.compose.service": svc}},
                                   "Mounts": [{"Type": "volume", "Name": f"{PROJ}_{svc}-data"}]}])
        if args[1] in ("stop", "kill"):
            self.running[svc] = False
        if args[1] == "start":
            self.running[svc] = True
        return 0, ""


class Clk:
    t = 0.0
    def __call__(self): return self.t
    def sleep(self, s): self.t += s


def run_fault(name, **docker_kw):
    clk, fd = Clk(), FakeDockerC(**docker_kw)
    sd = SafeDocker(wiring.c_identity(), runner=fd)
    unavailable, ready = wiring.c_probes(
        sd,
        {"payment_worker_down": "payment_worker",
         "broker_offline": "rabbitmq"}[name],
        mgmt_queues=lambda: [
            {"name": queue, "consumers": 1}
            for queue in sorted(wiring.MAIN_QUEUES)
        ],
    )
    tl = FaultTimeline(name, 10, t0_monotonic=0.0, clock=clk)
    ctx = InjectionContext(sd, tl, "C", probe_unavailable=unavailable, probe_ready=ready, clock=clk, sleep=clk.sleep)
    build_injector(FaultSpec(name, 30, 10), ctx).run()
    return tl, fd


@pytest.mark.parametrize("name,svc", [("payment_worker_down", "payment-worker"), ("broker_offline", "rabbitmq")])
def test_c_faults_target_only_the_right_service(name, svc):
    tl, fd = run_fault(name)
    acts = [(c[1], c[2]) for c in fd.calls if c[1] in ("stop", "kill", "start")]
    assert acts == [("stop", f"{PROJ}-{svc}-1"), ("start", f"{PROJ}-{svc}-1")]
    d = tl.to_dict()
    assert d["observed_unavailable_s"] >= 10 and d["marks"]["ready_effective"] is not None


def test_c_fault_blocked_on_foreign_project():
    with pytest.raises(GuardError):
        run_fault("broker_offline", project="outro")


def test_c_faults_not_applicable_to_ab():
    sd = SafeDocker(wiring.c_identity(), runner=FakeDockerC())
    ctx = InjectionContext(sd, FaultTimeline("x", 10, t0_monotonic=0.0, clock=Clk()), "A")
    with pytest.raises(GuardError):
        build_injector(FaultSpec("broker_offline", 30, 10), ctx)


def test_ready_requires_real_consumers_not_just_container_up():
    sd = SafeDocker(wiring.c_identity(), runner=FakeDockerC())
    qs = [{"name": "payment.queue", "consumers": 0}]
    _, ready = wiring.c_probes(sd, "payment_worker", mgmt_queues=lambda: qs, queue_prefix="payment")
    assert ready() is False
    qs[0]["consumers"] = 1
    assert ready() is True
    _, ready2 = wiring.c_probes(sd, "payment_worker", mgmt_queues=lambda: None)
    assert ready2() is False           # metrica ausente nao vira pronto
    assert wiring.consumers_present([]) is False


def test_retry_and_dead_letter_queues_are_not_consumers():
    queues = [
        {"name": "payment.queue", "consumers": 1},
        {"name": "payment.queue.dlq", "consumers": 0},
        {"name": "payment.retry.1s", "consumers": 0},
    ]

    assert wiring.consumers_present(queues, "payment")
    assert not wiring.consumers_present(queues[1:], "payment")
    assert not wiring.consumers_present(queues)


def test_broker_readiness_requires_all_three_main_queues():
    queues = [
        {"name": name, "consumers": 1}
        for name in sorted(wiring.MAIN_QUEUES)
    ]

    assert wiring.consumers_present(queues)
    assert not wiring.consumers_present(queues[:2])

    queues[0]["consumers"] = 0

    assert not wiring.consumers_present(queues)


@pytest.mark.parametrize("count", [None, True, "1", -1, 0])
def test_invalid_consumer_counts_are_not_ready(count):
    assert not wiring.consumers_present(
        [{"name": "payment.queue", "consumers": count}],
        "payment",
    )


def test_missing_management_probe_is_not_ready():
    sd = SafeDocker(wiring.c_identity(), runner=FakeDockerC())

    for logical in ("payment_worker", "rabbitmq"):
        _, ready = wiring.c_probes(sd, logical)
        assert not ready()


def test_duplicate_queue_evidence_is_rejected():
    row = {"name": "payment.queue", "consumers": 1}

    assert not wiring.consumers_present(
        [row, dict(row)],
        "payment",
    )


def test_worker_cannot_use_another_workers_queue():
    sd = SafeDocker(wiring.c_identity(), runner=FakeDockerC())

    with pytest.raises(GuardError, match="queue does not match"):
        wiring.c_probes(
            sd,
            "payment_worker",
            queue_prefix="ticket",
        )
