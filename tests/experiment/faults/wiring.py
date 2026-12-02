"""Fiacao de identidade e sondas por cenario, alinhada ao Compose real (Arquitetura Implementada C v0.3).

Projetos Compose: ticket-reservation-scenario-c (C). Servicos C: reservation-http/-worker, payment-http/-worker,
ticket-http/-worker, postgres, redis, rabbitmq. Volumes: <projeto>_{postgres,redis,rabbitmq}-data.
A/B: nomes de servico a confirmar no Compose de cada cenario (parametros explicitos; nada presumido).
"""

from __future__ import annotations

from typing import Callable, Mapping

from .guards import ExpectedIdentity, GuardError, SafeDocker

C_PROJECT = "ticket-reservation-scenario-c"
C_SERVICES = {
    "reservation_http": "reservation-http", "reservation_worker": "reservation-worker",
    "payment_http": "payment-http", "payment_worker": "payment-worker",
    "ticket_http": "ticket-http", "ticket_worker": "ticket-worker",
    "postgres": "postgres", "redis": "redis", "rabbitmq": "rabbitmq",
}


def c_identity(project: str = C_PROJECT) -> ExpectedIdentity:
    return ExpectedIdentity(project, dict(C_SERVICES), project)


def ab_identity(project: str, services: Mapping[str, str]) -> ExpectedIdentity:
    return ExpectedIdentity(project, dict(services), project)


MAIN_QUEUES = frozenset({
    "reservation.queue",
    "payment.queue",
    "ticket.queue",
})

WORKER_QUEUE = {
    "reservation_worker": "reservation.queue",
    "payment_worker": "payment.queue",
    "ticket_worker": "ticket.queue",
}


def consumers_present(
    queues: list[dict],
    prefix: str = "",
) -> bool:
    """Validate exact main queues, ignoring retry queues and DLQs."""

    if prefix:
        name = prefix if prefix.endswith(".queue") else f"{prefix}.queue"

        if name not in MAIN_QUEUES:
            return False

        expected = {name}

    else:
        expected = MAIN_QUEUES

    selected = {}

    for queue in queues:
        name = queue.get("name")

        if name not in expected:
            continue

        if name in selected:
            return False

        count = queue.get("consumers")

        if type(count) is not int or count < 1:
            return False

        selected[name] = count

    return set(selected) == expected


def c_probes(
    docker: SafeDocker,
    logical: str,
    *,
    mgmt_queues: Callable[[], list[dict] | None] | None = None,
    queue_prefix: str = "",
) -> tuple[Callable[[], bool], Callable[[], bool]]:
    """Container state plus mandatory consumer readiness for C workers."""

    if logical not in C_SERVICES:
        raise GuardError(f"unknown service: {logical}")

    expected_queue = WORKER_QUEUE.get(logical)
    requires_consumers = (
        expected_queue is not None or logical == "rabbitmq"
    )

    if queue_prefix:
        name = (
            queue_prefix
            if queue_prefix.endswith(".queue")
            else f"{queue_prefix}.queue"
        )

        if name != expected_queue:
            raise GuardError("queue does not match worker identity")

    def unavailable() -> bool:
        return not docker.is_running(logical)

    def ready() -> bool:
        if not docker.is_running(logical):
            return False

        if not requires_consumers:
            return True

        if mgmt_queues is None:
            return False

        queues = mgmt_queues()

        return (
            queues is not None
            and consumers_present(queues, expected_queue or "")
        )

    return unavailable, ready
