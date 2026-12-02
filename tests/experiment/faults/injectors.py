"""E4b/E4c - Injetores. A/B/comuns: implementados sobre SafeDocker. Especificos de C: PENDENTES
de integracao ate existir implementacao real validada (nao se simula C com mocks como evidencia)."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Callable

from ..config import FaultSpec
from .guards import GuardError, SafeDocker
from .timeline import FaultTimeline


class PendingIntegration(NotImplementedError):
    """Falha dependente do Cenario C real; nao executavel/validada ainda."""


@dataclass
class InjectionContext:
    docker: SafeDocker
    timeline: FaultTimeline
    scenario: str
    probe_unavailable: Callable[[], bool] | None = None
    probe_ready: Callable[[], bool] | None = None
    set_payment_mode: Callable[[str], bool] | None = None   # POST /test/payment-fault
    clock: Callable[[], float] = time.monotonic
    sleep: Callable[[float], None] = time.sleep
    confirm_timeout_s: float = 30.0
    ready_timeout_s: float = 120.0
    poll_s: float = 0.2
    restore_required: Callable[[], bool] | None = None


def _wait(pred, ctx: InjectionContext, timeout: float) -> bool:
    end = ctx.clock() + timeout
    while True:
        if pred():
            return True
        if ctx.clock() >= end:
            return False
        ctx.sleep(ctx.poll_s)


class Injector:
    pending = False

    def __init__(self, spec: FaultSpec, ctx: InjectionContext):
        if ctx.scenario not in spec.applies_to:
            raise GuardError(f"falha {spec.name} nao se aplica ao cenario {ctx.scenario}")
        self.spec, self.ctx = spec, ctx

    def run(self) -> None:
        raise NotImplementedError


class ContainerOutage(Injector):
    """Derruba um servico (kill/stop) e o restaura apos a duracao nominal; registra instantes reais."""

    target = ""
    action = "stop"

    def run(self) -> None:
        c, tl = self.ctx, self.ctx.timeline

        if c.probe_unavailable is None or c.probe_ready is None:
            raise GuardError("sondas de falha e prontidao obrigatorias")

        if not c.docker.is_running(self.target):
            raise GuardError("alvo nao estava em execucao antes da falha")

        tl.mark("intervention_start")

        original_error = None
        try:
            rc, out = c.docker.act(self.target, self.action)

            if rc != 0:
                tl.note(f"{self.action} falhou: {out[:200]}")
                raise GuardError(f"{self.action} de {self.target} falhou")

            def unavailable():
                return (
                    not c.docker.is_running(self.target)
                    and c.probe_unavailable()
                )

            if not _wait(unavailable, c, c.confirm_timeout_s):
                tl.note("indisponibilidade nao confirmada")
                raise GuardError("indisponibilidade nao confirmada")

            tl.mark("unavailability_confirmed")

            c.sleep(self.spec.duration_s or 0)

        except BaseException as exc:
            original_error = exc
            tl.note(f"falha de intervencao: {type(exc).__name__}: {exc}")
            raise

        finally:
            if c.restore_required is None or c.restore_required():
                self._restore(original_error)

    def _restore(self, original_error):
        c, tl = self.ctx, self.ctx.timeline
        tl.mark("restore_start")
        try:
            if not c.docker.is_running(self.target):
                rc, out = c.docker.act(self.target, "start")

                if rc != 0:
                    raise GuardError(
                        f"start de {self.target} falhou: {out[:200]}"
                    )

            def ready():
                return (
                    c.docker.is_running(self.target)
                    and c.probe_ready()
                )

            if not _wait(ready, c, c.ready_timeout_s):
                raise GuardError("prontidao efetiva nao confirmada")

            tl.mark("ready_effective")

        except BaseException as exc:
            tl.note(f"falha de restauracao: {type(exc).__name__}: {exc}")
            if original_error is None:
                raise



class AppKill(ContainerOutage):
    action = "kill"

    @property
    def target(self):  # type: ignore[override]
        return "app" if self.ctx.scenario in ("A", "B") else "reservation_http"


class PostgresRestart(ContainerOutage):
    target = "postgres"


class RedisOutage(ContainerOutage):
    target = "redis"


class PaymentMode(Injector):
    """payment_slow / payment_unavailable via modo de falha do simulador."""

    def run(self) -> None:
        c, tl = self.ctx, self.ctx.timeline

        if c.set_payment_mode is None:
            raise GuardError("set_payment_mode nao configurado")

        mode = (
            "slow"
            if self.spec.name == "payment_slow"
            else "unavailable"
        )

        tl.mark("intervention_start")

        try:
            if not c.set_payment_mode(mode):
                raise GuardError(f"nao foi possivel ativar modo {mode}")

            tl.mark("unavailability_confirmed")
            c.sleep(self.spec.duration_s or 0)

        except BaseException as exc:
            tl.note(f"falha de intervencao: {type(exc).__name__}: {exc}")
            raise

        finally:
            tl.mark("restore_start")

            try:
                if not c.set_payment_mode("normal"):
                    raise GuardError("nao foi possivel restaurar modo normal")

                tl.mark("ready_effective")

            except BaseException as exc:
                tl.note(f"falha de restauracao: {type(exc).__name__}: {exc}")
                raise



class HttpDuplicate(Injector):
    """Executada pelo workload (locustfile): janela e taxa vem do perfil. Aqui so registra a janela."""

    def run(self) -> None:
        tl = self.ctx.timeline
        tl.mark("intervention_start")
        self.ctx.sleep(self.spec.duplicate_window_s or 0)
        tl.mark("restore_start")
        tl.mark("ready_effective")
        tl.note("duplicatas emitidas pelo workload; taxa real em purchases.csv (attempt_kind=duplicate)")


class PaymentWorkerDown(ContainerOutage):
    """C: derruba o Payment WORKER (nao o HTTP). Mensagens aguardam no broker (CT-14); nao e equivalente a queda do monolito."""

    target = "payment_worker"


class BrokerOffline(ContainerOutage):
    """C: indisponibilidade do RabbitMQ (CT-02). POST /api/purchases deve continuar 202 enquanto SQL/Redis saudaveis."""

    target = "rabbitmq"


class PendingC(Injector):
    pending = True

    def run(self) -> None:
        raise PendingIntegration(
            f"{self.spec.name}: republicar envelope identico (message_id preservado) exige que os autores fixem "
            "a selecao/quantidade da mensagem antes do congelamento (Testes v0.4 sec. 17); pendente"
        )


_REGISTRY: dict[str, type[Injector]] = {
    "http_duplicate": HttpDuplicate,
    "payment_slow": PaymentMode,
    "payment_unavailable": PaymentMode,
    "app_kill": AppKill,
    "postgres_restart": PostgresRestart,
    "redis_restart": RedisOutage,
    "payment_worker_down": PaymentWorkerDown,
    "amqp_duplicate": PendingC,
    "broker_offline": BrokerOffline,
}


def build_injector(spec: FaultSpec, ctx: InjectionContext) -> Injector:
    return _REGISTRY[spec.name](spec, ctx)
