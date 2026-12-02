"""E4a - Guardas de seguranca: nenhuma acao destrutiva contra ambiente nao autorizado.

Porta ou nome coincidente NAO bastam. Exige-se: projeto Compose esperado (label),
container pertencente ao conjunto autorizado, volumes esperados e sonda de identidade
(token SQL / run_id Redis) injetada pelo chamador. Comandos sao listas de argumentos
(nunca shell).
"""

from __future__ import annotations

import json
import subprocess
from dataclasses import dataclass
from typing import Callable, Iterable, Mapping, Sequence

ALLOWED_ACTIONS = frozenset({"stop", "start", "kill", "restart", "unpause", "pause"})
PROJECT_LABEL = "com.docker.compose.project"
SERVICE_LABEL = "com.docker.compose.service"


class GuardError(RuntimeError):
    pass


@dataclass(frozen=True, slots=True)
class ExpectedIdentity:
    compose_project: str
    services: Mapping[str, str]            # servico logico -> nome do servico Compose
    volume_prefix: str | None = None       # volumes devem comecar assim (ex.: nome do projeto)

    def __post_init__(self):
        if not self.compose_project or not self.compose_project.startswith("ticket-reservation-"):
            raise GuardError("projeto Compose nao autorizado (esperado prefixo ticket-reservation-)")


Runner = Callable[[Sequence[str]], tuple[int, str]]


def default_runner(args: Sequence[str]) -> tuple[int, str]:
    p = subprocess.run(list(args), capture_output=True, text=True, timeout=120, shell=False)
    return p.returncode, (p.stdout if p.returncode == 0 else p.stderr)


class SafeDocker:
    """Executa acoes docker somente contra containers que passam em todas as guardas."""

    def __init__(self, identity: ExpectedIdentity, *, runner: Runner = default_runner,
                 identity_probe: Callable[[], bool] | None = None, docker_bin: str = "docker"):
        self.id, self._run, self._probe, self._bin = identity, runner, identity_probe, docker_bin
        self._verified: dict[str, str] = {}

    def _inspect(self, name: str) -> dict:
        rc, out = self._run([self._bin, "inspect", name])
        if rc != 0:
            raise GuardError(f"container {name!r} nao encontrado/inspecionavel")
        try:
            data = json.loads(out)[0]
        except (ValueError, IndexError, KeyError) as exc:
            raise GuardError("saida de docker inspect invalida") from exc
        return data

    def verify_target(self, logical: str) -> str:
        """Valida identidade completa do alvo e retorna o ID do container."""
        if logical not in self.id.services:
            raise GuardError(f"servico {logical!r} nao autorizado")
        expected_service = self.id.services[logical]
        # nome do container derivado do projeto/servico (Compose v2): project-service-1
        name = f"{self.id.compose_project}-{expected_service}-1"
        data = self._inspect(name)
        labels = (data.get("Config") or {}).get("Labels") or {}
        if labels.get(PROJECT_LABEL) != self.id.compose_project:
            raise GuardError(f"{name}: projeto Compose diferente do esperado")
        if labels.get(SERVICE_LABEL) != expected_service:
            raise GuardError(f"{name}: servico Compose diferente do esperado")
        if self.id.volume_prefix:
            for m in data.get("Mounts") or []:
                if m.get("Type") == "volume" and not str(m.get("Name", "")).startswith(self.id.volume_prefix):
                    raise GuardError(f"{name}: volume fora do projeto ({m.get('Name')})")
        if self._probe is not None and not self._probe():
            raise GuardError("sonda de identidade (token SQL / run_id Redis) nao confirmou o ambiente")
        self._verified[logical] = name
        return name

    def act(self, logical: str, action: str) -> tuple[int, str]:
        if self._run is default_runner:
            raise GuardError(
                "real Docker interventions require validated operational wiring"
            )
        if action not in ALLOWED_ACTIONS:
            raise GuardError(f"acao nao permitida: {action!r}")
        name = self.verify_target(logical)       # revalida a CADA acao destrutiva
        return self._run([self._bin, action, name])

    def is_running(self, logical: str) -> bool:
        name = self.verify_target(logical)
        rc, out = self._run([self._bin, "inspect", "--format", "{{.State.Running}}", name])
        return rc == 0 and out.strip().lower() == "true"

    def other_projects_untouched(self, names: Iterable[str]) -> None:
        for n in names:
            if not n.startswith(self.id.compose_project):
                raise GuardError(f"{n!r} fora do projeto autorizado")
