"""E3d - Matriz experimental: ordem intercalada e pareada por (perfil, repeticao); execucao retomavel."""

from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Iterable, Mapping, Sequence

from .config import LoadProfile

ROTATIONS = ("ABC", "BCA", "CAB")
PAIR_ROTATIONS = {("B", "C"): ("BC", "CB"), ("A", "B"): ("AB", "BA"), ("A", "C"): ("AC", "CA")}


@dataclass(frozen=True, slots=True)
class RunSpec:
    profile: str
    repetition: int
    scenario: str
    block: int
    position: int

    @property
    def key(self) -> str:
        return f"{self.profile}|r{self.repetition}|{self.scenario}"


def scenario_order(applicable: Sequence[str], block: int) -> list[str]:
    """Rotacao ABC/BCA/CAB entre blocos; para 2 cenarios alterna a ordem; 1 cenario: fixo."""
    app = tuple(s for s in "ABC" if s in applicable)
    if len(app) == 3:
        rot = ROTATIONS[block % 3]
        return list(rot)
    if len(app) == 2:
        return list(PAIR_ROTATIONS[app][block % 2])
    return list(app)


def build_matrix(profiles: Mapping[str, LoadProfile], selection: Iterable[str] | None = None,
                 scenarios: Sequence[str] = ("A", "B", "C")) -> list[RunSpec]:
    names = list(selection) if selection is not None else list(profiles)
    unknown = [n for n in names if n not in profiles]
    if unknown:
        raise ValueError(f"perfis desconhecidos: {unknown}")
    specs: list[RunSpec] = []
    block = 0
    for name in names:
        p = profiles[name]
        applicable = [s for s in scenarios if p.applies_to(s)]
        if not applicable:
            continue
        for rep in range(p.repetitions):
            for pos, scn in enumerate(scenario_order(applicable, block)):
                specs.append(RunSpec(name, rep, scn, block, pos))
            block += 1
    return specs


def summarize(specs: Sequence[RunSpec]) -> dict:
    by: dict[str, int] = {}
    for s in specs:
        by[s.profile] = by.get(s.profile, 0) + 1
    return {"total": len(specs), "by_profile": by}


def execute_matrix(specs: Sequence[RunSpec], run_one: Callable[[RunSpec], str], *, journal: Path,
                   stop_on_failure: bool = False) -> dict[str, str]:
    """Executa em ordem; registra cada resultado no diario (JSON lines) e retoma pulando os ja concluidos.
    Falhas nao interrompem a matriz por padrao e NUNCA descartam resultados anteriores."""
    done: dict[str, str] = {}
    journal = Path(journal)
    if journal.exists():
        for line in journal.read_text().splitlines():
            rec = json.loads(line)
            done[rec["key"]] = rec["state"]
    results = dict(done)
    for spec in specs:
        if spec.key in done and done[spec.key] == "finished":
            continue
        try:
            state = run_one(spec)
        except Exception as exc:  # falha inesperada do executor: registrar e seguir
            state = f"executor_error:{type(exc).__name__}"
        results[spec.key] = state
        with open(journal, "a", encoding="utf-8") as fh:
            fh.write(json.dumps({"key": spec.key, "state": state, "block": spec.block}) + "\n")
        if stop_on_failure and state != "finished":
            break
    return results
