"""Validação dos registros produzidos durante a execução da carga."""

from __future__ import annotations

import csv
import json
import math
from collections import Counter
from pathlib import Path

from .phases import MEASURE, RAMP, WARMUP, PhasePlan
from .records import PURCHASE_COLUMNS, REQUEST_COLUMNS


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def read_rows(path: Path, columns: tuple[str, ...]) -> list[dict]:
    with path.open(newline="", encoding="utf-8") as stream:
        reader = csv.DictReader(stream)
        require(
            tuple(reader.fieldnames or ()) == columns,
            f"Esquema inválido: {path.name}",
        )
        rows = list(reader)

    require(
        all(None not in row and None not in row.values() for row in rows),
        f"Registro incompleto: {path.name}",
    )
    return rows


def validate_load_evidence(
    run_dir: Path,
    plan: PhasePlan,
    run_id: str,
) -> None:
    """Distingue falhas instrumentais de respostas legítimas do sistema."""

    root = Path(run_dir)

    completion = json.loads(
        (root / "load_completion.json").read_text(encoding="utf-8")
    )

    require(
        completion["normal_shape_end"] is True,
        "Encerramento normal da carga não demonstrado.",
    )

    elapsed = completion["elapsed_s"]

    require(
        type(elapsed) in (int, float)
        and math.isfinite(elapsed)
        and elapsed >= plan.measure_end_s,
        "Janela de medição incompleta.",
    )

    require(
        type(completion["inflight"]) is int
        and completion["inflight"] == 0,
        "Operações admitidas permaneceram em andamento.",
    )

    with (root / "locust_exceptions.csv").open(
        newline="", encoding="utf-8"
    ) as stream:
        reader = csv.DictReader(stream)

        require(
            {"Count", "Message", "Traceback"}.issubset(
                reader.fieldnames or []
            ),
            "Relatório de exceções inválido.",
        )

        require(
            not list(reader),
            "Locust registrou exceções internas.",
        )

    purchases = read_rows(root / "purchases.csv", PURCHASE_COLUMNS)
    requests = read_rows(root / "requests.csv", REQUEST_COLUMNS)

    require(
        len(purchases) == completion["purchase_rows"],
        "Quantidade de registros de compras divergente.",
    )

    require(
        len(requests) == completion["request_rows"],
        "Quantidade de registros HTTP divergente.",
    )

    require(
        all(row["run_id"] == run_id for row in purchases + requests),
        "Registros pertencentes a outra execução.",
    )

    attempt_ids = [row["attempt_id"] for row in purchases]

    require(
        len(attempt_ids) == len(set(attempt_ids)),
        "Identificadores de tentativas duplicados.",
    )

    require(
        all(
            row["attempt_kind"] in {"original", "duplicate"}
            for row in purchases
        ),
        "Tipo de tentativa inválido.",
    )

    phases = {RAMP, WARMUP, MEASURE}
    admitted = completion["admitted"]

    require(
        set(admitted) == phases
        and all(type(n) is int and n >= 0 for n in admitted.values()),
        "Contagem de admissões inválida.",
    )

    originals = Counter(
        row["phase"]
        for row in purchases
        if row["attempt_kind"] == "original"
    )

    require(
        originals == Counter(admitted),
        "Operações admitidas sem registro correspondente.",
    )

    require(
        all(originals[phase] > 0 for phase in phases),
        "Fase de carga sem operações registradas.",
    )

    http_attempts = Counter(
        row["attempt_id"]
        for row in requests
        if row["name"] == "purchase"
    )

    require(
        http_attempts == Counter(attempt_ids),
        "Correspondência entre compras e requisições HTTP inválida.",
    )
