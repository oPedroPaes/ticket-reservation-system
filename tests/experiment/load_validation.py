"""Validação dos registros produzidos durante a execução da carga."""

from __future__ import annotations

import csv
import json
import math
from collections import Counter
from pathlib import Path

from .classification import FINAL_CLASSES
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

    validate_record_values(purchases, requests)
    validate_generator(root, plan)


GENERATOR_COLUMNS = (
    "pid", "window_start_s", "window_end_s", "interval_s",
    "cpu_cores", "rss_bytes", "active_users",
)


def nonnegative_number(value: str) -> float:
    number = float(value)
    require(math.isfinite(number) and number >= 0, "Valor numérico inválido.")
    return number


def nonnegative_int(value: str) -> int:
    number = int(value)
    require(number >= 0, "Contagem inválida.")
    return number


def validate_generator(root: Path, plan: PhasePlan) -> None:
    """Exige evidência contínua do processo Locust durante a medição."""
    rows = read_rows(root / "generator_stats.csv", GENERATOR_COLUMNS)
    require(bool(rows), "Monitoramento do gerador vazio.")
    pids = set()
    windows = []
    previous = None
    for row in rows:
        pid = nonnegative_int(row["pid"])
        start = nonnegative_number(row["window_start_s"])
        end = nonnegative_number(row["window_end_s"])
        interval = nonnegative_number(row["interval_s"])
        nonnegative_number(row["cpu_cores"])
        rss = nonnegative_int(row["rss_bytes"])
        users = nonnegative_int(row["active_users"])
        require(pid > 0 and rss > 0 and users <= plan.users,
                "Identidade ou recursos do gerador inválidos.")
        require(end > start and math.isclose(end - start, interval, abs_tol=1e-6),
                "Intervalo do gerador inválido.")
        require(previous is None or math.isclose(start, previous, rel_tol=0, abs_tol=1e-6),
                "Lacuna ou sobreposição no monitoramento do gerador.")
        previous = end
        pids.add(pid)
        if start >= plan.warmup_end_s and end <= plan.measure_end_s:
            require(users == plan.users, "Concorrência do gerador divergente.")
            windows.append((start, end))
    require(len(pids) == 1, "Processo do gerador mudou durante a carga.")
    # Critério provisório de calibração; não implica ausência de saturação de CPU.
    require(bool(windows) and windows[0][0] - plan.warmup_end_s <= 3
            and plan.measure_end_s - windows[-1][1] <= 3
            and all(end - start <= 3 for start, end in windows),
            "Cobertura temporal insuficiente do gerador.")


def validate_record_values(purchases: list[dict], requests: list[dict]) -> None:
    """Valida a estrutura mínima dos registros sem excluir erros do sistema."""
    originals = {}
    for row in purchases:
        index = nonnegative_int(row["operation_index"])
        quantity = nonnegative_int(row["quantity"])
        nonnegative_number(row["start_offset_ms"])
        nonnegative_number(row["http_latency_ms"])
        require(quantity > 0 and bool(row["idempotency_key"]) and bool(row["event_id"])
                and bool(row["start_utc"]) and bool(row["end_utc"]),
                "Identidade ou timestamp da compra ausente.")
        require(row["outcome_class"] in FINAL_CLASSES, "Classe de compra inválida.")
        for key in ("replay", "censored", "completed_in_drain"):
            require(row[key] in ("True", "False"), "Indicador booleano inválido.")
        for key in ("polling_count", "ticket_queries", "poll_errors"):
            nonnegative_int(row[key])
        if row["e2e_latency_ms"]:
            nonnegative_number(row["e2e_latency_ms"])
        if row["http_status"]:
            require(100 <= int(row["http_status"]) <= 599, "Status HTTP inválido.")
        if row["attempt_kind"] == "original":
            require(row["attempt_id"] == f"{index}.0", "Identificador original inválido.")
            originals[index] = row
    by_attempt = {row["attempt_id"]: row for row in purchases}
    for row in purchases:
        if row["attempt_kind"] == "duplicate":
            index = int(row["operation_index"])
            original = originals.get(index)
            require(original is not None and row["attempt_id"] == f"{index}.1"
                    and all(row[key] == original[key] for key in (
                        "idempotency_key", "event_id", "quantity", "phase")),
                    "Duplicata sem compra original correspondente.")
    for row in requests:
        nonnegative_int(row["seq"])
        nonnegative_number(row["start_offset_ms"])
        nonnegative_number(row["latency_ms"])
        require(bool(row["start_utc"]), "Timestamp HTTP ausente.")
        if row["http_status"]:
            require(100 <= int(row["http_status"]) <= 599, "Status HTTP inválido.")
        if row["name"] == "purchase":
            purchase = by_attempt.get(row["attempt_id"])
            require(row["method"] == "POST" and purchase is not None
                    and row["operation_index"] == purchase["operation_index"]
                    and row["phase"] == purchase["phase"]
                    and row["http_status"] == purchase["http_status"],
                    "Registro POST divergente da compra.")
