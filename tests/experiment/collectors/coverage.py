"""Cobertura dos coletores na janela de medição, sem imputar valores ausentes."""

from collections import defaultdict
import csv
import math
from pathlib import Path


def measurement_coverage(path: Path, lower: float, upper: float,
                         dimension: str | None, expected: set[str],
                         fields: tuple[str, ...]) -> dict:
    groups = defaultdict(list)
    with path.open(newline="", encoding="utf-8") as stream:
        reader = csv.DictReader(stream)
        required = {"t_s", "error", *fields}
        if dimension is not None:
            required.add(dimension)
        if not required.issubset(reader.fieldnames or ()):
            raise ValueError(f"Esquema de coleta inválido: {path.name}")
        for row in reader:
            t = float(row["t_s"])
            if not math.isfinite(t) or t < 0:
                raise ValueError(f"Timestamp de coleta inválido: {path.name}")
            if lower <= t < upper:
                groups[t].append(row)
    complete = []
    for t, rows in sorted(groups.items()):
        if any(row["error"] for row in rows):
            continue
        names = [row[dimension] if dimension is not None else "host" for row in rows]
        if len(names) != len(expected) or set(names) != expected:
            continue
        try:
            values = [float(row[field]) for row in rows for field in fields]
        except (ValueError, TypeError):
            continue
        if all(math.isfinite(value) and value >= 0 for value in values):
            complete.append(t)
    points = [lower, *complete, upper]
    return {
        "measurement_samples": len(groups),
        "complete_samples": len(complete),
        "incomplete_samples": len(groups) - len(complete),
        "first_complete_offset_s": complete[0] - lower if complete else None,
        "last_complete_offset_s": complete[-1] - lower if complete else None,
        "max_gap_s": max(b - a for a, b in zip(points, points[1:])),
    }
