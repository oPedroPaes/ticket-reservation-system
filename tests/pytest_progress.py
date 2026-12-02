"""Optional progress bar and estimated remaining test duration."""

from time import monotonic

import pytest

total = 0
completed = 0
started = 0.0
case_started = 0.0
durations = []
current_session = None


def format_time(seconds):
    seconds = max(0, int(seconds))
    minutes, seconds = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}"


def pytest_collection_finish(session):
    global total, completed, started, current_session

    current_session = session
    total = len(session.items)
    completed = 0
    started = monotonic()
    durations.clear()

    print(f"\n[PROGRESSO] 0/{total} testes selecionados.", flush=True)


def pytest_runtest_logstart(nodeid, location):
    global case_started

    case_started = monotonic()


@pytest.hookimpl(trylast=True)
def pytest_runtest_logfinish(nodeid, location):
    global completed

    completed += 1
    durations.append(monotonic() - case_started)

    elapsed = monotonic() - started
    remaining = max(0, total - completed)

    # Exclude initial environment startup when more data is available.
    samples = durations[1:] or durations
    average = sum(samples) / len(samples)
    eta = average * remaining

    ratio = completed / max(total, 1)
    width = 30
    filled = int(width * ratio)

    bar = "=" * filled + "-" * (width - filled)

    if current_session.shouldfail or current_session.shouldstop:
        estimate = "execucao interrompida"
    else:
        estimate = format_time(eta)

    print(
        f"\n[PROGRESSO] [{bar}] "
        f"{completed}/{total} ({ratio:.1%})\n"
        f"Decorrido: {format_time(elapsed)} | "
        f"Restante estimado: {estimate}\n",
        flush=True,
    )
