"""Command-line entry point for controlled benchmark pilots."""

import argparse
import fcntl
import json
import os
import platform
import subprocess
import sys

from contextlib import contextmanager
from dataclasses import asdict, replace
from importlib.metadata import version
from pathlib import Path

from .config import (
    ContractParams,
    build_config,
    load_profiles,
    _check_price,
    _check_f3,
)

from .manifest import (
    RunRecorder,
    build_manifest,
    create_run_dir,
    make_run_id,
    utc_now,
    write_json_atomic,
)

from .freeze import FROZEN_PROFILES, authorize_official
from .matrix import build_matrix, summarize
from .phases import PhasePlan
from .routing import load_router
from .runner import ExperimentRunner, RunnerSettings
from .runtime import OperationalRuntime
from .broker_runtime import (
    build_rabbit_fetch,
    build_amqp_channel,
    canonical_target,
)


ROOT = Path(__file__).resolve().parents[2]

LOCK_PATH = (
    Path.home()
    / ".local/state/ticket-reservation-system"
    / "benchmark.lock"
)


class CLIError(RuntimeError):
    pass


def parser():
    p = argparse.ArgumentParser(
        description="Controlled ticket reservation benchmark",
    )

    p.add_argument(
        "--scenario",
        choices=("A", "B", "C"),
    )

    p.add_argument("--profile")
    p.add_argument("--repetition", type=int, default=0)

    p.add_argument("--capacity", type=int)
    p.add_argument("--price")
    p.add_argument("--duplicate-count", type=int)
    p.add_argument("--freeze-file", type=Path)

    p.add_argument(
        "--results-root",
        type=Path,
        default=ROOT / "tests/results",
    )

    mode = p.add_mutually_exclusive_group(required=True)

    mode.add_argument(
        "--dry-run",
        action="store_true",
    )

    mode.add_argument(
        "--list-matrix",
        action="store_true",
    )

    mode.add_argument(
        "--execute-pilot",
        action="store_true",
    )

    mode.add_argument(
        "--execute-official",
        action="store_true",
    )

    p.add_argument(
        "--allow-reset",
        action="store_true",
        help="Explicitly authorize destruction of scenario data",
    )

    return p


def require(condition, message):
    if not condition:
        raise CLIError(message)


def resolve_parameters(cfg, args):
    profile = cfg.profile

    capacity = (
        args.capacity
        if args.capacity is not None
        else profile.capacity
    )

    price = (
        args.price
        if args.price is not None
        else profile.price
    )

    if capacity is not None:
        require(
            type(capacity) is int
            and 0 < capacity <= 2147483647,
            "Invalid capacity",
        )

    if price is not None:
        _check_price(price, profile.name)

    if capacity is not None and price is not None:
        _check_f3(capacity, price, profile.name)

    fault_name = (
        profile.fault.name
        if profile.fault is not None
        else None
    )

    duplicate_count = args.duplicate_count

    if duplicate_count is not None:
        require(
            fault_name == "amqp_duplicate",
            "Duplicate count only applies to AMQP duplication",
        )

        require(
            duplicate_count > 0,
            "Duplicate count must be positive",
        )

    pending = []

    if capacity is None:
        pending.append("capacity")

    if price is None:
        pending.append("price")

    if (
        fault_name == "amqp_duplicate"
        and duplicate_count is None
    ):
        pending.append("duplicate_count")

    return {
        "capacity": capacity,
        "price": price,
        "duplicate_count": duplicate_count,
        "pending_parameters": pending,
    }


@contextmanager
def benchmark_lock(path=LOCK_PATH):
    path = Path(path)

    path.parent.mkdir(
        parents=True,
        exist_ok=True,
        mode=0o700,
    )

    # Keep the lock file: deleting it could permit a
    # second process to lock a different inode.

    with path.open("a+") as stream:
        try:
            fcntl.flock(
                stream.fileno(),
                fcntl.LOCK_EX | fcntl.LOCK_NB,
            )

        except BlockingIOError as exc:
            raise CLIError(
                "Another benchmark execution is active"
            ) from exc

        try:
            yield

        finally:
            fcntl.flock(
                stream.fileno(),
                fcntl.LOCK_UN,
            )


def effective_config(cfg, args, params):
    plan = PhasePlan.from_profile(cfg.profile)

    return {
        "scenario": cfg.scenario,
        "profile": asdict(cfg.profile),
        "contract": asdict(cfg.contract),
        "repetition": cfg.repetition,
        "load_seed": cfg.load_seed,
        "effective_parameters": params,
        "phase_plan": asdict(plan),
        "official_ready": bool(args.execute_official and cfg.profile.official_ready),
        "profile_official_ready": cfg.profile.official_ready,
        "mode": (
            "dry_run" if args.dry_run else "official" if args.execute_official else "pilot"
        ),
    }


def git_metadata(root):
    def git(*args):
        return subprocess.check_output(
            ["git", *args],
            cwd=root,
            text=True,
            timeout=10,
        ).strip()

    return {
        "head": git("rev-parse", "HEAD"),
        "branch": git("branch", "--show-current"),
        "dirty": bool(
            git("status", "--porcelain")
        ),
    }


def validate_execution(cfg, args, params):
    require(
        not args.execute_official or args.freeze_file is not None,
        "Official execution blocked until experimental freeze",
    )

    require(
        args.allow_reset,
        "Pilot execution requires --allow-reset",
    )

    require(
        not params["pending_parameters"],
        "Missing pilot parameters: "
        + ", ".join(params["pending_parameters"]),
    )

    if cfg.scenario == "C":
        canonical_target()

    fault = cfg.profile.fault

    if fault is not None and fault.name == "amqp_duplicate":
        require(
            bool(os.environ.get("TCC_BENCHMARK_AMQP_URL")),
            "Explicit benchmark AMQP URL required",
        )


def execute_pilot(cfg, args, params, root):
    validate_execution(cfg, args, params)

    router = load_router(
        root / "tests/config/targets.yaml",
        cfg.scenario,
    )

    with benchmark_lock():
        metadata = git_metadata(root)
        freeze_evidence = None
        if args.execute_official:
            freeze_evidence = authorize_official(
                cfg, params, args.freeze_file, metadata, root=root,
            )
            cfg = replace(cfg, extra={**cfg.extra, "profiles_file": FROZEN_PROFILES})
        rabbit_fetch = None
        amqp_channel = None

        if cfg.scenario == "C":
            rabbit_fetch = build_rabbit_fetch()

            fault = cfg.profile.fault

            if (
                fault is not None
                and fault.name == "amqp_duplicate"
            ):
                amqp_channel = build_amqp_channel(
                    os.environ["TCC_BENCHMARK_AMQP_URL"]
                )

        run_id = make_run_id(cfg)

        run_dir = create_run_dir(
            args.results_root,
            run_id,
        )

        manifest = build_manifest(
            cfg,
            run_id,
            created_at=utc_now(),
            system_commit=metadata["head"],
            infra_commit=metadata["head"],
            dependencies={
                name: version(name)
                for name in (
                    "locust",
                    "gevent",
                    "psycopg",
                    "redis",
                    "httpx",
                    "aio-pika",
                    "matplotlib",
                    "PyYAML",
                )
            },
            hardware={
                "logical_cpus": os.cpu_count(),
                "platform": platform.platform(),
                "python": platform.python_version(),
            },
        )

        manifest["official"] = bool(args.execute_official)
        manifest["execution_mode"] = "official" if args.execute_official else "pilot"
        if freeze_evidence is not None:
            manifest["freeze"] = freeze_evidence
        manifest["git"] = metadata
        manifest["effective_parameters"] = params

        recorder = RunRecorder(
            run_dir,
            manifest,
        )

        recorder.write_config_snapshot(
            effective_config(cfg, args, params)
        )

        if not args.execute_official:
            recorder.add_limitation(
                "Uncalibrated pilot; not an official experimental observation."
            )

        if metadata["dirty"]:
            recorder.add_limitation(
                "Working tree differs from recorded HEAD."
            )

        try:
            runtime = OperationalRuntime(
                cfg,
                router,
                run_dir,
                root,
                run_id=run_id,
                capacity=params["capacity"],
                price=params["price"],
                duplicate_count=params["duplicate_count"],
                rabbit_fetch=rabbit_fetch,
                amqp_channel_factory=amqp_channel,
            )

            runner = ExperimentRunner(
                cfg,
                recorder,
                runtime.steps,
                RunnerSettings(
                    require_official=args.execute_official,
                ),
            )

            state = runner.execute()

        except Exception as exc:
            recorder.add_error(
                f"{type(exc).__name__}: {exc}"
            )

            recorder.set_state(
                "failed",
                str(exc),
            )

            state = "failed"

        print(json.dumps({
            "run_id": run_id,
            "run_dir": str(run_dir),
            "state": state,
            "official": bool(args.execute_official),
        }, indent=2))

        return 0 if state == "finished" else 1


def main(argv=None, *, root=ROOT):
    args = parser().parse_args(argv)
    root = Path(root)

    try:
        contract = ContractParams.from_env_file(
            root / "common.env"
        )

        require(not args.execute_official or args.freeze_file is not None,
                "Official execution blocked until experimental freeze")
        profiles = load_profiles(
            root / (FROZEN_PROFILES if args.execute_official else "tests/config/experiment_profiles.yaml"),
            contract,
        )

        if args.list_matrix:
            specs = build_matrix(
                profiles,
                selection=(
                    [args.profile]
                    if args.profile else None
                ),
                scenarios=(
                    [args.scenario]
                    if args.scenario else ("A", "B", "C")
                ),
            )

            print(json.dumps({
                "summary": summarize(specs),
                "runs": [
                    asdict(spec)
                    for spec in specs
                ],
            }, indent=2))

            return 0

        require(
            args.scenario is not None,
            "--scenario required",
        )

        require(
            args.profile is not None,
            "--profile required",
        )

        cfg = build_config(
            scenario=args.scenario,
            profile_name=args.profile,
            profiles=profiles,
            contract=contract,
            repetition=args.repetition,
        )

        params = resolve_parameters(cfg, args)

        if args.dry_run:
            print(json.dumps(
                effective_config(cfg, args, params),
                indent=2,
            ))

            return 0

        return execute_pilot(
            cfg, args, params, root,
        )

    except Exception as exc:
        print(
            f"Benchmark error: {exc}",
            file=sys.stderr,
        )

        return 2


if __name__ == "__main__":
    raise SystemExit(main())
