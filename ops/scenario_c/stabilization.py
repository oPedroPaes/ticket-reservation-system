"""Fail-closed repeated observation, not a distributed transaction."""
import asyncio
import time

from ops.redis_diagnostics import collect_redis_diagnostics
from ops.scenario_c.broker import Broker
from ops.scenario_c.config import APPLICATIONS, target
from ops.scenario_c.environment import Environment
from ops.scenario_c.invariants import evaluate
from ops.scenario_c.operational_lock import exclusive
from ops.scenario_c.snapshots import collect, fingerprint, redis_fingerprint


def empty_report(grace, interval):
    return {"scenario": "C", "checked_at": None, "expiration_grace_seconds": grace,
            "expirer_interval_seconds": interval, "expiration_threshold_seconds": grace + interval,
            "overbooking": None, "unsold_temporarily": None, "drift": None, "expired_pending": None,
            "status_counts": None, "cancel_reason_counts": None, "counts": None, "events": [],
            "violations": [], "dlq_messages": None, "unroutable_messages": None}


def observe(env, broker, grace, interval):
    env.check_identity()
    before = broker.snapshot()
    checked_at, data = collect(env)
    report, cross, outbox = evaluate(data, checked_at, grace, interval)
    redis = asyncio.run(collect_redis_diagnostics(report["events"], scenario="C"))
    after = broker.snapshot()
    env.check_identity()
    env.check_redis()
    running = {name: env.containers[name]["State"]["Running"] for name in APPLICATIONS}
    messaging = {**Broker.diagnostics(after), **outbox, "application_processes_running": running}
    report["redis_diagnostics"] = redis
    report["messaging_diagnostics"] = messaging
    report["drift"] = redis["drift"]
    report["dlq_messages"] = messaging["dlq_messages"]
    report["unroutable_messages"] = messaging["unroutable_messages"]
    report["violations"].extend(redis["violations"])
    complete = (before == after and redis["status"] != "inconclusive"
                and redis["drift_complete"] and redis["run_id"] == env.redis_id)
    work = bool(messaging["outbox_pending"] or messaging["active_messages"])
    if messaging["outbox_pending"]:
        report["violations"].append({"code": "OUTBOX_PENDING", "count": messaging["outbox_pending"]})
    if messaging["active_messages"]:
        report["violations"].append({"code": "BROKER_BACKLOG", "count": messaging["active_messages"]})
    if not messaging["consumers_ready"]:
        report["violations"].append({"code": "BROKER_CONSUMERS_NOT_READY"})
    if not all(running.values()):
        report["violations"].append({"code": "APPLICATION_PROCESSES_NOT_RUNNING"})
    if messaging["dlq_messages"]:
        report["violations"].append({"code": "DLQ_NOT_EMPTY", "count": messaging["dlq_messages"]})
    if messaging["unroutable_messages"]:
        report["violations"].append({"code": "UNROUTABLE_NOT_EMPTY", "count": messaging["unroutable_messages"]})
    if work:
        # Cross-store state mismatches may be legitimate while the Saga runs.
        report["deferred_cross_store_checks"] = cross
    else:
        report["violations"].extend(cross)
    # IDs, states, values and Redis observation identities are compared, not counts.
    digest = fingerprint({"sql": fingerprint(data), "redis": redis_fingerprint(redis), "broker": after, "running": running})
    return report, digest, complete


def repeated_observation(observe_once, *, attempts=3, interval=1):
    previous = None
    last = None
    records = []
    for index in range(attempts):
        last, digest, complete = observe_once()
        records.append({"number": index + 1, "fingerprint": digest, "complete": complete})
        if complete and previous == digest:
            last["stabilization_diagnostics"] = {"status": "not_stabilized" if last["violations"] else "consistent",
                                                 "stable": True, "observations": records}
            return last
        previous = digest if complete else None
        if index + 1 < attempts:
            time.sleep(interval)
    last["drift"] = None
    last["stabilization_diagnostics"] = {"status": "inconclusive", "stable": False, "observations": records,
                                        "reason": "NO_TWO_COMPLETE_STABLE_OBSERVATIONS"}
    return last


def verify_c(grace, interval):
    # The CLI must emit the common schema even when an observation cannot start.
    try:
        destination = target()
        with exclusive(destination.project) as operation:
            operation.require_clean()
            env = Environment(destination)
            broker = Broker(env)
            env.preflight(broker)
            report = repeated_observation(lambda: observe(env, broker, grace, interval))
            return report
    except Exception as exc:
        report = empty_report(grace, interval)
        report["stabilization_diagnostics"] = {"status": "inconclusive", "stable": False,
                                              "reason": "OPERATIONAL_ERROR", "error": f"{type(exc).__name__}: {exc}"}
        return report
