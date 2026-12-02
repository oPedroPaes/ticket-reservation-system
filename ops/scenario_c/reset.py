"""Distributed reset; a partial operation is never marked successful."""
from ops.scenario_c.broker import Broker
from ops.scenario_c.config import ROLES, TABLES, target
from ops.scenario_c.environment import Environment, require
from ops.scenario_c.operational_lock import exclusive


def check_empty_sql(env):
    for role in ROLES:
        with env.database(role) as conn:
            for table in TABLES[role]:
                require(conn.execute(f"SELECT NOT EXISTS (SELECT 1 FROM public.{table})").fetchone()[0],
                        f"Nonempty table: {role}.{table}; reset required")
            if role == "payment":
                require(conn.execute("SELECT id, mode FROM public.test_payment_fault").fetchall() == [(1, "normal")],
                        "Payment fault mode is not normal")


def reset_sql(env):
    for role in ("ticket", "payment", "reservation"):
        env.require_stopped()
        tables = TABLES[role] + (("test_payment_fault",) if role == "payment" else ())
        with env.database(role) as conn:
            with conn.transaction():
                conn.execute("TRUNCATE TABLE " + ", ".join(f"public.{table}" for table in tables))
                if role == "payment":
                    conn.execute("INSERT INTO public.test_payment_fault (id, mode) VALUES (1, 'normal')")
        print(f"Database reset: {role}", flush=True)
    check_empty_sql(env)


def reset_c():
    destination = target()
    with exclusive(destination.project) as operation:
        env = Environment(destination)
        broker = Broker(env)
        env.preflight(broker)
        operation.begin("reset")
        try:
            env.stop()
            env.preflight(broker)
            broker.drain_and_purge()
            reset_sql(env)
            env.require_stopped()
            env.check_redis()
            require(env.exec("redis", "redis-cli", "--raw", "-n", "0", "FLUSHDB", "SYNC") == "OK",
                    "Redis FLUSHDB failed")
            require(env.exec("redis", "redis-cli", "--raw", "-n", "0", "DBSIZE") == "0", "Redis is not empty")
            env.preflight(broker)
            check_empty_sql(env)
            snap = broker.snapshot()
            broker.require_idle(snap)
            require(broker.empty(snap), "RabbitMQ is not empty before start")
            env.start(broker)
            check_empty_sql(env)
            require(broker.empty(broker.snapshot()), "RabbitMQ repopulated after start")
            env.check_redis()
            operation.finish()
        except BaseException:
            env.stop_after_failure()
            raise
    print("Scenario C reset completed.")
