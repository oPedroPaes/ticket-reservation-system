"""Seed the three-store deployment using the same manifest and Redis protocol."""
import asyncio
import json
import os
from decimal import Decimal
from pathlib import Path
from tempfile import NamedTemporaryFile
from uuid import UUID

from ops.scenario_c.broker import Broker
from ops.scenario_c.config import ROLES, TABLES, target
from ops.scenario_c.environment import Environment, require
from ops.scenario_c.operational_lock import exclusive
from ops.scenario_c.reset import check_empty_sql


def check_seed_sql(env, rows):
    for role in ROLES:
        with env.database(role) as conn:
            if role == "reservation":
                actual = conn.execute("SELECT id, name, description, event_date, capacity, available_quantity, price, created_at FROM public.events ORDER BY id").fetchall()
                require(actual == sorted(rows, key=lambda row: row[0]), "Seeded SQL events changed")
            for table in TABLES[role]:
                if table != "events":
                    require(conn.execute(f"SELECT NOT EXISTS (SELECT 1 FROM public.{table})").fetchone()[0], f"Nonempty seeded table: {role}.{table}")
            if role == "payment":
                require(conn.execute("SELECT id, mode FROM public.test_payment_fault").fetchall() == [(1, "normal")], "Payment fault mode changed")


def seed_c(manifest, output):
    from ops.seed_data import (EVENT_TIMESTAMP, INSERT_EVENT_SQL, check_redis_empty,
                               initialize_redis_events)
    destination = target()
    output = output.resolve()
    temp = None
    try:
        with NamedTemporaryFile(mode="w", encoding="utf-8", newline="\n", dir=output.parent,
                                prefix=f".{output.name}.", suffix=".tmp", delete=False) as stream:
            temp = Path(stream.name)
            json.dump(manifest, stream, indent=2, ensure_ascii=False)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        with exclusive(destination.project) as operation:
            operation.require_clean()
            env = Environment(destination)
            broker = Broker(env)
            env.preflight(broker)
            operation.begin("seed")
            try:
                env.stop()
                env.preflight(broker)
                check_empty_sql(env)
                snap = broker.snapshot()
                broker.require_idle(snap)
                require(broker.empty(snap), "RabbitMQ environment is not clean")
                asyncio.run(check_redis_empty("C"))
                rows = [(UUID(e["id"]), f"Event {i}", f"Experimental event {i}", EVENT_TIMESTAMP,
                         e["capacity"], e["capacity"], Decimal(e["price"]), EVENT_TIMESTAMP)
                        for i, e in enumerate(manifest)]
                with env.database("reservation") as conn:
                    with conn.transaction():
                        with conn.cursor() as cursor:
                            cursor.execute("SET LOCAL search_path TO public")
                            cursor.execute("LOCK TABLE public.events, public.reservations, public.idempotency_keys, public.outbox_events, public.processed_events IN SHARE ROW EXCLUSIVE MODE")
                            cursor.execute("SELECT count(*) FROM public.events")
                            require(cursor.fetchone()[0] == 0, "Events table is not empty")
                            cursor.executemany(INSERT_EVENT_SQL, rows)
                            cursor.execute("SELECT id, name, description, event_date, capacity, available_quantity, price, created_at FROM public.events ORDER BY id")
                            require(cursor.fetchall() == sorted(rows, key=lambda row: row[0]), "SQL seed validation failed")
                env.check_identity()
                env.check_redis()
                asyncio.run(initialize_redis_events("C", manifest))
                env.preflight(broker)
                check_seed_sql(env, rows)
                snap = broker.snapshot()
                broker.require_idle(snap)
                require(broker.empty(snap), "RabbitMQ repopulated during seed")
                env.start(broker)
                require(broker.empty(broker.snapshot()), "RabbitMQ repopulated after seed")
                env.check_redis()
                check_seed_sql(env, rows)
                os.replace(temp, output)
                operation.finish()
            except BaseException:
                env.stop_after_failure()
                raise
    finally:
        if temp is not None:
            temp.unlink(missing_ok=True)
    print(f"Scenario C: {len(manifest)} events created.")
    print(f"Manifest: {output}")
