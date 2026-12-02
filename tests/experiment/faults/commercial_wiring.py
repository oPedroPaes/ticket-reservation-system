"""Operational wiring for payment faults and AMQP duplicates."""

from contextlib import asynccontextmanager

import aio_pika

from psycopg.rows import dict_row

from ops.common import connect_database

from .commercial import (
    AmqpDuplicateControl,
    CommercialFaultControl,
    PaymentFaultControl,
    require,
)


CANDIDATE_SQL = """
    SELECT
        message_id,
        aggregate_id,
        routing_key,
        payload,
        published_at
    FROM outbox_events
    WHERE published_at IS NOT NULL
      AND routing_key = %s
    ORDER BY published_at, message_id
    LIMIT %s
"""


def select_reservation_events(
    count,
    *,
    connect=connect_database,
):
    """Select already published original reservation events."""

    require(
        type(count) is int and count > 0,
        "Invalid duplicate count",
    )

    with connect(
        "C", database="reservation"
    ) as connection:

        with connection.transaction():
            with connection.cursor(
                row_factory=dict_row
            ) as cursor:

                cursor.execute(
                    "SET TRANSACTION READ ONLY"
                )

                cursor.execute(
                    "SET LOCAL statement_timeout = '2000ms'"
                )

                cursor.execute(
                    CANDIDATE_SQL,
                    ("reservation.created", count),
                )

                rows = cursor.fetchall()

    return [
        {
            **row,
            "service": "reservation",
        }
        for row in rows
    ]


def confirmed_channel_factory(amqp_url):
    """Create one bounded connection with publisher confirms."""

    require(
        isinstance(amqp_url, str)
        and bool(amqp_url),
        "AMQP connection URL required",
    )

    @asynccontextmanager
    async def open_channel():
        connection = await aio_pika.connect(
            amqp_url,
            timeout=5,
        )

        try:
            channel = await connection.channel(
                publisher_confirms=True,
                on_return_raises=True,
            )

            try:
                yield channel
            finally:
                await channel.close()

        finally:
            await connection.close()

    return open_channel


def build_commercial_control(
    scenario,
    fault,
    run_dir,
    identity,
    probes,
    *,
    duplicate_count=None,
    channel_factory=None,
    select_candidates=select_reservation_events,
    post=None,
):
    if fault is None:
        return None

    name = fault.name

    if name not in (
        "payment_slow",
        "payment_unavailable",
        "amqp_duplicate",
    ):
        return None

    def authorize():
        records = identity.verify()
        probes.proof(records, require_http=False)
        identity.verify()

    if name in (
        "payment_slow",
        "payment_unavailable",
    ):
        payment = PaymentFaultControl(
            scenario,
            authorize,
            post=post,
        )

        return CommercialFaultControl(payment)

    require(
        scenario == "C",
        "AMQP duplication requires scenario C",
    )

    require(
        channel_factory is not None,
        "AMQP channel factory required",
    )

    amqp = AmqpDuplicateControl(
        authorize,
        select_candidates,
        channel_factory,
        run_dir / "amqp_duplicates.jsonl",
        expected_count=duplicate_count,
        authorize_connected=identity.verify,
    )

    return CommercialFaultControl(
        payment=None,
        amqp=amqp,
    )
