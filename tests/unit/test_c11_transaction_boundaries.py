"""CT03 and CT04: transactional interruption boundaries."""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from shared.messaging.envelope import decode_event
from shared.messaging.inbox import TransactionalInboxHandler
from shared.messaging.outbox_relay import OutboxRelay

from tests.unit.test_c11_messaging import (
    make_message,
    make_harness,
)


def make_event():
    return decode_event(make_message().body)


def make_context(uow):
    context = MagicMock()

    context.__aenter__ = AsyncMock(
        return_value=uow
    )

    context.__aexit__ = AsyncMock(
        return_value=False
    )

    return context


@pytest.mark.asyncio
async def test_outbox_interruption_after_publish_confirmation():
    event = make_event()

    record = SimpleNamespace(
        message_id=event.message_id,
        aggregate_id=event.aggregate_id,
        routing_key="reservation.created",
        payload=event.model_dump(mode="json"),
    )

    publisher = SimpleNamespace(
        publish_event=AsyncMock()
    )

    uow = SimpleNamespace(
        outbox=SimpleNamespace(
            get_pending_for_update=AsyncMock(
                return_value=record
            ),
            mark_published=AsyncMock(
                side_effect=[
                    asyncio.CancelledError(),
                    True,
                ]
            ),
        ),
        commit=AsyncMock(),
    )

    context = make_context(uow)

    relay = OutboxRelay(
        uow_factory=lambda: context,
        publisher=publisher,
    )

    with pytest.raises(asyncio.CancelledError):
        await relay.publish_one()

    publisher.publish_event.assert_awaited_once_with(
        event
    )

    uow.commit.assert_not_awaited()

    assert (
        context.__aexit__.await_args.args[0]
        is asyncio.CancelledError
    )

    # Simulated restart with the original pending row.
    assert await relay.publish_one() is True

    assert publisher.publish_event.await_count == 2

    first, second = (
        publisher.publish_event.await_args_list
    )

    assert first.args[0] == second.args[0]

    assert (
        first.args[0].message_id
        == second.args[0].message_id
    )

    uow.commit.assert_awaited_once_with()


@pytest.mark.asyncio
async def test_outbox_interruption_before_marker_commit():
    event = make_event()

    timeline = []

    async def publish(received):
        assert received == event
        timeline.append("publish_confirmed")

    async def mark(mid):
        assert mid == event.message_id
        timeline.append("marker_updated")
        return True

    async def commit():
        timeline.append("commit_interrupted")
        raise asyncio.CancelledError()

    uow = SimpleNamespace(
        outbox=SimpleNamespace(
            get_pending_for_update=AsyncMock(
                return_value=SimpleNamespace(
                    message_id=event.message_id,
                    aggregate_id=event.aggregate_id,
                    routing_key="reservation.created",
                    payload=event.model_dump(mode="json"),
                )
            ),
            mark_published=AsyncMock(
                side_effect=mark
            ),
        ),
        commit=AsyncMock(side_effect=commit),
    )

    context = make_context(uow)

    relay = OutboxRelay(
        uow_factory=lambda: context,
        publisher=SimpleNamespace(
            publish_event=AsyncMock(
                side_effect=publish
            )
        ),
    )

    with pytest.raises(asyncio.CancelledError):
        await relay.publish_one()

    assert timeline == [
        "publish_confirmed",
        "marker_updated",
        "commit_interrupted",
    ]

    assert (
        context.__aexit__.await_args.args[0]
        is asyncio.CancelledError
    )


@pytest.mark.asyncio
async def test_inbox_interruption_before_commit():
    event = make_event()

    uow = SimpleNamespace(
        inbox=SimpleNamespace(
            try_register=AsyncMock(
                return_value=True
            )
        ),
        commit=AsyncMock(),
    )

    context = make_context(uow)

    handler = AsyncMock(
        side_effect=asyncio.CancelledError
    )

    inbox = TransactionalInboxHandler(
        uow_factory=lambda: context,
        handlers={
            event.event_type: handler
        },
    )

    with pytest.raises(asyncio.CancelledError):
        await inbox(event)

    uow.inbox.try_register.assert_awaited_once_with(
        event.message_id
    )

    handler.assert_awaited_once_with(
        event,
        uow,
    )

    uow.commit.assert_not_awaited()

    assert (
        context.__aexit__.await_args.args[0]
        is asyncio.CancelledError
    )


@pytest.mark.asyncio
async def test_inbox_commit_precedes_ack_and_redelivery_deduplicates():
    message = make_message()

    event = decode_event(message.body)

    timeline = []

    uow = SimpleNamespace(
        inbox=SimpleNamespace(
            try_register=AsyncMock(
                side_effect=[True, False]
            )
        ),
        commit=AsyncMock(),
    )

    context = make_context(uow)

    async def business_handler(received, active_uow):
        assert received == event
        assert active_uow is uow
        timeline.append("business_effect")

    async def commit():
        timeline.append("commit")

    uow.commit.side_effect = commit

    handler = AsyncMock(
        side_effect=business_handler
    )

    inbox = TransactionalInboxHandler(
        uow_factory=lambda: context,
        handlers={
            event.event_type: handler
        },
    )

    harness = make_harness(message)

    async def invoke_inbox(received):
        await inbox(received)

    harness.handler.side_effect = invoke_inbox

    async def interrupted_ack():
        timeline.append("ack_interrupted")
        raise asyncio.CancelledError()

    message.ack.side_effect = interrupted_ack

    with pytest.raises(asyncio.CancelledError):
        await harness.consumer.process(message)

    assert timeline == [
        "business_effect",
        "commit",
        "ack_interrupted",
    ]

    message.nack.assert_not_awaited()

    harness.exchange.publish.assert_not_awaited()

    # Simulate redelivery of the exact same message.
    message.ack.reset_mock()

    async def successful_ack():
        timeline.append("ack")

    message.ack.side_effect = successful_ack

    await harness.consumer.process(message)

    assert timeline == [
        "business_effect",
        "commit",
        "ack_interrupted",
        "commit",
        "ack",
    ]

    handler.assert_awaited_once()

    assert uow.commit.await_count == 2

    assert (
        uow.inbox.try_register.await_count
        == 2
    )

    message.ack.assert_awaited_once_with()

    message.nack.assert_not_awaited()

    harness.exchange.publish.assert_not_awaited()
