"""Composicao das dependencias locais de mensageria."""

from app.config import Settings
from app.infrastructure.database.unit_of_work import UnitOfWork

from shared.messaging.connection import AMQPConnection
from shared.messaging.consumer import EventConsumer
from shared.messaging.inbox import TransactionalInboxHandler
from shared.messaging.publisher import ConfirmedPublisher

from shared.messaging.outbox_relay import OutboxRelay


def create_amqp_connection(
    settings: Settings,
) -> AMQPConnection:
    if settings.amqp_url is None:
        raise ValueError("Worker requires an AMQP URL")

    return AMQPConnection(
        url=settings.amqp_url.get_secret_value(),
        connect_timeout=settings.amqp_connect_timeout_s,
        reconnect_interval=settings.amqp_reconnect_interval_s,
        heartbeat=settings.amqp_heartbeat_s,
        prefetch_count=settings.amqp_prefetch_count,
    )


def create_publisher(
    settings: Settings,
    amqp: AMQPConnection,
) -> ConfirmedPublisher:
    return ConfirmedPublisher(
        amqp.publisher_channel,
        service_name=settings.service_name,
        timeout=settings.amqp_publish_timeout_s,
    )


def create_uow_factory(settings: Settings, session_factory):
    def factory() -> UnitOfWork:
        return UnitOfWork(
            session_factory,
            settings,
        )

    return factory


def create_consumer(
    settings: Settings,
    amqp: AMQPConnection,
    publisher: ConfirmedPublisher,
    session_factory,
    handlers,
) -> EventConsumer:
    handler = TransactionalInboxHandler(
        uow_factory=create_uow_factory(
            settings,
            session_factory,
        ),
        handlers=handlers,
    )

    return EventConsumer(
        amqp.consumer_channel,
        publisher,
        service_name=settings.service_name,
        handler=handler,
    )


def create_outbox_relay(
    settings: Settings,
    publisher: ConfirmedPublisher,
    session_factory,
) -> OutboxRelay:
    return OutboxRelay(
        uow_factory=create_uow_factory(
            settings,
            session_factory,
        ),
        publisher=publisher,
        poll_interval_ms=settings.outbox_poll_interval_ms,
        batch_size=settings.outbox_batch_size,
        backoff_initial_s=settings.outbox_backoff_initial_s,
        backoff_max_s=settings.outbox_backoff_max_s,
    )
