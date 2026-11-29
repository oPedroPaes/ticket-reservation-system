
# Conexão assíncrona e tratamento de erros do Redis.

import logging

from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import (
    ConnectionError as RedisConnectionError,
    TimeoutError as RedisTimeoutError,
)

from app.config import Settings
from shared.api.errors import APIError, ErrorCode, ErrorReason


logger = logging.getLogger(__name__)


def create_redis_client(settings: Settings) -> Redis:
    return Redis.from_url(
        settings.redis_url.get_secret_value(),
        max_connections=settings.redis_max_connections,
        socket_connect_timeout=settings.redis_connect_timeout_s,
        socket_timeout=settings.redis_socket_timeout_s,
        health_check_interval=settings.redis_health_check_interval_s,
        decode_responses=settings.redis_decode_responses,
        encoding="utf-8",
        retry=Retry(NoBackoff(), 0),
        retry_on_error=[],
    )


def translate_redis_error(
    exc: BaseException,
) -> APIError | None:
    if not isinstance(
        exc,
        (RedisConnectionError, RedisTimeoutError),
    ):
        return None

    logger.warning(
        "Redis failure: %s (%s)",
        ErrorReason.REDIS_UNAVAILABLE.value,
        type(exc).__name__,
    )

    return APIError(
        ErrorCode.SERVICE_UNAVAILABLE,
        reason=ErrorReason.REDIS_UNAVAILABLE,
    )


async def check_redis_health(client: Redis) -> None:
    try:
        result = await client.ping()

    except (RedisConnectionError, RedisTimeoutError) as exc:
        error = translate_redis_error(exc)
        raise error from exc

    if result is not True:
        raise APIError(
            ErrorCode.SERVICE_UNAVAILABLE,
            reason=ErrorReason.REDIS_UNAVAILABLE,
        )
