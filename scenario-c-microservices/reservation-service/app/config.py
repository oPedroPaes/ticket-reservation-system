"""Configurações do Reservation Service."""

from typing import Literal, Self
from uuid import UUID

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from shared.idempotency.reservation_id import PROJECT_NAMESPACE


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        extra="ignore",
        frozen=True,
    )

    # Application
    scenario: Literal["C"]
    service_name: Literal["reservation-service"]
    process_role: Literal["http", "worker"]

    app_host: str = Field(min_length=1)
    app_port: int = Field(ge=1, le=65535)
    uvicorn_workers: int = Field(ge=1, le=1)

    log_level: Literal[
        "DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"
    ]

    tz: Literal["UTC"]

    # PostgreSQL
    database_url: SecretStr

    db_pool_size: int = Field(gt=0)
    db_max_overflow: int = Field(ge=0)
    db_pool_timeout_s: float = Field(
        gt=0, allow_inf_nan=False
    )

    db_pool_pre_ping: bool
    db_isolation_level: Literal["READ COMMITTED"]

    lock_timeout_ms: int = Field(gt=0)
    statement_timeout_ms: int = Field(gt=0)

    # RabbitMQ
    amqp_url: SecretStr | None = None
    amqp_prefetch_count: int = Field(default=20, gt=0)

    amqp_connect_timeout_s: float = Field(default=5, gt=0, allow_inf_nan=False)
    amqp_publish_timeout_s: float = Field(default=2, gt=0, allow_inf_nan=False)
    amqp_reconnect_interval_s: float = Field(default=2, gt=0, allow_inf_nan=False)
    amqp_heartbeat_s: int = Field(default=30, gt=0)
    worker_shutdown_timeout_s: float = Field(default=10, gt=0, allow_inf_nan=False)

    outbox_poll_interval_ms: int = Field(default=50, gt=0)
    outbox_batch_size: int = Field(default=100, gt=0)
    outbox_backoff_initial_s: float = Field(default=1, gt=0, allow_inf_nan=False)
    outbox_backoff_max_s: float = Field(default=5, gt=0, allow_inf_nan=False)


    # Redis
    redis_url: SecretStr
    redis_max_connections: int = Field(gt=0)

    redis_connect_timeout_s: float = Field(
        gt=0, allow_inf_nan=False
    )

    redis_socket_timeout_s: float = Field(
        gt=0, allow_inf_nan=False
    )

    redis_health_check_interval_s: int = Field(ge=0)
    redis_decode_responses: bool

    # Idempotency
    idempotency_namespace: UUID

    # Reservation expiration
    payment_timeout_ms: int = Field(gt=0)

    reservation_ttl_seconds: int = Field(gt=0)
    expiration_grace_seconds: int = Field(ge=0)
    expirer_interval_seconds: int = Field(gt=0)
    expirer_batch_size: int = Field(gt=0)

    # Redis reconciliation
    reconciler_interval_seconds: int = Field(gt=0)
    hold_min_age_seconds: int = Field(gt=0)
    reconciler_confirm_cycles: int = Field(ge=2)

    reserved_marker_ttl_seconds: int = Field(gt=0)
    released_marker_ttl_seconds: int = Field(gt=0)
    rebuilding_marker_ttl_seconds: int = Field(gt=0)

    @model_validator(mode="after")
    def validate_consistency(self) -> Self:
        database_url = self.database_url.get_secret_value()

        if not database_url.startswith("postgresql+psycopg://"):
            raise ValueError(
                "DATABASE_URL must use postgresql+psycopg"
            )

        if not self.db_pool_pre_ping:
            raise ValueError(
                "DB_POOL_PRE_PING must be enabled"
            )

        if self.idempotency_namespace != PROJECT_NAMESPACE:
            raise ValueError(
                "IDEMPOTENCY_NAMESPACE differs from shared namespace"
            )

        if self.reservation_ttl_seconds * 1000 <= self.payment_timeout_ms:
            raise ValueError(
                "Reservation TTL must exceed payment timeout"
            )

        if not self.redis_decode_responses:
            raise ValueError(
                "REDIS_DECODE_RESPONSES must be enabled"
            )

        redis_url = self.redis_url.get_secret_value()

        if not redis_url.startswith("redis://"):
            raise ValueError(
                "REDIS_URL must use redis://"
            )

        if "?" in redis_url or "#" in redis_url:
            raise ValueError(
                "REDIS_URL must not override connection settings"
            )

        if self.process_role == "worker" and self.amqp_url is None:
            raise ValueError(
                "AMQP_URL is required for worker processes"
            )

        if self.amqp_url is not None:
            amqp_url = self.amqp_url.get_secret_value()

            if not amqp_url.startswith(("amqp://", "amqps://")):
                raise ValueError(
                    "AMQP_URL must use amqp:// or amqps://"
                )

        return self
