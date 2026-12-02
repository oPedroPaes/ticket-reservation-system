"""Configurações do Payment Service."""

from decimal import Decimal
from typing import Literal, Self

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from shared.payment.simulator import PaymentConfig


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        extra="ignore",
        frozen=True,
    )

    # Application
    scenario: Literal["C"]
    service_name: Literal["payment-service"]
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


    # Payment simulation
    payment_seed: str = Field(min_length=1)

    payment_approval_rate: Decimal = Field(
        ge=0, le=1
    )

    payment_latency_min_ms: int = Field(ge=0)
    payment_latency_max_ms: int = Field(ge=0)
    payment_timeout_ms: int = Field(gt=0)

    def payment_config(self) -> PaymentConfig:
        return PaymentConfig(
            seed=self.payment_seed,
            approval_rate=self.payment_approval_rate,
            latency_min_ms=self.payment_latency_min_ms,
            latency_max_ms=self.payment_latency_max_ms,
            timeout_ms=self.payment_timeout_ms,
        )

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

        self.payment_config()

        return self
