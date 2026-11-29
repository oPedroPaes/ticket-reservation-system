# Configurações carregadas das variáveis de ambiente

from decimal import Decimal
from typing import Literal, Self
from uuid import UUID

from pydantic import Field, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from shared.idempotency.reservation_id import PROJECT_NAMESPACE
from shared.payment.simulator import PaymentConfig


class Settings(BaseSettings):
    model_config = SettingsConfigDict(extra="ignore", frozen=True)

    scenario: Literal["B"]
    database_url: SecretStr
    app_host: str = Field(min_length=1)
    app_port: int = Field(ge=1, le=65535)
    uvicorn_workers: int = Field(gt=0)
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
    tz: Literal["UTC"]

    db_pool_size: int = Field(gt=0)
    db_max_overflow: int = Field(ge=0)
    db_pool_timeout_s: float = Field(gt=0, allow_inf_nan=False)
    db_pool_pre_ping: bool
    db_isolation_level: Literal["READ COMMITTED"]
    lock_timeout_ms: int = Field(gt=0)
    statement_timeout_ms: int = Field(gt=0)

    idempotency_namespace: UUID
    payment_seed: str = Field(min_length=1)
    payment_approval_rate: Decimal = Field(ge=0, le=1)
    payment_latency_min_ms: int = Field(ge=0)
    payment_latency_max_ms: int = Field(ge=0)
    payment_timeout_ms: int = Field(gt=0)

    reservation_ttl_seconds: int = Field(gt=0)
    expiration_grace_seconds: int = Field(ge=0)
    expirer_interval_seconds: int = Field(gt=0)
    expirer_batch_size: int = Field(gt=0)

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
        if not self.database_url.get_secret_value().startswith("postgresql+psycopg://"):
            raise ValueError("DATABASE_URL must use postgresql+psycopg")
        if self.idempotency_namespace != PROJECT_NAMESPACE:
            raise ValueError("IDEMPOTENCY_NAMESPACE differs from shared namespace")
        if self.reservation_ttl_seconds * 1000 <= self.payment_timeout_ms:
            raise ValueError("Reservation TTL must exceed payment timeout")
        if not self.db_pool_pre_ping:
            raise ValueError("DB_POOL_PRE_PING must be enabled")
        self.payment_config()
        return self
