# Configuração do ambiente de execução das migrações do banco de dados.

import asyncio

from alembic import context
from sqlalchemy import pool
from sqlalchemy.ext.asyncio import create_async_engine

from app.config import Settings
from app.infrastructure.database.base import Base
from app.modules.reservation.infrastructure import models as reservation_models
from app.modules.payment.infrastructure import models as payment_models

# Importar os models ORM conforme forem implementados.

settings = Settings()
url = settings.database_url.get_secret_value()
target_metadata = Base.metadata


settings = Settings()
url = settings.database_url.get_secret_value()
target_metadata = Base.metadata


def run_migrations_offline():
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        compare_type=True,
    )

    with context.begin_transaction():
        context.run_migrations()


def do_run_migrations(connection):
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        compare_type=True,
    )

    with context.begin_transaction():
        context.run_migrations()


async def run_migrations_online():
    engine = create_async_engine(
        url,
        poolclass=pool.NullPool,
        isolation_level=settings.db_isolation_level,
        hide_parameters=True,
    )

    try:
        async with engine.connect() as connection:
            await connection.run_sync(do_run_migrations)

    finally:
        await engine.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    asyncio.run(run_migrations_online())