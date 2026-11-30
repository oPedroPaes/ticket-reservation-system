# Definição da imagem do reservation-service do Cenário C.

ARG PYTHON_IMAGE=python:3.12.16-slim-bookworm

FROM ${PYTHON_IMAGE}

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONPATH=/app \
    TZ=UTC

WORKDIR /app

# Instalação das dependências com versões centralizadas.
COPY constraints.txt /tmp/constraints.txt
COPY scenario-c-microservices/reservation-service/requirements.txt /tmp/requirements.txt

RUN pip install --no-cache-dir \
    --constraint /tmp/constraints.txt \
    --requirement /tmp/requirements.txt && pip check

# Criação de usuário não privilegiado.
RUN groupadd --system app \
    && useradd --system --gid app --no-create-home app

# Código compartilhado entre os cenários.
COPY --chown=app:app shared/ /app/shared/

# Código específico do microsserviço.
COPY --chown=app:app scenario-c-microservices/reservation-service/app/ /app/app/
COPY --chown=app:app scenario-c-microservices/reservation-service/migrations/ /app/migrations/

COPY --chown=app:app scenario-c-microservices/reservation-service/alembic.ini /app/alembic.ini

USER app

EXPOSE 8000

CMD ["sh", "-c", "exec uvicorn app.main:app --host \"$APP_HOST\" --port \"$APP_PORT\" --workers \"$UVICORN_WORKERS\" --loop uvloop --http httptools --no-access-log"]
