# Geração do ID da reserva a partir da chave de idempotência.

import hashlib
import json
from typing import Final
from uuid import UUID, uuid5


PROJECT_NAMESPACE: Final[UUID] = UUID(
    "b981123e-5105-4e08-9621-fb457670a1d0"
)

MIN_IDEMPOTENCY_KEY_LENGTH: Final[int] = 8
MAX_IDEMPOTENCY_KEY_LENGTH: Final[int] = 64


class InvalidIdempotencyKeyError(ValueError):
    """Raised when an idempotency key violates the contract."""


def validate_idempotency_key(key: str) -> None:
    """Validate an idempotency key without modifying its value."""
    if not isinstance(key, str):
        raise InvalidIdempotencyKeyError(
            "Idempotency key must be a string."
        )

    if not (
        MIN_IDEMPOTENCY_KEY_LENGTH
        <= len(key)
        <= MAX_IDEMPOTENCY_KEY_LENGTH
    ):
        raise InvalidIdempotencyKeyError(
            "Idempotency key must contain between "
            "8 and 64 characters."
        )
    try:
        key.encode("utf-8")
    except UnicodeEncodeError as exc:
        raise InvalidIdempotencyKeyError(
            "Idempotency key must be valid UTF-8 text."
        ) from exc


def generate_reservation_id(
    idempotency_key: str,
) -> UUID:
    """Derive a deterministic reservation UUID from its key."""
    validate_idempotency_key(idempotency_key)

    return uuid5(
        PROJECT_NAMESPACE,
        idempotency_key,
    )


def calculate_request_hash(
    event_id: UUID,
    quantity: int,
) -> str:
    """Calculate the SHA-256 hash of a canonical purchase payload."""
    payload = {
        "event_id": str(event_id),
        "quantity": quantity,
    }

    canonical_payload = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
    )

    return hashlib.sha256(
        canonical_payload.encode("utf-8")
    ).hexdigest()