from typing import Annotated

from fastapi import Header

from shared.api.errors import APIError, ErrorCode
from shared.idempotency.reservation_id import (
    InvalidIdempotencyKeyError,
    validate_idempotency_key,
)


def get_idempotency_key(
    values: Annotated[
        list[str],
        Header(alias="Idempotency-Key"),
    ],
) -> str:
    if len(values) != 1:
        raise APIError(ErrorCode.VALIDATION_ERROR)

    try:
        # Recupera os bytes do cabeçalho antes da decodificação UTF-8.
        key = values[0].encode("latin-1").decode("utf-8")

        validate_idempotency_key(key)

        if any(ord(char) < 32 or ord(char) == 127 for char in key):
            raise InvalidIdempotencyKeyError(
                "Invalid header characters."
            )

    except (UnicodeError, InvalidIdempotencyKeyError) as exc:
        raise APIError(ErrorCode.VALIDATION_ERROR) from exc

    return key