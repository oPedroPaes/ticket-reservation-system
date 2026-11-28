# Geração dos códigos de validação dos ingressos.

import base64
import secrets
from typing import Final


VALIDATION_CODE_BYTES: Final[int] = 10
VALIDATION_CODE_LENGTH: Final[int] = 16


def generate_validation_code() -> str:
    """Generate a cryptographically secure Base32 ticket code."""
    random_bytes = secrets.token_bytes(
        VALIDATION_CODE_BYTES
    )

    return base64.b32encode(
        random_bytes
    ).decode("ascii")