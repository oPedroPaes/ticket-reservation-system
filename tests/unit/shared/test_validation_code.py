import random
import re
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import UUID

import pytest
from pydantic import ValidationError

from shared.api.schemas import TicketResponse
from shared.ticket import validation_code as module
from shared.ticket.validation_code import generate_validation_code

BASE32_ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZ234567"
CODE_PATTERN = re.compile(r"[A-Z2-7]{16}")

# Vetores
ENCODING_VECTORS = [
    ("00000000000000000000", "AAAAAAAAAAAAAAAA"),
    ("ffffffffffffffffffff", "7777777777777777"),
    ("00010203040506070809", "AAAQEAYEAUDAOCAJ"),
    ("30313233343536373839", "GAYTEMZUGU3DOOBZ"),
    ("f6f7f8f9fafbfcfdfeff", "6337R6P27P6P37X7"),
    ("00112233445566778899", "AAISEM2EKVTHPCEZ"),
]


def reference_base32(data):
    """Base32 RFC 4648 sem padding, por deslocamento de bits."""
    number = int.from_bytes(data, "big")
    bits = len(data) * 8

    return "".join(
        BASE32_ALPHABET[(number >> (bits - 5 * (index + 1))) & 31]
        for index in range(bits // 5)
    )


@pytest.fixture
def fake_secrets(monkeypatch):
    """Troca o módulo ``secrets`` usado pela produção por um mock local."""
    token_bytes = Mock(name="token_bytes")
    monkeypatch.setattr(
        module, "secrets", SimpleNamespace(token_bytes=token_bytes)
    )

    return token_bytes


def ticket_payload(code):
    return {
        "id": UUID("f2ab6e56-2745-4d43-9ed2-3df6b8321c17"),
        "reservation_id": UUID("da42a833-1dd7-5c2b-a727-48ce8ed90732"),
        "event_id": UUID("e175663b-321a-45e2-8b32-fdbbc4271794"),
        "sequence_number": 1,
        "validation_code": code,
        "status": "ISSUED",
        "created_at": "2026-11-28T16:00:00Z",
    }


# Vetores determinísticos

@pytest.mark.parametrize("hex_bytes,expected", ENCODING_VECTORS)
def test_code_matches_fixed_vectors(fake_secrets, hex_bytes, expected):
    fake_secrets.return_value = bytes.fromhex(hex_bytes)

    assert generate_validation_code() == expected


@pytest.mark.parametrize("hex_bytes,expected", ENCODING_VECTORS)
def test_reference_encoder_reproduces_the_vectors(hex_bytes, expected):
    assert reference_base32(bytes.fromhex(hex_bytes)) == expected


def test_code_matches_the_reference_encoder_on_deterministic_samples(
    fake_secrets,
):
    rng = random.Random(20261128)
    samples = [rng.randbytes(10) for _ in range(500)]
    fake_secrets.side_effect = samples

    for sample in samples:
        assert generate_validation_code() == reference_base32(sample)


# Formato do código

def test_code_requests_ten_bytes_from_the_cryptographic_source(
    fake_secrets,
):
    fake_secrets.return_value = bytes(10)

    generate_validation_code()

    fake_secrets.assert_called_once()
    call = fake_secrets.call_args

    assert call.args == (10,) or call.kwargs == {"nbytes": 10}


def test_successive_calls_request_new_bytes_each_time(fake_secrets):
    fake_secrets.side_effect = [
        bytes.fromhex("00000000000000000000"),
        bytes.fromhex("ffffffffffffffffffff"),
        bytes.fromhex("00010203040506070809"),
    ]

    codes = [generate_validation_code() for _ in range(3)]

    assert fake_secrets.call_count == 3
    assert codes == ["AAAAAAAAAAAAAAAA", "7777777777777777", "AAAQEAYEAUDAOCAJ"]

    for call in fake_secrets.call_args_list:
        assert call.args == (10,) or call.kwargs == {"nbytes": 10}


def test_constants_match_the_contract():
    assert module.VALIDATION_CODE_BYTES == 10
    assert module.VALIDATION_CODE_LENGTH == 16
    assert module.VALIDATION_CODE_BYTES * 8 == module.VALIDATION_CODE_LENGTH * 5


@pytest.mark.parametrize("hex_bytes,_expected", ENCODING_VECTORS)
def test_code_format_for_known_inputs(fake_secrets, hex_bytes, _expected):
    fake_secrets.return_value = bytes.fromhex(hex_bytes)

    code = generate_validation_code()

    assert isinstance(code, str)
    assert not isinstance(code, bytes)
    assert len(code) == 16
    assert CODE_PATTERN.fullmatch(code)
    assert "=" not in code
    assert set(code) <= set(BASE32_ALPHABET)


def test_real_entropy_source_returns_well_formed_codes():
    for _ in range(200):
        code = generate_validation_code()

        assert isinstance(code, str)
        assert len(code) == 16
        assert CODE_PATTERN.fullmatch(code)
        assert "=" not in code


def test_every_symbol_of_the_alphabet_can_be_produced(fake_secrets):
    produced = set()

    for start in range(0, 32, 16):
        values = list(range(start, start + 16))
        number = 0

        for value in values:
            number = (number << 5) | value

        fake_secrets.return_value = number.to_bytes(10, "big")
        produced |= set(generate_validation_code())

    assert produced == set(BASE32_ALPHABET)

@pytest.mark.parametrize("hex_bytes,expected", ENCODING_VECTORS)
def test_generated_code_is_accepted_by_the_s1_schema(
    fake_secrets, hex_bytes, expected,
):
    fake_secrets.return_value = bytes.fromhex(hex_bytes)

    ticket = TicketResponse.model_validate(
        ticket_payload(generate_validation_code())
    )

    assert ticket.validation_code == expected


def test_real_codes_are_accepted_by_the_s1_schema():
    for _ in range(100):
        code = generate_validation_code()

        assert TicketResponse.model_validate(
            ticket_payload(code)
        ).validation_code == code


@pytest.mark.parametrize(
    "code",
    [
        "AAAAAAAAAAAAAAA",
        "AAAAAAAAAAAAAAAAA",
        "aaaaaaaaaaaaaaaa",
        "AAAAAAAAAAAAAAA1",
        "AAAAAAAAAAAAAAA0",
        "AAAAAAAAAAAAAAA8",
        "AAAAAAAAAAAAAAA=",
        "AAAAAAAA======",
    ],
)
def test_codes_outside_the_format_are_rejected_by_the_s1_schema(code):
    with pytest.raises(ValidationError):
        TicketResponse.model_validate(ticket_payload(code))
