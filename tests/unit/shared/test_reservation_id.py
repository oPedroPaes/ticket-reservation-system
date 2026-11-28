import hashlib
import inspect
import json
import random
import re
from pathlib import Path
from uuid import UUID

import pytest

from shared.idempotency import reservation_id as module
from shared.idempotency.reservation_id import (
    InvalidIdempotencyKeyError,
    calculate_request_hash,
    generate_reservation_id,
    validate_idempotency_key,
)

# Constantes

NAMESPACE_TEXT = "b981123e-5105-4e08-9621-fb457670a1d0"
NAMESPACE = UUID(NAMESPACE_TEXT)

EVENT_ID_TEXT = "e175663b-321a-45e2-8b32-fdbbc4271794"
EVENT_ID = UUID(EVENT_ID_TEXT)

INTEGER_MAX = 2_147_483_647

REPO_ROOT = Path(__file__).resolve().parents[3]


def reference_uuid5(namespace, name):
    """UUIDv5 conforme RFC 4122 §4.3, sem ``uuid.uuid5``."""
    digest = bytearray(
        hashlib.sha1(namespace.bytes + name.encode("utf-8")).digest()[:16]
    )
    digest[6] = (digest[6] & 0x0F) | 0x50
    digest[8] = (digest[8] & 0x3F) | 0x80

    return UUID(bytes=bytes(digest))


# Namespace e UUIDv5

def test_project_namespace_is_the_fixed_project_namespace():
    assert isinstance(module.PROJECT_NAMESPACE, UUID)
    assert module.PROJECT_NAMESPACE == NAMESPACE
    assert str(module.PROJECT_NAMESPACE) == NAMESPACE_TEXT


def test_reference_implementation_reproduces_the_reference_vector():
    assert str(reference_uuid5(NAMESPACE, "run42-001")) == (
        "46dce83f-a4f7-5e6e-8037-38f2e9bb356e"
    )


@pytest.mark.parametrize(
    "key,expected",
    [
        ("run42-001", "46dce83f-a4f7-5e6e-8037-38f2e9bb356e"),
        ("run42-002", "97f0fd63-a31a-5d0a-a670-968056ee9fa6"),
        ("RUN42-001", "0ace058e-0564-55f2-80f6-462c7d428276"),
        ("run42-001 ", "6470b6bd-2932-5048-876f-489ea84c14b5"),
        ("12345678", "f9d744c9-1fdd-56d2-9ff4-2a44fbcc8626"),
        ("kkkkkkkk", "f8654dad-036b-5958-930c-f1f5c4a04029"),
        ("a" * 64, "09e2cb3b-7162-5484-ae70-42bfa2cb55ac"),
        (
            "load-test-run7-000123",
            "a7e58417-803b-5355-9b57-b1f1bf782fe9",
        ),
        ("chave-ção-8", "1e1ba7a4-2614-5077-8c5e-d25e43827528"),
    ],
)
def test_generate_reservation_id_matches_fixed_vectors(key, expected):
    assert str(generate_reservation_id(key)) == expected


def test_generate_reservation_id_returns_a_version_5_uuid():
    result = generate_reservation_id("run42-001")

    assert isinstance(result, UUID)
    assert result.version == 5
    assert result.variant == "specified in RFC 4122"
    assert result.int == UUID("46dce83f-a4f7-5e6e-8037-38f2e9bb356e").int


def test_generate_reservation_id_is_deterministic():
    results = {generate_reservation_id("run42-001") for _ in range(50)}

    assert results == {UUID("46dce83f-a4f7-5e6e-8037-38f2e9bb356e")}


def test_different_keys_generate_different_ids():
    keys = [f"run42-{n:03d}" for n in range(500)]

    ids = [generate_reservation_id(key) for key in keys]

    assert len(set(ids)) == len(keys)


def test_generation_matches_the_reference_on_deterministic_samples():
    rng = random.Random(20261128)
    alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_"

    for _ in range(500):
        length = rng.randint(8, 64)
        key = "".join(rng.choice(alphabet) for _ in range(length))

        assert generate_reservation_id(key) == reference_uuid5(NAMESPACE, key)


def test_keys_are_case_sensitive():
    lower = generate_reservation_id("run42-abc")
    upper = generate_reservation_id("RUN42-ABC")
    mixed = generate_reservation_id("Run42-Abc")

    assert len({lower, upper, mixed}) == 3


@pytest.mark.parametrize(
    "key,variant",
    [
        ("run42-001", " run42-001"),
        ("run42-001", "run42-001 "),
        ("run42-001", "run42-001\n"),
        ("run42-001", "run42-001\t"),
        ("run42-001", "run42_001"),
        ("run42-001", "run42-0010"),
        ("chave-ção-8", "chave-ção-8"),
    ],
)
def test_keys_are_not_normalized(key, variant):
    assert key != variant
    assert generate_reservation_id(key) != generate_reservation_id(variant)
    assert generate_reservation_id(variant) == reference_uuid5(
        NAMESPACE, variant
    )


# Validação da Idempotency-Key

@pytest.mark.parametrize("length", [8, 9, 20, 36, 63, 64])
def test_validate_accepts_valid_lengths(length):
    key = "k" * length

    assert validate_idempotency_key(key) is None
    assert generate_reservation_id(key) == reference_uuid5(NAMESPACE, key)


@pytest.mark.parametrize("length", [0, 1, 7])
def test_validate_rejects_keys_shorter_than_8(length):
    with pytest.raises(InvalidIdempotencyKeyError):
        validate_idempotency_key("k" * length)


@pytest.mark.parametrize("length", [65, 66, 100, 1_000])
def test_validate_rejects_keys_longer_than_64(length):
    with pytest.raises(InvalidIdempotencyKeyError):
        validate_idempotency_key("k" * length)


def test_validate_rejects_empty_key():
    with pytest.raises(InvalidIdempotencyKeyError):
        validate_idempotency_key("")


@pytest.mark.parametrize(
    "value",
    [
        None,
        12345678,
        0,
        True,
        False,
        12345678.0,
        1.5,
        b"run42-001",
        bytearray(b"run42-001"),
        ["run42-001"],
        ("run42-001",),
        {"key": "run42-001"},
        object(),
    ],
)
def test_validate_rejects_non_string_values(value):
    with pytest.raises(InvalidIdempotencyKeyError):
        validate_idempotency_key(value)


def test_invalid_key_error_is_a_value_error_with_a_message():
    with pytest.raises(InvalidIdempotencyKeyError) as exc_info:
        validate_idempotency_key("short")

    assert isinstance(exc_info.value, ValueError)
    assert str(exc_info.value).strip()


@pytest.mark.parametrize(
    "value",
    ["", "short", "k" * 65, None, 12345678, True, b"run42-001"],
)
def test_generate_reservation_id_propagates_validation(value):
    with pytest.raises(InvalidIdempotencyKeyError):
        generate_reservation_id(value)


@pytest.mark.parametrize(
    "key",
    ["  spaces  ", "UPPER-lower-123", "ão-çã-ñ-ü-1", "a b c d e f"],
)
def test_the_key_is_preserved_literally(key):
    assert validate_idempotency_key(key) is None
    assert generate_reservation_id(key) == reference_uuid5(NAMESPACE, key)


def test_validate_does_not_strip_or_change_the_value():
    key = "  abcdef  " 

    assert validate_idempotency_key(key) is None
    assert len(key) == 10 


def test_length_is_counted_in_characters_at_the_boundaries():
    assert validate_idempotency_key("a" * 7 + "b") is None
    assert validate_idempotency_key("a" * 63 + "b") is None

    with pytest.raises(InvalidIdempotencyKeyError):
        validate_idempotency_key("a" * 7)

    with pytest.raises(InvalidIdempotencyKeyError):
        validate_idempotency_key("a" * 64 + "b")

@pytest.mark.parametrize(
    "key",
    [
        "        ",  
        "run42\n001",  
        "run42\t001", 
        "run42\x00001",
        "run42\x7f001",
        "ção-ñ-üé",
        "🎟🎟🎟🎟🎟🎟🎟🎟",
        "é" * 64,
    ],
)
def test_current_behavior_accepts_any_unicode_text_of_valid_length(key):
    assert validate_idempotency_key(key) is None
    assert generate_reservation_id(key) == reference_uuid5(NAMESPACE, key)

def test_lone_surrogate_key_fails_with_the_domain_error():
    with pytest.raises(InvalidIdempotencyKeyError):
        generate_reservation_id("\ud800" * 8)

def test_validate_idempotency_key_rejects_lone_surrogates():
    with pytest.raises(InvalidIdempotencyKeyError):
        validate_idempotency_key("\ud800" * 8)


# Hash do payload

HASH_VECTORS = [
    (
        EVENT_ID_TEXT,
        2,
        '{"event_id":"e175663b-321a-45e2-8b32-fdbbc4271794","quantity":2}',
        "aaa4881c2d8564e8cc5c88be00447537a45c882ecb3297338332f1dcc87efbf7",
    ),
    (
        EVENT_ID_TEXT,
        1,
        '{"event_id":"e175663b-321a-45e2-8b32-fdbbc4271794","quantity":1}',
        "0f5e872b660cee080ad25f820b195823f1c72230fdc10eeb0ae4635635134630",
    ),
    (
        EVENT_ID_TEXT,
        INTEGER_MAX,
        '{"event_id":"e175663b-321a-45e2-8b32-fdbbc4271794",'
        '"quantity":2147483647}',
        "d3ffa916ca42610ecf86c4b9ebeffdda1b5f7333b7514bb82feb3b147f3dfb50",
    ),
    (
        "00000000-0000-0000-0000-000000000000",
        1,
        '{"event_id":"00000000-0000-0000-0000-000000000000","quantity":1}',
        "4d0e58853e5da4649b0180b743b9a1d66d9b0fdfbdf1ace12992cb3f6cb7de8e",
    ),
    (
        "ffffffff-ffff-ffff-ffff-ffffffffffff",
        2,
        '{"event_id":"ffffffff-ffff-ffff-ffff-ffffffffffff","quantity":2}',
        "f2165c989612b4a6ce7c7cd090464b7f545773a781f51dcd5ffe68830624f34e",
    ),
    (
        "da42a833-1dd7-5c2b-a727-48ce8ed90732",
        INTEGER_MAX,
        '{"event_id":"da42a833-1dd7-5c2b-a727-48ce8ed90732",'
        '"quantity":2147483647}',
        "2c365f74f3c719fb3595e7264098508f1e1fc1d9b1f4e5f63efce38307da6644",
    ),
]


@pytest.mark.parametrize("event_id,quantity,canonical,expected", HASH_VECTORS)
def test_request_hash_matches_fixed_vectors(
    event_id, quantity, canonical, expected,
):
    assert hashlib.sha256(canonical.encode("utf-8")).hexdigest() == expected

    assert calculate_request_hash(UUID(event_id), quantity) == expected


def test_request_hash_reference_vector_from_the_task():
    assert calculate_request_hash(EVENT_ID, 2) == (
        "aaa4881c2d8564e8cc5c88be00447537a45c882ecb3297338332f1dcc87efbf7"
    )


def test_request_hash_is_a_64_character_lowercase_hex_digest():
    result = calculate_request_hash(EVENT_ID, 2)

    assert isinstance(result, str)
    assert len(result) == 64
    assert re.fullmatch(r"[0-9a-f]{64}", result)


def test_request_hash_is_deterministic():
    results = {calculate_request_hash(EVENT_ID, 2) for _ in range(50)}

    assert len(results) == 1


def test_request_hash_uses_compact_sorted_utf8_json():
    canonical = (
        '{"event_id":"e175663b-321a-45e2-8b32-fdbbc4271794","quantity":2}'
    )
    spaced = (
        '{"event_id": "e175663b-321a-45e2-8b32-fdbbc4271794", "quantity": 2}'
    )
    reordered = (
        '{"quantity":2,"event_id":"e175663b-321a-45e2-8b32-fdbbc4271794"}'
    )
    result = calculate_request_hash(EVENT_ID, 2)

    assert result == hashlib.sha256(canonical.encode("utf-8")).hexdigest()
    assert result != hashlib.sha256(spaced.encode("utf-8")).hexdigest()
    assert result != hashlib.sha256(reordered.encode("utf-8")).hexdigest()
    assert json.loads(canonical) == {
        "event_id": EVENT_ID_TEXT,
        "quantity": 2,
    }


def test_request_hash_changes_when_quantity_changes():
    hashes = {
        calculate_request_hash(EVENT_ID, quantity)
        for quantity in (1, 2, 3, 10, 100, INTEGER_MAX)
    }

    assert len(hashes) == 6


def test_request_hash_changes_when_event_id_changes():
    other = UUID("e175663b-321a-45e2-8b32-fdbbc4271795")

    assert calculate_request_hash(EVENT_ID, 2) != calculate_request_hash(
        other, 2
    )


def test_request_hash_does_not_depend_on_the_idempotency_key():
    parameters = list(
        inspect.signature(calculate_request_hash).parameters
    )

    assert parameters == ["event_id", "quantity"]

    assert generate_reservation_id("run42-001") != generate_reservation_id(
        "run42-002"
    )
    assert calculate_request_hash(EVENT_ID, 2) == calculate_request_hash(
        EVENT_ID, 2
    )


@pytest.mark.parametrize(
    "event_id",
    [
        UUID("E175663B-321A-45E2-8B32-FDBBC4271794"),
        UUID("e175663b321a45e28b32fdbbc4271794"),
        UUID("{e175663b-321a-45e2-8b32-fdbbc4271794}"),
        UUID("urn:uuid:e175663b-321a-45e2-8b32-fdbbc4271794"),
        UUID(int=EVENT_ID.int),
        UUID(bytes=EVENT_ID.bytes),
    ],
)
def test_request_hash_uses_the_canonical_uuid_text(event_id):
    assert calculate_request_hash(event_id, 2) == (
        "aaa4881c2d8564e8cc5c88be00447537a45c882ecb3297338332f1dcc87efbf7"
    )


def test_request_hash_matches_an_independent_reference():
    rng = random.Random(20261128)

    for _ in range(300):
        event_id = UUID(int=rng.getrandbits(128))
        quantity = rng.choice(
            [1, 2, rng.randint(1, 1_000), rng.randint(1, INTEGER_MAX)]
        )
        canonical = (
            '{"event_id":"' + str(event_id) + '","quantity":'
            + str(quantity) + "}"
        )

        assert calculate_request_hash(event_id, quantity) == hashlib.sha256(
            canonical.encode("utf-8")
        ).hexdigest()

def test_common_env_namespace_matches_the_code_namespace():
    env_file = REPO_ROOT / "common.env"

    if not env_file.exists():
        pytest.skip("common.env ausente na raiz do repositório")

    values = {}

    for line in env_file.read_text(encoding="utf-8").splitlines():
        line = line.strip()

        if line and not line.startswith("#") and "=" in line:
            name, _, value = line.partition("=")
            values[name.strip()] = value.strip()

    if "IDEMPOTENCY_NAMESPACE" not in values:
        pytest.skip("IDEMPOTENCY_NAMESPACE não definido em common.env")

    assert UUID(values["IDEMPOTENCY_NAMESPACE"]) == module.PROJECT_NAMESPACE
