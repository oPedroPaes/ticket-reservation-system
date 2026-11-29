from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from uuid import UUID

import pytest
from pydantic import ValidationError

from shared.api.schemas import (
    MAX_INTEGER,
    CancelReason,
    EventCreate,
    EventListResponse,
    EventResponse,
    HealthResponse,
    HealthStatus,
    PaginationParams,
    PaymentCreate,
    PaymentFaultMode,
    PaymentFaultRequest,
    PaymentFaultResponse,
    PaymentResponse,
    PaymentStatus,
    PurchaseCreate,
    ReservationCreate,
    ReservationResponse,
    ReservationStatus,
    TicketResponse,
    TicketStatus,
)


EVENT_ID = UUID(
    "e175663b-321a-45e2-8b32-fdbbc4271794"
)

RESERVATION_ID = UUID(
    "da42a833-1dd7-5c2b-a727-48ce8ed90732"
)

PAYMENT_ID = UUID(
    "9aa95ac4-2efd-4eed-bf40-f490f64ef367"
)

TICKET_ID = UUID(
    "f2ab6e56-2745-4d43-9ed2-3df6b8321c17"
)

CREATED_AT = datetime(
    2026, 11, 28, 16, 0, 0,
    tzinfo=timezone.utc,
)

EXPIRES_AT = datetime(
    2026, 11, 28, 16, 1, 0,
    tzinfo=timezone.utc,
)

@pytest.fixture
def event_payload():
    return {
        "name": "Festival de Música",
        "description": "Evento de teste",
        "event_date": "2027-06-15T20:00:00-03:00",
        "capacity": 1000,
        "price": "150.00",
    }


@pytest.fixture
def event_response_payload():
    return {
        "id": EVENT_ID,
        "name": "Festival de Música",
        "description": "Evento de teste",
        "event_date": datetime(
            2027, 6, 15, 23, 0, 0,
            tzinfo=timezone.utc,
        ),
        "capacity": 1000,
        "available_quantity": 1000,
        "price": Decimal("150.00"),
        "created_at": CREATED_AT,
    }


@pytest.fixture
def reservation_payload():
    return {
        "event_id": str(EVENT_ID),
        "quantity": 2,
    }


@pytest.fixture
def reservation_response_payload():
    return {
        "reservation_id": RESERVATION_ID,
        "event_id": EVENT_ID,
        "quantity": 2,
        "total_amount": Decimal("300.00"),
        "status": ReservationStatus.PENDING_PAYMENT,
        "cancel_reason": None,
        "expires_at": EXPIRES_AT,
        "created_at": CREATED_AT,
    }


@pytest.fixture
def payment_response_payload():
    return {
        "id": PAYMENT_ID,
        "reservation_id": RESERVATION_ID,
        "amount": Decimal("300.00"),
        "status": PaymentStatus.APPROVED,
        "processed_at": CREATED_AT,
    }


@pytest.fixture
def ticket_response_payload():
    return {
        "id": TICKET_ID,
        "reservation_id": RESERVATION_ID,
        "event_id": EVENT_ID,
        "sequence_number": 1,
        "validation_code": "JBSWY3DPEHPK3PXP",
        "status": TicketStatus.ISSUED,
        "created_at": CREATED_AT,
    }


def test_event_create_valid(event_payload):
    event = EventCreate.model_validate(event_payload)

    assert event.name == "Festival de Música"
    assert event.description == "Evento de teste"
    assert event.capacity == 1000
    assert event.price == Decimal("150.00")

    assert event.event_date == datetime(
        2027, 6, 15, 23, 0, 0,
        tzinfo=timezone.utc,
    )

@pytest.mark.parametrize(
    "capacity",
    [
        0,
        -1,
        1.5,
        1.0,
        "100",
        True,
        False,
        None,
        MAX_INTEGER + 1,
    ],
)
def test_event_create_rejects_invalid_capacity(
    event_payload,
    capacity,
):
    event_payload["capacity"] = capacity

    with pytest.raises(ValidationError) as exc_info:
        EventCreate.model_validate(event_payload)

    assert exc_info.value.errors()[0]["loc"] == (
        "capacity",
    )

@pytest.mark.parametrize(
    "capacity",
    [1, 1000, MAX_INTEGER],
)
def test_event_create_accepts_valid_capacity(
    event_payload,
    capacity,
):
    event_payload["capacity"] = capacity

    event = EventCreate.model_validate(event_payload)

    assert event.capacity == capacity

@pytest.mark.parametrize(
    "field,value",
    [
        ("name", ""),
        ("name", "   "),
        ("name", "a" * 256),
        ("name", 123),
        ("name", None),
        ("description", ""),
        ("description", "   "),
        ("description", "a" * 2001),
        ("description", 123),
        ("description", None),
    ],
)
def test_event_create_rejects_invalid_text(
    event_payload,
    field,
    value,
):
    event_payload[field] = value

    with pytest.raises(ValidationError) as exc_info:
        EventCreate.model_validate(event_payload)

    assert exc_info.value.errors()[0]["loc"] == (field,)

def test_event_create_strips_whitespace(event_payload):
    event_payload["name"] = "  Festival  "
    event_payload["description"] = "  Evento de teste  "

    event = EventCreate.model_validate(event_payload)

    assert event.name == "Festival"
    assert event.description == "Evento de teste"

@pytest.mark.parametrize(
    "field",
    [
        "name",
        "description",
        "event_date",
        "capacity",
        "price",
    ],
)
def test_event_create_requires_fields(
    event_payload,
    field,
):
    del event_payload[field]

    with pytest.raises(ValidationError) as exc_info:
        EventCreate.model_validate(event_payload)

    assert exc_info.value.errors()[0]["loc"] == (field,)

@pytest.mark.parametrize(
    "field",
    [
        "id",
        "available_quantity",
        "created_at",
        "unknown_field",
    ],
)
def test_event_create_rejects_extra_fields(
    event_payload,
    field,
):
    event_payload[field] = "unexpected"

    with pytest.raises(ValidationError) as exc_info:
        EventCreate.model_validate(event_payload)

    assert exc_info.value.errors()[0]["type"] == (
        "extra_forbidden"
    )


@pytest.mark.parametrize(
    "price,expected",
    [
        ("0", "0.00"),
        ("0.00", "0.00"),
        ("0.01", "0.01"),
        ("100", "100.00"),
        ("99.9", "99.90"),
        ("150.00", "150.00"),
        ("9999999999.99", "9999999999.99"),
    ],
)
def test_event_create_accepts_valid_price(
    event_payload,
    price,
    expected,
):
    event_payload["capacity"] = 1
    event_payload["price"] = price

    event = EventCreate.model_validate(event_payload)

    assert isinstance(event.price, Decimal)
    assert event.price == Decimal(expected)

    serialized = event.model_dump(mode="json")

    assert serialized["price"] == expected

@pytest.mark.parametrize(
    "price",
    [
        -1,
        100,
        100.00,
        True,
        None,
        "",
        "-1.00",
        "10.999",
        "10.000",
        "10000000000.00",
        "1e2",
        "NaN",
        "Infinity",
        "abc",
        "10,50",
        " 10.00 ",
        Decimal("100.00"),
    ],
)
def test_event_create_rejects_invalid_price(
    event_payload,
    price,
):
    event_payload["price"] = price

    with pytest.raises(ValidationError) as exc_info:
        EventCreate.model_validate(event_payload)

    assert exc_info.value.errors()[0]["loc"] == (
        "price",
    )


@pytest.mark.parametrize(
    "event_date",
    [
        "2027-06-15T23:00:00Z",
        "2027-06-15T23:00:00+00:00",
        "2027-06-15T20:00:00-03:00",
        "2027-06-16T02:00:00+03:00",
    ],
)
def test_event_create_normalizes_date_to_utc(
    event_payload,
    event_date,
):
    event_payload["event_date"] = event_date

    event = EventCreate.model_validate(event_payload)

    assert event.event_date == datetime(
        2027, 6, 15, 23, 0, 0,
        tzinfo=timezone.utc,
    )

    assert event.event_date.tzinfo == timezone.utc

    assert event.model_dump(mode="json")[
        "event_date"
    ] == "2027-06-15T23:00:00Z"

@pytest.mark.parametrize(
    "event_date",
    [
        "2027-06-15",
        "2027-06-15T20:00:00",
        "2027-06-15T20:00Z",
        "2027-02-30T20:00:00Z",
        "2027-13-15T20:00:00Z",
        "2027-06-15T25:00:00Z",
        "2027-06-15T20:00:00.1234567Z",
        "1813089600",
        1813089600,
        None,
        datetime(2027, 6, 15, 20, 0, 0),
    ],
)
def test_event_create_rejects_invalid_date(
    event_payload,
    event_date,
):
    event_payload["event_date"] = event_date

    with pytest.raises(ValidationError) as exc_info:
        EventCreate.model_validate(event_payload)

    assert exc_info.value.errors()[0]["loc"] == (
        "event_date",
    )

def test_event_create_accepts_fractional_seconds(
    event_payload,
):
    event_payload["event_date"] = (
        "2027-06-15T23:00:00.123456Z"
    )

    event = EventCreate.model_validate(event_payload)

    assert event.event_date.microsecond == 123456


def test_event_response_serialization(
    event_response_payload,
):
    event = EventResponse.model_validate(
        event_response_payload
    )

    assert event.model_dump(mode="json") == {
        "id": str(EVENT_ID),
        "name": "Festival de Música",
        "description": "Evento de teste",
        "event_date": "2027-06-15T23:00:00Z",
        "capacity": 1000,
        "available_quantity": 1000,
        "price": "150.00",
        "created_at": "2026-11-28T16:00:00Z",
    }

def test_event_response_accepts_zero_availability(
    event_response_payload,
):
    event_response_payload["available_quantity"] = 0

    event = EventResponse.model_validate(
        event_response_payload
    )

    assert event.available_quantity == 0

@pytest.mark.parametrize(
    "available_quantity",
    [-1, 1.5, "10", True, None, MAX_INTEGER + 1],
)
def test_event_response_rejects_invalid_availability(
    event_response_payload,
    available_quantity,
):
    event_response_payload["available_quantity"] = (
        available_quantity
    )

    with pytest.raises(ValidationError):
        EventResponse.model_validate(
            event_response_payload
        )

def test_event_response_from_attributes(
    event_response_payload,
):
    source = SimpleNamespace(**event_response_payload)

    event = EventResponse.model_validate(source)

    assert event.id == EVENT_ID
    assert event.price == Decimal("150.00")
    assert event.capacity == 1000


def test_pagination_default_values():
    pagination = PaginationParams()

    assert pagination.limit == 20
    assert pagination.offset == 0


def test_pagination_accepts_query_strings():
    pagination = PaginationParams.model_validate({
        "limit": "50",
        "offset": "100",
    })

    assert pagination.limit == 50
    assert pagination.offset == 100


@pytest.mark.parametrize(
    "field,value",
    [
        ("limit", 0),
        ("limit", -1),
        ("limit", 101),
        ("limit", 1.5),
        ("limit", "abc"),
        ("offset", -1),
        ("offset", 1.5),
        ("offset", "abc"),
        ("offset", MAX_INTEGER + 1),
    ],
)
def test_pagination_rejects_invalid_parameters(
    field,
    value,
):
    with pytest.raises(ValidationError):
        PaginationParams.model_validate({
            field: value,
        })


def test_pagination_rejects_extra_parameters():
    with pytest.raises(ValidationError):
        PaginationParams.model_validate({
            "limit": 20,
            "page": 2,
        })


def test_event_list_response(event_response_payload):
    response = EventListResponse(
        items=[
            EventResponse.model_validate(
                event_response_payload
            )
        ],
        limit=20,
        offset=0,
    )

    serialized = response.model_dump(mode="json")

    assert len(serialized["items"]) == 1
    assert serialized["items"][0]["id"] == str(EVENT_ID)
    assert serialized["limit"] == 20
    assert serialized["offset"] == 0

    assert set(serialized) == {
        "items",
        "limit",
        "offset",
    }


def test_event_list_response_accepts_empty_list():
    response = EventListResponse(
        items=[],
        limit=20,
        offset=0,
    )

    assert response.model_dump(mode="json") == {
        "items": [],
        "limit": 20,
        "offset": 0,
    }


@pytest.mark.parametrize(
    "schema",
    [ReservationCreate, PurchaseCreate],
)
def test_reservation_and_purchase_create_valid(
    schema,
    reservation_payload,
):
    request = schema.model_validate(
        reservation_payload
    )

    assert request.event_id == EVENT_ID
    assert request.quantity == 2

    assert request.model_dump(mode="json") == {
        "event_id": str(EVENT_ID),
        "quantity": 2,
    }

@pytest.mark.parametrize(
    "schema",
    [ReservationCreate, PurchaseCreate],
)
@pytest.mark.parametrize(
    "quantity",
    [
        0,
        -1,
        1.0,
        1.5,
        "2",
        True,
        False,
        None,
        101,
        MAX_INTEGER,
        MAX_INTEGER + 1,
    ],
)
def test_reservation_and_purchase_reject_invalid_quantity(
    schema,
    reservation_payload,
    quantity,
):
    reservation_payload["quantity"] = quantity

    with pytest.raises(ValidationError) as exc_info:
        schema.model_validate(reservation_payload)

    assert exc_info.value.errors()[0]["loc"] == (
        "quantity",
    )

@pytest.mark.parametrize(
    "schema",
    [ReservationCreate, PurchaseCreate],
)
@pytest.mark.parametrize(
    "event_id",
    ["invalid-uuid", "", 123, None],
)
def test_reservation_and_purchase_reject_invalid_uuid(
    schema,
    reservation_payload,
    event_id,
):
    reservation_payload["event_id"] = event_id

    with pytest.raises(ValidationError):
        schema.model_validate(reservation_payload)

@pytest.mark.parametrize(
    "schema",
    [ReservationCreate, PurchaseCreate],
)
@pytest.mark.parametrize(
    "field",
    ["event_id", "quantity"],
)
def test_reservation_and_purchase_require_fields(
    schema,
    reservation_payload,
    field,
):
    del reservation_payload[field]

    with pytest.raises(ValidationError):
        schema.model_validate(reservation_payload)


@pytest.mark.parametrize(
    "schema",
    [ReservationCreate, PurchaseCreate],
)
@pytest.mark.parametrize(
    "field",
    [
        "reservation_id",
        "total_amount",
        "status",
        "idempotency_key",
    ],
)
def test_reservation_and_purchase_reject_extra_fields(
    schema,
    reservation_payload,
    field,
):
    reservation_payload[field] = "unexpected"

    with pytest.raises(ValidationError):
        schema.model_validate(reservation_payload)

def test_reservation_response_serialization(
    reservation_response_payload,
):
    reservation = ReservationResponse.model_validate(
        reservation_response_payload
    )

    assert reservation.model_dump(mode="json") == {
        "reservation_id": str(RESERVATION_ID),
        "event_id": str(EVENT_ID),
        "quantity": 2,
        "total_amount": "300.00",
        "status": "PENDING_PAYMENT",
        "cancel_reason": None,
        "expires_at": "2026-11-28T16:01:00Z",
        "created_at": "2026-11-28T16:00:00Z",
    }

@pytest.mark.parametrize(
    "status",
    [
        ReservationStatus.PENDING_PAYMENT,
        ReservationStatus.CONFIRMED,
    ],
)
def test_active_reservation_without_cancel_reason(
    reservation_response_payload,
    status,
):
    reservation_response_payload["status"] = status

    reservation = ReservationResponse.model_validate(
        reservation_response_payload
    )

    assert reservation.status == status
    assert reservation.cancel_reason is None


@pytest.mark.parametrize(
    "reason",
    list(CancelReason),
)
def test_cancelled_reservation_with_valid_reason(
    reservation_response_payload,
    reason,
):
    reservation_response_payload["status"] = (
        ReservationStatus.CANCELLED
    )

    reservation_response_payload["cancel_reason"] = (
        reason
    )

    reservation = ReservationResponse.model_validate(
        reservation_response_payload
    )

    assert reservation.status == (
        ReservationStatus.CANCELLED
    )

    assert reservation.cancel_reason == reason

def test_cancelled_reservation_requires_reason(
    reservation_response_payload,
):
    reservation_response_payload["status"] = (
        ReservationStatus.CANCELLED
    )

    with pytest.raises(
        ValidationError,
        match="Cancelled reservations require a cancel reason",
    ):
        ReservationResponse.model_validate(
            reservation_response_payload
        )


@pytest.mark.parametrize(
    "status",
    [
        ReservationStatus.PENDING_PAYMENT,
        ReservationStatus.CONFIRMED,
    ],
)
@pytest.mark.parametrize(
    "reason",
    list(CancelReason),
)
def test_non_cancelled_reservation_rejects_reason(
    reservation_response_payload,
    status,
    reason,
):
    reservation_response_payload["status"] = status
    reservation_response_payload["cancel_reason"] = reason

    with pytest.raises(
        ValidationError,
        match="Only cancelled reservations may have a cancel reason",
    ):
        ReservationResponse.model_validate(
            reservation_response_payload
        )


def test_reservation_response_rejects_unknown_status(
    reservation_response_payload,
):
    reservation_response_payload["status"] = "UNKNOWN"

    with pytest.raises(ValidationError):
        ReservationResponse.model_validate(
            reservation_response_payload
        )


def test_payment_create_valid():
    payment = PaymentCreate.model_validate({
        "reservation_id": str(RESERVATION_ID),
    })

    assert payment.reservation_id == RESERVATION_ID


@pytest.mark.parametrize(
    "reservation_id",
    ["invalid-uuid", "", 123, None],
)
def test_payment_create_rejects_invalid_uuid(
    reservation_id,
):
    with pytest.raises(ValidationError):
        PaymentCreate.model_validate({
            "reservation_id": reservation_id,
        })


def test_payment_create_requires_reservation_id():
    with pytest.raises(ValidationError):
        PaymentCreate.model_validate({})


@pytest.mark.parametrize(
    "field",
    ["amount", "status", "id"],
)
def test_payment_create_rejects_extra_fields(field):
    with pytest.raises(ValidationError):
        PaymentCreate.model_validate({
            "reservation_id": str(RESERVATION_ID),
            field: "unexpected",
        })


def test_payment_response_serialization(
    payment_response_payload,
):
    payment = PaymentResponse.model_validate(
        payment_response_payload
    )

    assert payment.model_dump(mode="json") == {
        "id": str(PAYMENT_ID),
        "reservation_id": str(RESERVATION_ID),
        "amount": "300.00",
        "status": "APPROVED",
        "processed_at": "2026-11-28T16:00:00Z",
    }


def test_payment_response_accepts_pending_payment(
    payment_response_payload,
):
    payment_response_payload["status"] = (
        PaymentStatus.PENDING
    )

    payment_response_payload["processed_at"] = None

    payment = PaymentResponse.model_validate(
        payment_response_payload
    )

    assert payment.status == PaymentStatus.PENDING
    assert payment.processed_at is None


def test_payment_response_rejects_unknown_status(
    payment_response_payload,
):
    payment_response_payload["status"] = "REFUNDED"

    with pytest.raises(ValidationError):
        PaymentResponse.model_validate(
            payment_response_payload
        )


@pytest.mark.parametrize(
    "amount",
    [
        Decimal("-1.00"),
        Decimal("0.001"),
        Decimal("10000000000.00"),
        Decimal("NaN"),
        Decimal("Infinity"),
    ],
)
def test_payment_response_rejects_invalid_amount(
    payment_response_payload,
    amount,
):
    payment_response_payload["amount"] = amount

    with pytest.raises(ValidationError):
        PaymentResponse.model_validate(
            payment_response_payload
        )


def test_ticket_response_serialization(
    ticket_response_payload,
):
    ticket = TicketResponse.model_validate(
        ticket_response_payload
    )

    assert ticket.model_dump(mode="json") == {
        "id": str(TICKET_ID),
        "reservation_id": str(RESERVATION_ID),
        "event_id": str(EVENT_ID),
        "sequence_number": 1,
        "validation_code": "JBSWY3DPEHPK3PXP",
        "status": "ISSUED",
        "created_at": "2026-11-28T16:00:00Z",
    }


@pytest.mark.parametrize(
    "validation_code",
    [
        "JBSWY3DPEHPK3PXP",
        "ABCDEFGHIJKLMNOP",
        "2222222222222222",
        "7777777777777777",
    ],
)
def test_ticket_accepts_valid_validation_code(
    ticket_response_payload,
    validation_code,
):
    ticket_response_payload["validation_code"] = (
        validation_code
    )

    ticket = TicketResponse.model_validate(
        ticket_response_payload
    )

    assert ticket.validation_code == validation_code


@pytest.mark.parametrize(
    "validation_code",
    [
        "",
        "A" * 15,
        "A" * 17,
        "A" * 15 + "0",
        "A" * 15 + "1",
        "A" * 15 + "8",
        "A" * 15 + "9",
        "abcdefghijklmnop",
        "A" * 15 + "=",
        "A" * 15 + " ",
        None,
        1234567890123456,
    ],
)
def test_ticket_rejects_invalid_validation_code(
    ticket_response_payload,
    validation_code,
):
    ticket_response_payload["validation_code"] = (
        validation_code
    )

    with pytest.raises(ValidationError):
        TicketResponse.model_validate(
            ticket_response_payload
        )


@pytest.mark.parametrize(
    "sequence_number",
    [0, -1, 1.0, 1.5, "1", True, None, 101, MAX_INTEGER],
)
def test_ticket_rejects_invalid_sequence_number(
    ticket_response_payload,
    sequence_number,
):
    ticket_response_payload["sequence_number"] = (
        sequence_number
    )

    with pytest.raises(ValidationError):
        TicketResponse.model_validate(
            ticket_response_payload
        )


def test_ticket_rejects_cancelled_status(
    ticket_response_payload,
):
    ticket_response_payload["status"] = "CANCELLED"

    with pytest.raises(ValidationError):
        TicketResponse.model_validate(
            ticket_response_payload
        )


@pytest.mark.parametrize(
    "mode",
    ["normal", "slow", "unavailable"],
)
def test_payment_fault_request_accepts_valid_mode(mode):
    request = PaymentFaultRequest.model_validate({
        "mode": mode,
    })

    assert request.mode == PaymentFaultMode(mode)


@pytest.mark.parametrize(
    "mode",
    ["NORMAL", "invalid", "", None, 123],
)
def test_payment_fault_request_rejects_invalid_mode(mode):
    with pytest.raises(ValidationError):
        PaymentFaultRequest.model_validate({
            "mode": mode,
        })


def test_payment_fault_request_requires_mode():
    with pytest.raises(ValidationError):
        PaymentFaultRequest.model_validate({})


def test_payment_fault_request_rejects_extra_fields():
    with pytest.raises(ValidationError):
        PaymentFaultRequest.model_validate({
            "mode": "slow",
            "timeout": 1000,
        })


@pytest.mark.parametrize(
    "mode",
    list(PaymentFaultMode),
)
def test_payment_fault_response_serialization(mode):
    response = PaymentFaultResponse(mode=mode)

    assert response.model_dump(mode="json") == {
        "mode": mode.value,
    }

def test_health_response_serialization():
    response = HealthResponse(
        status=HealthStatus.HEALTHY,
    )

    assert response.model_dump(mode="json") == {
        "status": "healthy",
    }


def test_health_response_rejects_unknown_status():
    with pytest.raises(ValidationError):
        HealthResponse.model_validate({
            "status": "unknown",
        })


@pytest.mark.parametrize(
    "schema",
    [
        EventCreate,
        EventResponse,
        EventListResponse,
        PaginationParams,
        ReservationCreate,
        ReservationResponse,
        PurchaseCreate,
        PaymentCreate,
        PaymentResponse,
        TicketResponse,
        PaymentFaultRequest,
        PaymentFaultResponse,
        HealthResponse,
    ],
)
@pytest.mark.parametrize(
    "mode",
    ["validation", "serialization"],
)
def test_schema_generation(schema, mode):
    json_schema = schema.model_json_schema(mode=mode)

    assert isinstance(json_schema, dict)
    assert json_schema["type"] == "object"
    assert "properties" in json_schema

@pytest.mark.parametrize(
    "field",
    ["price", "event_date"],
)
def test_event_input_json_schema_uses_strings(field):
    json_schema = EventCreate.model_json_schema(
        mode="validation"
    )

    field_schema = json_schema["properties"][field]

    while "$ref" in field_schema:
        reference = field_schema["$ref"]

        assert reference.startswith("#/$defs/")

        definition = reference.split("/")[-1]

        field_schema = json_schema["$defs"][definition]

    assert field_schema["type"] == "string"

@pytest.mark.parametrize(
    "value",
    [
        "0001-01-01T00:00:00+01:00",
        "9999-12-31T23:59:59-01:00",
    ],
)
def test_normalize_utc_rejects_overflow(value: str):
    from shared.api.schemas import normalize_utc

    parsed = datetime.fromisoformat(value)

    with pytest.raises(
        ValueError,
        match="Datetime is outside the supported UTC range",
    ):
        normalize_utc(parsed)


@pytest.mark.parametrize(
    "value",
    [
        "0001-01-01T00:00:00+00:00",
        "9999-12-31T23:59:59.999999+00:00",
    ],
)
def test_normalize_utc_accepts_valid_boundaries(value: str):
    from shared.api.schemas import normalize_utc

    parsed = datetime.fromisoformat(value)

    result = normalize_utc(parsed)

    assert result == parsed
    assert result.tzinfo == timezone.utc

@pytest.mark.parametrize("capacity,price", [
    (1, "9999999999.99"),
    (3, "3333333333.33"),
    (99, "101010101.01"),
    (100, "99999999.99"),
    (101, "99999999.99"),
    (MAX_INTEGER, "99999999.99"),
    (MAX_INTEGER, "0.00"),
])
def test_event_create_accepts_valid_pricing(event_payload, capacity, price):
    event = EventCreate.model_validate({**event_payload, "capacity": capacity, "price": price})
    assert event.capacity == capacity
    assert event.price == Decimal(price)


@pytest.mark.parametrize("capacity,price", [
    (2, "5000000000.00"),
    (3, "3333333333.34"),
    (99, "101010101.02"),
    (100, "100000000.00"),
    (101, "100000000.00"),
])
def test_event_create_rejects_invalid_pricing(event_payload, capacity, price):
    with pytest.raises(ValidationError):
        EventCreate.model_validate({**event_payload, "capacity": capacity, "price": price})


@pytest.mark.parametrize("schema", [ReservationCreate, PurchaseCreate])
@pytest.mark.parametrize("quantity", [1, 99, 100])
def test_purchase_quantity_boundaries(schema, reservation_payload, quantity):
    assert schema.model_validate({**reservation_payload, "quantity": quantity}).quantity == quantity


@pytest.mark.parametrize("quantity", [1, 100])
def test_reservation_response_accepts_quantity_boundaries(reservation_response_payload, quantity):
    assert ReservationResponse.model_validate({**reservation_response_payload, "quantity": quantity}).quantity == quantity


@pytest.mark.parametrize("quantity", [0, 101, MAX_INTEGER])
def test_reservation_response_rejects_invalid_quantity(reservation_response_payload, quantity):
    with pytest.raises(ValidationError):
        ReservationResponse.model_validate({**reservation_response_payload, "quantity": quantity})


@pytest.mark.parametrize("sequence_number", [1, 100])
def test_ticket_accepts_sequence_boundaries(ticket_response_payload, sequence_number):
    assert TicketResponse.model_validate({**ticket_response_payload, "sequence_number": sequence_number}).sequence_number == sequence_number
