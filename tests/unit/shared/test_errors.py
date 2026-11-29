from http import HTTPStatus
from typing import Annotated
from uuid import UUID

import pytest
import logging

from fastapi import FastAPI, Header, HTTPException
from fastapi.testclient import TestClient
from pydantic import ValidationError
from starlette.requests import Request

from shared.api.errors import (
    APIError,
    ErrorCode,
    ErrorDetail,
    ErrorReason,
    ErrorResponse,
    ERROR_MESSAGES,
    ERROR_STATUS_CODES,
)

from shared.api.exception_handlers import (
    get_request_id,
    register_exception_handlers,
)

from shared.api.schemas import EventCreate, PurchaseCreate, ReservationCreate


REQUEST_ID = "test-request-001"

EVENT_ID = "e175663b-321a-45e2-8b32-fdbbc4271794"

SENSITIVE_INFORMATION = (
    "Sensitive internal information"
)

EXPECTED_STATUS_CODES = {
    ErrorCode.VALIDATION_ERROR: 422,

    ErrorCode.EVENT_NOT_FOUND: 404,
    ErrorCode.RESERVATION_NOT_FOUND: 404,
    ErrorCode.PAYMENT_NOT_FOUND: 404,
    ErrorCode.TICKET_NOT_FOUND: 404,

    ErrorCode.OUT_OF_STOCK: 409,
    ErrorCode.IDEMPOTENCY_KEY_REUSED: 409,
    ErrorCode.REQUEST_IN_PROGRESS: 409,
    ErrorCode.INVALID_STATE_TRANSITION: 409,

    ErrorCode.SERVICE_UNAVAILABLE: 503,
    ErrorCode.INTERNAL_SERVER_ERROR: 500,

    ErrorCode.ROUTE_NOT_FOUND: 404,
    ErrorCode.METHOD_NOT_ALLOWED: 405,
}

EXPECTED_REASONS = {
    "LOCK_TIMEOUT",
    "DEADLOCK",
    "STATEMENT_TIMEOUT",
    "DB_UNAVAILABLE",
    "REDIS_UNAVAILABLE",
    "STOCK_NOT_INITIALIZED",
    "STOCK_RECONCILING",
}


@pytest.mark.parametrize(
    "code,expected_status",
    EXPECTED_STATUS_CODES.items(),
)
def test_error_status_code_mapping(
    code,
    expected_status,
):
    assert ERROR_STATUS_CODES[code] == expected_status

    assert isinstance(
        ERROR_STATUS_CODES[code],
        HTTPStatus,
    )

def test_all_error_codes_have_expected_mapping():
    assert set(ErrorCode) == (
        set(EXPECTED_STATUS_CODES)
        | {ErrorCode.HTTP_ERROR}
    )

    assert set(ERROR_STATUS_CODES) == set(
        EXPECTED_STATUS_CODES
    )


def test_all_error_codes_have_public_message():
    assert set(ERROR_MESSAGES) == set(ErrorCode)

    for message in ERROR_MESSAGES.values():
        assert isinstance(message, str)
        assert message.strip()

def test_error_reasons_match_contract():
    assert {
        reason.value for reason in ErrorReason
    } == EXPECTED_REASONS


def test_error_response_without_reason():
    response = ErrorResponse(
        error=ErrorDetail(
            code=ErrorCode.OUT_OF_STOCK,
            message="Insufficient ticket availability.",
        ),
        request_id=REQUEST_ID,
    )

    assert response.model_dump(
        mode="json",
        exclude_none=True,
    ) == {
        "error": {
            "code": "OUT_OF_STOCK",
            "message": "Insufficient ticket availability.",
        },
        "request_id": REQUEST_ID,
    }

@pytest.mark.parametrize(
    "reason",
    list(ErrorReason),
)
def test_error_response_with_reason(reason):
    response = ErrorResponse(
        error=ErrorDetail(
            code=ErrorCode.SERVICE_UNAVAILABLE,
            message="Service temporarily unavailable.",
            reason=reason,
        ),
        request_id=REQUEST_ID,
    )

    assert response.model_dump(
        mode="json",
        exclude_none=True,
    ) == {
        "error": {
            "code": "SERVICE_UNAVAILABLE",
            "message": "Service temporarily unavailable.",
            "reason": reason.value,
        },
        "request_id": REQUEST_ID,
    }

def test_service_unavailable_requires_reason():
    with pytest.raises(
        ValidationError,
        match="SERVICE_UNAVAILABLE requires a reason",
    ):
        ErrorDetail(
            code=ErrorCode.SERVICE_UNAVAILABLE,
            message="Service temporarily unavailable.",
        )

@pytest.mark.parametrize(
    "code",
    [
        code
        for code in ErrorCode
        if code != ErrorCode.SERVICE_UNAVAILABLE
    ],
)
def test_non_service_unavailable_rejects_reason(
    code,
):
    with pytest.raises(
        ValidationError,
        match="A reason is only allowed for SERVICE_UNAVAILABLE",
    ):
        ErrorDetail(
            code=code,
            message="Test error.",
            reason=ErrorReason.LOCK_TIMEOUT,
        )

def test_error_detail_rejects_unknown_code():
    with pytest.raises(ValidationError):
        ErrorDetail.model_validate({
            "code": "UNKNOWN_ERROR",
            "message": "Test error.",
        })


def test_error_detail_rejects_unknown_reason():
    with pytest.raises(ValidationError):
        ErrorDetail.model_validate({
            "code": "SERVICE_UNAVAILABLE",
            "message": "Test error.",
            "reason": "UNKNOWN_REASON",
        })

@pytest.mark.parametrize(
    "field",
    ["code", "message"],
)
def test_error_detail_requires_fields(field):
    payload = {
        "code": "OUT_OF_STOCK",
        "message": "Insufficient ticket availability.",
    }

    del payload[field]

    with pytest.raises(ValidationError):
        ErrorDetail.model_validate(payload)


@pytest.mark.parametrize(
    "field",
    ["error", "request_id"],
)
def test_error_response_requires_fields(field):
    payload = {
        "error": {
            "code": "OUT_OF_STOCK",
            "message": "Insufficient ticket availability.",
        },
        "request_id": REQUEST_ID,
    }

    del payload[field]

    with pytest.raises(ValidationError):
        ErrorResponse.model_validate(payload)


@pytest.mark.parametrize(
    "code,expected_status",
    [
        (code, status)
        for code, status
        in EXPECTED_STATUS_CODES.items()
        if code != ErrorCode.SERVICE_UNAVAILABLE
    ],
)
def test_api_error_properties(
    code,
    expected_status,
):
    error = APIError(code)

    assert isinstance(error, Exception)

    assert error.code == code
    assert error.status_code == expected_status
    assert error.reason is None

    assert error.detail.message == ERROR_MESSAGES[code]
    assert str(error) == ERROR_MESSAGES[code]

@pytest.mark.parametrize(
    "reason",
    list(ErrorReason),
)
def test_api_error_service_unavailable(reason):
    error = APIError(
        ErrorCode.SERVICE_UNAVAILABLE,
        reason=reason,
    )

    assert error.code == ErrorCode.SERVICE_UNAVAILABLE
    assert error.status_code == 503
    assert error.reason == reason

    assert error.detail.message == (
        "Service temporarily unavailable."
    )

def test_api_error_requires_reason_for_503():
    with pytest.raises(ValidationError):
        APIError(
            ErrorCode.SERVICE_UNAVAILABLE,
        )


def test_api_error_rejects_unexpected_reason():
    with pytest.raises(ValidationError):
        APIError(
            ErrorCode.OUT_OF_STOCK,
            reason=ErrorReason.LOCK_TIMEOUT,
        )

def test_api_error_to_response():
    error = APIError(
        ErrorCode.OUT_OF_STOCK,
    )

    response = error.to_response(REQUEST_ID)

    assert isinstance(response, ErrorResponse)

    assert response.request_id == REQUEST_ID
    assert response.error.code == ErrorCode.OUT_OF_STOCK

    assert response.model_dump(
        mode="json",
        exclude_none=True,
    ) == {
        "error": {
            "code": "OUT_OF_STOCK",
            "message": "Insufficient ticket availability.",
        },
        "request_id": REQUEST_ID,
    }


def test_api_error_to_response_with_reason():
    error = APIError(
        ErrorCode.SERVICE_UNAVAILABLE,
        reason=ErrorReason.DB_UNAVAILABLE,
    )

    response = error.to_response(REQUEST_ID)

    assert response.model_dump(
        mode="json",
        exclude_none=True,
    ) == {
        "error": {
            "code": "SERVICE_UNAVAILABLE",
            "message": "Service temporarily unavailable.",
            "reason": "DB_UNAVAILABLE",
        },
        "request_id": REQUEST_ID,
    }


@pytest.fixture
def app():
    application = FastAPI(debug=False)

    register_exception_handlers(application)

    @application.get("/test/error/{code}")
    async def known_error(code: ErrorCode):
        raise APIError(code)

    @application.get("/test/unavailable/{reason}")
    async def unavailable(reason: ErrorReason):
        raise APIError(
            ErrorCode.SERVICE_UNAVAILABLE,
            reason=reason,
        )

    @application.post("/test/purchase")
    async def purchase(
        payload: PurchaseCreate,
        idempotency_key: Annotated[
            str,
            Header(
                alias="Idempotency-Key",
                min_length=8,
                max_length=64,
            ),
        ],
    ):
        return payload

    @application.post("/test/events")
    async def create_event(payload: EventCreate):
        return payload

    @application.post("/test/reservations")
    async def create_reservation(payload: ReservationCreate):
        return payload

    @application.get("/test/unexpected")
    async def unexpected():
        raise RuntimeError(
            SENSITIVE_INFORMATION
        )

    @application.get(
        "/test/invalid-response",
        response_model=PurchaseCreate,
    )
    async def invalid_response():
        return {
            "event_id": "invalid-uuid",
            "quantity": 0,
        }

    @application.get("/test/http-error/{status_code}")
    async def http_error(status_code: int):
        raise HTTPException(
            status_code=status_code,
            detail=SENSITIVE_INFORMATION,
        )

    @application.get("/test/authentication")
    async def authentication():
        raise HTTPException(
            status_code=401,
            detail=SENSITIVE_INFORMATION,
            headers={
                "WWW-Authenticate": "Bearer",
                "X-Internal-Info": SENSITIVE_INFORMATION,
            },
        )

    return application

@pytest.fixture
def client(app):
    with TestClient(
        app,
        raise_server_exceptions=False,
    ) as test_client:
        yield test_client


def assert_error_response(
    response,
    *,
    status_code,
    code,
    request_id=None,
    reason=None,
):
    assert response.status_code == status_code

    body = response.json()

    assert set(body) == {
        "error",
        "request_id",
    }

    expected_error = {
        "code": code.value,
        "message": ERROR_MESSAGES[code],
    }

    if reason is not None:
        expected_error["reason"] = reason.value

    assert body["error"] == expected_error

    assert isinstance(body["request_id"], str)
    assert body["request_id"]

    assert response.headers["X-Request-Id"] == (
        body["request_id"]
    )

    if request_id is not None:
        assert body["request_id"] == request_id


@pytest.mark.parametrize(
    "code,expected_status",
    [
        (code, status)
        for code, status
        in EXPECTED_STATUS_CODES.items()
        if code != ErrorCode.SERVICE_UNAVAILABLE
    ],
)
def test_api_error_handler(
    client,
    code,
    expected_status,
):
    response = client.get(
        f"/test/error/{code.value}",
        headers={
            "X-Request-Id": REQUEST_ID,
        },
    )

    assert_error_response(
        response,
        status_code=expected_status,
        code=code,
        request_id=REQUEST_ID,
    )

@pytest.mark.parametrize(
    "reason",
    list(ErrorReason),
)
def test_service_unavailable_handler(
    client,
    reason,
):
    response = client.get(
        f"/test/unavailable/{reason.value}",
        headers={
            "X-Request-Id": REQUEST_ID,
        },
    )

    assert_error_response(
        response,
        status_code=503,
        code=ErrorCode.SERVICE_UNAVAILABLE,
        reason=reason,
        request_id=REQUEST_ID,
    )


def test_valid_purchase_request(client):
    response = client.post(
        "/test/purchase",
        json={
            "event_id": EVENT_ID,
            "quantity": 2,
        },
        headers={
            "Idempotency-Key": "test-key-001",
        },
    )

    assert response.status_code == 200

    assert response.json() == {
        "event_id": EVENT_ID,
        "quantity": 2,
    }

@pytest.mark.parametrize(
    "quantity",
    [
        0,
        -1,
        1.0,
        1.5,
        "2",
        True,
        None,
        101,
    ],
)
def test_validation_handler_rejects_invalid_quantity(
    client,
    quantity,
):
    response = client.post(
        "/test/purchase",
        json={
            "event_id": EVENT_ID,
            "quantity": quantity,
        },
        headers={
            "Idempotency-Key": "test-key-001",
            "X-Request-Id": REQUEST_ID,
        },
    )

    assert_error_response(
        response,
        status_code=422,
        code=ErrorCode.VALIDATION_ERROR,
        request_id=REQUEST_ID,
    )

@pytest.mark.parametrize(
    "field",
    ["event_id", "quantity"],
)
def test_validation_handler_rejects_missing_fields(
    client,
    field,
):
    payload = {
        "event_id": EVENT_ID,
        "quantity": 2,
    }

    del payload[field]

    response = client.post(
        "/test/purchase",
        json=payload,
        headers={
            "Idempotency-Key": "test-key-001",
        },
    )

    assert_error_response(
        response,
        status_code=422,
        code=ErrorCode.VALIDATION_ERROR,
    )

def test_validation_handler_rejects_missing_header(
    client,
):
    response = client.post(
        "/test/purchase",
        json={
            "event_id": EVENT_ID,
            "quantity": 2,
        },
        headers={
            "X-Request-Id": REQUEST_ID,
        },
    )

    assert_error_response(
        response,
        status_code=422,
        code=ErrorCode.VALIDATION_ERROR,
        request_id=REQUEST_ID,
    )

@pytest.mark.parametrize(
    "key",
    [
        "",
        "a" * 7,
        "a" * 65,
    ],
)
def test_validation_handler_rejects_invalid_header_length(
    client,
    key,
):
    response = client.post(
        "/test/purchase",
        json={
            "event_id": EVENT_ID,
            "quantity": 2,
        },
        headers={
            "Idempotency-Key": key,
        },
    )

    assert_error_response(
        response,
        status_code=422,
        code=ErrorCode.VALIDATION_ERROR,
    )

def test_validation_handler_rejects_malformed_json(
    client,
):
    response = client.post(
        "/test/purchase",
        content='{"event_id": ',
        headers={
            "Content-Type": "application/json",
            "Idempotency-Key": "test-key-001",
            "X-Request-Id": REQUEST_ID,
        },
    )

    assert_error_response(
        response,
        status_code=422,
        code=ErrorCode.VALIDATION_ERROR,
        request_id=REQUEST_ID,
    )

def test_validation_handler_does_not_expose_input(
    client,
):
    response = client.post(
        "/test/purchase",
        json={
            "event_id": EVENT_ID,
            "quantity": SENSITIVE_INFORMATION,
        },
        headers={
            "Idempotency-Key": "test-key-001",
        },
    )

    assert_error_response(
        response,
        status_code=422,
        code=ErrorCode.VALIDATION_ERROR,
    )

    assert SENSITIVE_INFORMATION not in response.text


@pytest.mark.parametrize(
    "request_id",
    [
        "custom-request-id",
        "req-123",
        "e175663b-321a-45e2-8b32-fdbbc4271794",
    ],
)
def test_request_id_is_preserved(
    client,
    request_id,
):
    response = client.get(
        "/test/error/OUT_OF_STOCK",
        headers={
            "X-Request-Id": request_id,
        },
    )

    assert_error_response(
        response,
        status_code=409,
        code=ErrorCode.OUT_OF_STOCK,
        request_id=request_id,
    )

@pytest.mark.parametrize(
    "path,status_code,code",
    [
        (
            "/test/error/OUT_OF_STOCK",
            409,
            ErrorCode.OUT_OF_STOCK,
        ),
        (
            "/test/unexpected",
            500,
            ErrorCode.INTERNAL_SERVER_ERROR,
        ),
        (
            "/nonexistent",
            404,
            ErrorCode.ROUTE_NOT_FOUND,
        ),
    ],
)
def test_request_id_is_generated_when_missing(
    client,
    path,
    status_code,
    code,
):
    response = client.get(path)

    assert_error_response(
        response,
        status_code=status_code,
        code=code,
    )

    generated_id = UUID(
        response.json()["request_id"]
    )

    assert generated_id.version == 4

def test_request_id_is_generated_for_validation_error(
    client,
):
    response = client.post(
        "/test/purchase",
        json={
            "event_id": EVENT_ID,
            "quantity": 0,
        },
        headers={
            "Idempotency-Key": "test-key-001",
        },
    )

    assert_error_response(
        response,
        status_code=422,
        code=ErrorCode.VALIDATION_ERROR,
    )

    generated_id = UUID(
        response.json()["request_id"]
    )

    assert generated_id.version == 4

def test_requests_receive_distinct_generated_ids(
    client,
):
    first = client.get(
        "/test/error/OUT_OF_STOCK"
    )

    second = client.get(
        "/test/error/OUT_OF_STOCK"
    )

    assert first.status_code == 409
    assert second.status_code == 409

    first_id = first.json()["request_id"]
    second_id = second.json()["request_id"]

    assert first_id != second_id

def test_request_id_prioritizes_request_state():
    request = Request({
        "type": "http",
        "headers": [
            (b"x-request-id", b"header-id"),
        ],
        "state": {
            "request_id": "state-id",
        },
    })

    assert get_request_id(request) == "state-id"

def test_request_id_is_cached_in_request_state():
    request = Request({
        "type": "http",
        "headers": [],
    })

    first = get_request_id(request)
    second = get_request_id(request)

    assert first == second
    assert request.state.request_id == first

    assert UUID(first).version == 4


def test_unexpected_error_handler(client):
    response = client.get(
        "/test/unexpected",
        headers={
            "X-Request-Id": REQUEST_ID,
        },
    )

    assert_error_response(
        response,
        status_code=500,
        code=ErrorCode.INTERNAL_SERVER_ERROR,
        request_id=REQUEST_ID,
    )

    assert SENSITIVE_INFORMATION not in response.text
    assert "RuntimeError" not in response.text
    assert "Traceback" not in response.text

def test_unexpected_error_is_logged(
    client,
    caplog,
):
    with caplog.at_level(
        logging.ERROR,
        logger="shared.api.exception_handlers",
    ):
        response = client.get(
            "/test/unexpected",
            headers={
                "X-Request-Id": REQUEST_ID,
            },
        )

    assert response.status_code == 500

    records = [
        record
        for record in caplog.records
        if record.name == (
            "shared.api.exception_handlers"
        )
    ]

    assert any(
        record.getMessage()
        == "Unexpected application error"
        for record in records
    )

    assert any(
        getattr(record, "request_id", None)
        == REQUEST_ID
        and getattr(record, "exception_type", None)
        == "RuntimeError"
        for record in records
    )

    assert all(
        SENSITIVE_INFORMATION not in record.getMessage()
        for record in records
    )

def test_invalid_response_is_internal_error(
    client,
):
    response = client.get(
        "/test/invalid-response",
        headers={
            "X-Request-Id": REQUEST_ID,
        },
    )

    assert_error_response(
        response,
        status_code=500,
        code=ErrorCode.INTERNAL_SERVER_ERROR,
        request_id=REQUEST_ID,
    )

    assert "invalid-uuid" not in response.text
    assert "ResponseValidationError" not in response.text


def test_route_not_found_handler(client):
    response = client.get(
        "/nonexistent",
        headers={
            "X-Request-Id": REQUEST_ID,
        },
    )

    assert_error_response(
        response,
        status_code=404,
        code=ErrorCode.ROUTE_NOT_FOUND,
        request_id=REQUEST_ID,
    )

def test_method_not_allowed_handler(client):
    response = client.post(
        "/test/error/OUT_OF_STOCK",
        headers={
            "X-Request-Id": REQUEST_ID,
        },
    )

    assert_error_response(
        response,
        status_code=405,
        code=ErrorCode.METHOD_NOT_ALLOWED,
        request_id=REQUEST_ID,
    )

    assert "GET" in {
        method.strip()
        for method in response.headers["Allow"].split(",")
    }

@pytest.mark.parametrize(
    "status_code,expected_code",
    [
        (400, ErrorCode.HTTP_ERROR),
        (401, ErrorCode.HTTP_ERROR),
        (403, ErrorCode.HTTP_ERROR),
        (404, ErrorCode.ROUTE_NOT_FOUND),
        (405, ErrorCode.METHOD_NOT_ALLOWED),
        (409, ErrorCode.HTTP_ERROR),
        (422, ErrorCode.VALIDATION_ERROR),
        (429, ErrorCode.HTTP_ERROR),
    ],
)
def test_http_exception_handler(
    client,
    status_code,
    expected_code,
):
    response = client.get(
        f"/test/http-error/{status_code}",
        headers={
            "X-Request-Id": REQUEST_ID,
        },
    )

    assert_error_response(
        response,
        status_code=status_code,
        code=expected_code,
        request_id=REQUEST_ID,
    )

    assert SENSITIVE_INFORMATION not in response.text

@pytest.mark.parametrize(
    "status_code",
    [500, 502, 503, 504],
)
def test_untranslated_server_error_becomes_500(
    client,
    status_code,
):
    response = client.get(
        f"/test/http-error/{status_code}",
        headers={
            "X-Request-Id": REQUEST_ID,
        },
    )

    assert_error_response(
        response,
        status_code=500,
        code=ErrorCode.INTERNAL_SERVER_ERROR,
        request_id=REQUEST_ID,
    )

    assert SENSITIVE_INFORMATION not in response.text

def test_http_exception_preserves_allowed_headers(
    client,
):
    response = client.get(
        "/test/authentication",
        headers={
            "X-Request-Id": REQUEST_ID,
        },
    )

    assert_error_response(
        response,
        status_code=401,
        code=ErrorCode.HTTP_ERROR,
        request_id=REQUEST_ID,
    )

    assert response.headers["WWW-Authenticate"] == (
        "Bearer"
    )

    assert "X-Internal-Info" not in response.headers

    assert SENSITIVE_INFORMATION not in response.text


@pytest.mark.parametrize("path", ["/test/purchase", "/test/reservations"])
@pytest.mark.parametrize("quantity", [1, 100])
def test_http_accepts_quantity_boundaries(client, path, quantity):
    response = client.post(path, json={"event_id": EVENT_ID, "quantity": quantity}, headers={"Idempotency-Key": "test-key-001"})
    assert response.status_code == 200
    assert response.json()["quantity"] == quantity


def test_http_rejects_reservation_above_purchase_limit(client):
    response = client.post("/test/reservations", json={"event_id": EVENT_ID, "quantity": 101}, headers={"X-Request-Id": REQUEST_ID})
    assert_error_response(response, status_code=422, code=ErrorCode.VALIDATION_ERROR, request_id=REQUEST_ID)


@pytest.mark.parametrize("capacity,price,status", [
    (1, "9999999999.99", 200),
    (101, "99999999.99", 200),
    (2, "5000000000.00", 422),
    (100, "100000000.00", 422),
    (2147483648, "0.00", 422),
])
def test_http_event_pricing(client, capacity, price, status):
    response = client.post("/test/events", json={"name": "Festival", "description": "Evento de teste", "event_date": "2027-06-15T20:00:00Z", "capacity": capacity, "price": price}, headers={"X-Request-Id": REQUEST_ID})
    if status == 422:
        assert_error_response(response, status_code=422, code=ErrorCode.VALIDATION_ERROR, request_id=REQUEST_ID)
    else:
        assert response.status_code == 200
        assert response.json()["capacity"] == capacity
        assert response.json()["price"] == price
