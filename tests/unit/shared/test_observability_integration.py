import asyncio
import io
import json
import logging
from uuid import UUID

import pytest
from fastapi import FastAPI
from starlette.requests import Request

from shared.api.errors import APIError, ErrorCode, ErrorReason, ERROR_MESSAGES
from shared.api.exception_handlers import get_request_id, register_exception_handlers
from shared.api.schemas import PurchaseCreate
from shared.observability.context import RequestContext, bind_context, get_request_context, request_context
from shared.observability.logging import JSONFormatter
from shared.observability.middleware import RequestContextMiddleware

REQUEST_ID = "test-request-001"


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


S5_SECRET = "SEGREDO-INTERNO-S5"
S5_EVENT = "e175663b-321a-45e2-8b32-fdbbc4271794"
S5_RESERVATION = "46dce83f-a4f7-5e6e-8037-38f2e9bb356e"
S5_HANDLER_LOGGER = "shared.api.exception_handlers"


class S5Response:

    def __init__(self, status, raw_headers, body, exc):
        from starlette.datastructures import Headers

        self.status_code = status
        self.headers = Headers(raw=[
            (k.encode("latin-1"), v.encode("latin-1"))
            for k, v in raw_headers
        ])
        self.raw_headers = raw_headers
        self.content = body
        self.text = body.decode("utf-8")
        self.exc = exc

    def json(self):
        return json.loads(self.content)

    def header_values(self, name):
        return [v for k, v in self.raw_headers if k.lower() == name.lower()]


async def s5_call(app, method="GET", path="/", headers=(), body=b""):
    raw_headers = [(b"host", b"testserver")] + [
        (k.lower().encode("latin-1"), v.encode("latin-1"))
        for k, v in headers
    ]
    scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "root_path": "",
        "query_string": b"",
        "headers": raw_headers,
        "client": ("testclient", 50000),
        "server": ("testserver", 80),
    }
    delivered = False
    never = asyncio.Event()
    status = None
    response_headers = []
    chunks = []

    async def receive():
        nonlocal delivered
        if not delivered:
            delivered = True
            return {"type": "http.request", "body": body,
                    "more_body": False}
        await never.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        nonlocal status, response_headers
        if message["type"] == "http.response.start":
            status = message["status"]
            response_headers = [
                (k.decode("latin-1"), v.decode("latin-1"))
                for k, v in message.get("headers", [])
            ]
        elif message["type"] == "http.response.body":
            chunks.append(message.get("body", b""))

    exc = None
    try:
        await asyncio.wait_for(app(scope, receive, send), timeout=15)
    except Exception as error:
        exc = error
    return S5Response(status, response_headers, b"".join(chunks), exc)


class S5Observed:

    def __init__(self):
        self.entries = []

    def record(self, request):
        self.entries.append(
            {
                "state": getattr(request.state, "request_id", None),
                "context": get_request_context(),
            }
        )


def build_s5_app(observed, gate=None):
    application = FastAPI(debug=False)
    register_exception_handlers(application)

    @application.get("/s5/ok")
    async def ok(request: Request):
        observed.record(request)
        return {"ok": True}

    @application.get("/s5/error/{code}")
    async def known(request: Request, code: str):
        observed.record(request)
        raise APIError(ErrorCode(code))

    @application.get("/s5/unavailable/{reason}")
    async def unavailable(request: Request, reason: str):
        observed.record(request)
        raise APIError(
            ErrorCode.SERVICE_UNAVAILABLE,
            reason=ErrorReason(reason),
        )

    @application.post("/s5/purchase")
    async def purchase(request: Request, payload: PurchaseCreate):
        observed.record(request)
        return payload

    @application.get("/s5/unexpected")
    async def unexpected(request: Request):
        bind_context(event_id=S5_EVENT, reservation_id=S5_RESERVATION)
        observed.record(request)
        raise RuntimeError(S5_SECRET)

    @application.get("/s5/gate/{kind}")
    async def gated(request: Request, kind: str):
        number = int(request.headers["x-number"])
        bind_context(
            event_id=f"event-{number}",
            reservation_id=f"reservation-{number}",
        )
        await gate.wait()
        observed.record(request)
        if kind == "unexpected":
            raise RuntimeError(S5_SECRET)
        if kind == "conflict":
            raise APIError(ErrorCode.OUT_OF_STOCK)
        return {"number": number}

    return application


class S5LogCapture:
    def __init__(self, name=S5_HANDLER_LOGGER):
        self.buffer = io.StringIO()
        self.handler = logging.StreamHandler(self.buffer)
        self.handler.setFormatter(JSONFormatter())
        self.logger = logging.getLogger(name)
        self._saved = (self.logger.level, self.logger.propagate)
        self.logger.addHandler(self.handler)
        self.logger.setLevel(logging.DEBUG)

    def close(self):
        self.logger.removeHandler(self.handler)
        self.logger.setLevel(self._saved[0])
        self.logger.propagate = self._saved[1]

    def lines(self):
        return [
            json.loads(line)
            for line in self.buffer.getvalue().splitlines()
            if line
        ]


@pytest.fixture
def s5_logs():
    capture = S5LogCapture()
    yield capture
    capture.close()


@pytest.fixture(autouse=True)
def s5_no_context_leak():
    assert get_request_context() == RequestContext()
    yield
    assert get_request_context() == RequestContext()


S5_JSON = [("content-type", "application/json")]
S5_VALID_BODY = json.dumps({"event_id": S5_EVENT, "quantity": 2}).encode()
S5_INVALID_BODY = json.dumps({"event_id": S5_EVENT, "quantity": 0}).encode()
S5_MALFORMED_BODY = b'{"event_id": "'


S5_OUTCOMES = [
    ("success", "GET", "/s5/ok", [], b"", 200, None, None, True),
    ("validation-422", "POST", "/s5/purchase", S5_JSON, S5_INVALID_BODY,
     422, ErrorCode.VALIDATION_ERROR, None, False),
    ("malformed-json", "POST", "/s5/purchase", S5_JSON, S5_MALFORMED_BODY,
     422, ErrorCode.VALIDATION_ERROR, None, False),
    ("not-found-404", "GET", "/s5/rota-inexistente", [], b"",
     404, ErrorCode.ROUTE_NOT_FOUND, None, False),
    ("method-not-allowed-405", "POST", "/s5/ok", [], b"",
     405, ErrorCode.METHOD_NOT_ALLOWED, None, False),
    ("conflict-409", "GET", "/s5/error/OUT_OF_STOCK", [], b"",
     409, ErrorCode.OUT_OF_STOCK, None, True),
    ("unavailable-503", "GET", "/s5/unavailable/LOCK_TIMEOUT", [], b"",
     503, ErrorCode.SERVICE_UNAVAILABLE, ErrorReason.LOCK_TIMEOUT, True),
    ("unexpected-500", "GET", "/s5/unexpected", [], b"",
     500, ErrorCode.INTERNAL_SERVER_ERROR, None, True),
]
S5_IDS = [case[0] for case in S5_OUTCOMES]


def s5_expect(response, status, code, reason, request_id=None):
    if code is None:
        assert response.status_code == status
        return
    assert_error_response(
        response,
        status_code=status,
        code=code,
        request_id=request_id,
        reason=reason,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("case", S5_OUTCOMES, ids=S5_IDS)
async def test_s5_incoming_request_id_matches_header_body_and_context(case):
    _, method, path, extra, body, status, code, reason, runs = case
    observed = S5Observed()
    wrapped = RequestContextMiddleware(build_s5_app(observed))

    response = await s5_call(
        wrapped, method, path,
        headers=[("X-Request-Id", REQUEST_ID)] + extra, body=body,
    )

    s5_expect(response, status, code, reason, request_id=REQUEST_ID)
    assert response.header_values("X-Request-Id") == [REQUEST_ID]
    if runs:
        assert len(observed.entries) == 1
        entry = observed.entries[0]
        assert entry["state"] == REQUEST_ID
        assert entry["context"].request_id == REQUEST_ID
    else:
        assert observed.entries == []
    assert get_request_context() == RequestContext()


@pytest.mark.asyncio
@pytest.mark.parametrize("case", S5_OUTCOMES, ids=S5_IDS)
async def test_s5_generated_request_id_is_consistent_everywhere(case):
    _, method, path, extra, body, status, code, reason, runs = case
    observed = S5Observed()
    wrapped = RequestContextMiddleware(build_s5_app(observed))

    response = await s5_call(wrapped, method, path, headers=extra, body=body)

    s5_expect(response, status, code, reason)
    generated = response.headers["X-Request-Id"]
    assert UUID(generated).version == 4
    assert len(response.header_values("X-Request-Id")) == 1
    if code is not None:
        assert response.json()["request_id"] == generated
    if runs:
        assert observed.entries[0]["state"] == generated
        assert observed.entries[0]["context"].request_id == generated


@pytest.mark.asyncio
async def test_s5_unexpected_error_still_reaches_the_server_after_response():
    wrapped = RequestContextMiddleware(build_s5_app(S5Observed()))
    response = await s5_call(
        wrapped, path="/s5/unexpected",
        headers=[("X-Request-Id", REQUEST_ID)],
    )
    assert isinstance(response.exc, RuntimeError)
    assert str(response.exc) == S5_SECRET
    assert_error_response(
        response, status_code=500, code=ErrorCode.INTERNAL_SERVER_ERROR,
        request_id=REQUEST_ID,
    )
    assert S5_SECRET not in response.text
    assert get_request_context() == RequestContext()


@pytest.mark.asyncio
async def test_s5_request_id_is_preserved_during_http_500():
    observed = S5Observed()
    wrapped = RequestContextMiddleware(build_s5_app(observed))
    response = await s5_call(
        wrapped, path="/s5/unexpected",
        headers=[("X-Request-Id", "id-500-preservado")],
    )
    assert response.status_code == 500
    assert response.json()["request_id"] == "id-500-preservado"
    assert response.header_values("X-Request-Id") == ["id-500-preservado"]

    assert observed.entries[0]["context"].request_id == "id-500-preservado"
    assert observed.entries[0]["context"].event_id == S5_EVENT


@pytest.mark.asyncio
async def test_s5_unexpected_error_log_carries_all_associated_identifiers(
    s5_logs,
):
    wrapped = RequestContextMiddleware(build_s5_app(S5Observed()))
    response = await s5_call(
        wrapped, path="/s5/unexpected",
        headers=[("X-Request-Id", REQUEST_ID)],
    )
    assert response.status_code == 500

    lines = s5_logs.lines()
    assert len(lines) == 1
    line = lines[0]
    assert line["level"] == "ERROR"
    assert line["logger"] == S5_HANDLER_LOGGER
    assert line["message"] == "Unexpected application error"
    assert line["request_id"] == REQUEST_ID
    assert line["event_id"] == S5_EVENT
    assert line["reservation_id"] == S5_RESERVATION
    assert line["exception_type"] == "RuntimeError"
    assert S5_SECRET not in s5_logs.buffer.getvalue()
    assert "Traceback" not in s5_logs.buffer.getvalue()


@pytest.mark.asyncio
async def test_s5_unexpected_error_record_carries_no_exception_payload():
    records = []

    class Collector(logging.Handler):
        def emit(self, record):
            records.append(record)

    collector = Collector()
    logger = logging.getLogger(S5_HANDLER_LOGGER)
    saved_level = logger.level
    logger.addHandler(collector)
    logger.setLevel(logging.DEBUG)
    try:
        wrapped = RequestContextMiddleware(build_s5_app(S5Observed()))
        await s5_call(wrapped, path="/s5/unexpected",
                      headers=[("X-Request-Id", REQUEST_ID)])
    finally:
        logger.removeHandler(collector)
        logger.setLevel(saved_level)

    assert len(records) == 1
    record = records[0]
    assert record.exc_info is None and record.exc_text is None
    assert record.stack_info is None
    assert S5_SECRET not in record.getMessage()
    assert record.exception_type == "RuntimeError"
    assert record.request_id == REQUEST_ID


@pytest.mark.asyncio
async def test_s5_error_log_has_null_business_ids_when_unavailable(s5_logs):
    class Boom(Exception):
        pass

    application = FastAPI(debug=False)
    register_exception_handlers(application)

    @application.get("/s5/boom")
    async def boom():
        raise Boom(S5_SECRET)

    wrapped = RequestContextMiddleware(application)
    await s5_call(wrapped, path="/s5/boom",
                  headers=[("X-Request-Id", REQUEST_ID)])
    line = s5_logs.lines()[0]
    assert line["request_id"] == REQUEST_ID
    assert line["event_id"] is None and line["reservation_id"] is None
    assert line["exception_type"] == "Boom"


@pytest.mark.asyncio
async def test_s5_handlers_work_without_the_middleware(s5_logs):
    observed = S5Observed()
    application = build_s5_app(observed)


    response = await s5_call(
        application, path="/s5/error/OUT_OF_STOCK",
        headers=[("X-Request-Id", REQUEST_ID)],
    )
    assert_error_response(
        response, status_code=409, code=ErrorCode.OUT_OF_STOCK,
        request_id=REQUEST_ID,
    )
    assert observed.entries[0]["context"] == RequestContext()


    response = await s5_call(application, path="/s5/error/OUT_OF_STOCK")
    assert_error_response(
        response, status_code=409, code=ErrorCode.OUT_OF_STOCK,
    )
    assert UUID(response.json()["request_id"]).version == 4


    response = await s5_call(
        application, path="/s5/unexpected",
        headers=[("X-Request-Id", "sem-middleware")],
    )
    assert response.json()["request_id"] == "sem-middleware"
    assert s5_logs.lines()[-1]["request_id"] == "sem-middleware"


@pytest.mark.asyncio
async def test_s5_success_response_has_header_only_with_the_middleware():
    application = build_s5_app(S5Observed())
    bare = await s5_call(application, path="/s5/ok")
    assert bare.header_values("X-Request-Id") == []
    wrapped = await s5_call(
        RequestContextMiddleware(application), path="/s5/ok"
    )
    assert len(wrapped.header_values("X-Request-Id")) == 1


def _bare_request(headers=(), state=None):
    scope = {
        "type": "http",
        "headers": [(k.encode(), v.encode()) for k, v in headers],
    }
    if state is not None:
        scope["state"] = state
    return Request(scope)


def test_s5_request_id_source_priority_state_context_header_generated():
    header = [("x-request-id", "header-id")]


    with request_context("context-id"):
        request = _bare_request(header, state={"request_id": "state-id"})
        assert get_request_id(request) == "state-id"


    with request_context("context-id"):
        request = _bare_request(header)
        assert get_request_id(request) == "context-id"
        assert request.state.request_id == "context-id"


    request = _bare_request(header)
    assert get_request_id(request) == "header-id"
    assert request.state.request_id == "header-id"


    request = _bare_request()
    generated = get_request_id(request)
    assert UUID(generated).version == 4
    assert get_request_id(request) == generated


def test_s5_empty_sources_are_skipped_in_priority_order():
    header = [("x-request-id", "header-id")]

    with request_context(""):
        request = _bare_request(header, state={"request_id": ""})
        assert get_request_id(request) == "header-id"

    request = _bare_request([("x-request-id", "")])
    assert UUID(get_request_id(request)).version == 4


@pytest.mark.asyncio
async def test_s5_concurrent_unexpected_errors_keep_their_own_identifiers(
    s5_logs,
):
    n = 6
    gate = asyncio.Barrier(n)
    observed = S5Observed()
    wrapped = RequestContextMiddleware(build_s5_app(observed, gate))

    responses = await asyncio.gather(
        *(
            s5_call(
                wrapped, path="/s5/gate/unexpected",
                headers=[("X-Request-Id", f"req-{i}"), ("X-Number", str(i))],
            )
            for i in range(n)
        )
    )

    for i, response in enumerate(responses):
        assert_error_response(
            response, status_code=500,
            code=ErrorCode.INTERNAL_SERVER_ERROR, request_id=f"req-{i}",
        )
        assert S5_SECRET not in response.text

    by_request = {line["request_id"]: line for line in s5_logs.lines()}
    assert set(by_request) == {f"req-{i}" for i in range(n)}
    for i in range(n):
        assert by_request[f"req-{i}"]["event_id"] == f"event-{i}"
        assert by_request[f"req-{i}"]["reservation_id"] == f"reservation-{i}"
        assert by_request[f"req-{i}"]["exception_type"] == "RuntimeError"


@pytest.mark.asyncio
async def test_s5_concurrent_mixed_outcomes_do_not_cross_identifiers():
    kinds = ["ok", "conflict", "unexpected"] * 2
    gate = asyncio.Barrier(len(kinds))
    observed = S5Observed()
    wrapped = RequestContextMiddleware(build_s5_app(observed, gate))

    gated = [
        s5_call(
            wrapped, path=f"/s5/gate/{kind}",
            headers=[("X-Request-Id", f"mix-{i}"), ("X-Number", str(i))],
        )
        for i, kind in enumerate(kinds)
    ]

    ungated = [
        s5_call(
            wrapped, "POST", "/s5/purchase",
            headers=S5_JSON + [("X-Request-Id", "mix-422")],
            body=S5_INVALID_BODY,
        ),
        s5_call(wrapped, path="/s5/inexistente",
                headers=[("X-Request-Id", "mix-404")]),
    ]
    results = await asyncio.gather(*gated, *ungated)
    gated_results, (r422, r404) = results[: len(kinds)], results[len(kinds):]

    expectations = {
        "ok": (200, None),
        "conflict": (409, ErrorCode.OUT_OF_STOCK),
        "unexpected": (500, ErrorCode.INTERNAL_SERVER_ERROR),
    }
    for i, (kind, response) in enumerate(zip(kinds, gated_results)):
        status, code = expectations[kind]
        assert response.status_code == status
        assert response.header_values("X-Request-Id") == [f"mix-{i}"]
        if code is not None:
            assert response.json()["request_id"] == f"mix-{i}"
    assert r422.json()["request_id"] == "mix-422" and r422.status_code == 422
    assert r404.json()["request_id"] == "mix-404" and r404.status_code == 404


    for entry in observed.entries:
        context = entry["context"]
        number = int(context.event_id.split("-")[1])
        assert context.request_id == f"mix-{number}" == entry["state"]
        assert context.reservation_id == f"reservation-{number}"


@pytest.mark.asyncio
async def test_s5_concurrent_requests_without_ids_receive_distinct_ids():
    n = 6
    gate = asyncio.Barrier(n)
    wrapped = RequestContextMiddleware(
        build_s5_app(S5Observed(), gate)
    )
    responses = await asyncio.gather(
        *(
            s5_call(wrapped, path="/s5/gate/conflict",
                    headers=[("X-Number", str(i))])
            for i in range(n)
        )
    )
    ids = [r.headers["X-Request-Id"] for r in responses]
    assert len(set(ids)) == n
    for response, rid in zip(responses, ids):
        assert response.json()["request_id"] == rid
        assert UUID(rid).version == 4
    assert get_request_context() == RequestContext()
