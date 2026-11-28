from __future__ import annotations

import asyncio
import contextvars
import dataclasses
import io
import json
import logging
import os
import time
import uuid
from datetime import datetime, timezone

import pytest

from shared.observability import context as context_module
from shared.observability.context import (
    REQUEST_ID_HEADER,
    RequestContext,
    bind_context,
    get_request_context,
    request_context,
    resolve_request_id,
)
from shared.observability.logging import JSONFormatter, configure_logging
from shared.observability.middleware import RequestContextMiddleware

EVENT_ID = uuid.UUID("e175663b-321a-45e2-8b32-fdbbc4271794")
RESERVATION_ID = uuid.UUID("46dce83f-a4f7-5e6e-8037-38f2e9bb356e")
EMPTY = RequestContext()


@pytest.fixture(autouse=True)
def no_context_leak():
    assert get_request_context() == EMPTY, "contexto vazou de outro teste"
    yield
    assert get_request_context() == EMPTY, "o teste vazou contexto"


@dataclasses.dataclass
class AsgiResponse:
    status: int | None = None
    headers: list = dataclasses.field(default_factory=list)
    body: bytes = b""
    chunks: list = dataclasses.field(default_factory=list)
    exc: BaseException | None = None

    def header_values(self, name: str) -> list[str]:
        name = name.lower()
        return [v for k, v in self.headers if k.lower() == name]

    def header(self, name: str):
        values = self.header_values(name)
        return values[0] if values else None

    def json(self):
        return json.loads(self.body)


async def call_asgi(
    app,
    method: str = "GET",
    path: str = "/",
    headers=(),
    body: bytes = b"",
    scope: dict | None = None,
) -> AsgiResponse:
    raw_headers = [(b"host", b"testserver")]
    raw_headers += [
        (k.lower().encode("latin-1"), v.encode("latin-1"))
        for k, v in headers
    ]
    full_scope = {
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
    if scope:
        full_scope.update(scope)

    delivered = False
    never = asyncio.Event()

    async def receive():
        nonlocal delivered
        if not delivered:
            delivered = True
            return {"type": "http.request", "body": body,
                    "more_body": False}
        await never.wait()
        return {"type": "http.disconnect"}

    response = AsgiResponse()

    async def send(message):
        if message["type"] == "http.response.start":
            response.status = message["status"]
            response.headers = [
                (k.decode("latin-1"), v.decode("latin-1"))
                for k, v in message.get("headers", [])
            ]
        elif message["type"] == "http.response.body":
            chunk = message.get("body", b"")
            response.chunks.append(chunk)
            response.body += chunk

    try:
        await asyncio.wait_for(app(full_scope, receive, send), timeout=15)
    except Exception as exc:
        response.exc = exc
    return response


def make_app(observed: list | None = None, *, status: int = 200,
             headers=None, body: bytes = b"{}"):

    async def app(scope, receive, send):
        if observed is not None:
            observed.append(
                {
                    "context": get_request_context(),
                    "state": dict(scope.get("state", {})),
                }
            )
        await send(
            {
                "type": "http.response.start",
                "status": status,
                "headers": headers or [(b"content-type",
                                        b"application/json")],
            }
        )
        await send({"type": "http.response.body", "body": body})

    return app


class LogCapture:
    def __init__(self, name: str) -> None:
        self.buffer = io.StringIO()
        self.handler = logging.StreamHandler(self.buffer)
        self.handler.setFormatter(JSONFormatter())
        self.logger = logging.getLogger(name)
        self._saved = (self.logger.level, self.logger.propagate)
        self.logger.addHandler(self.handler)
        self.logger.setLevel(logging.DEBUG)
        self.logger.propagate = False

    def close(self) -> None:
        self.logger.removeHandler(self.handler)
        self.logger.setLevel(self._saved[0])
        self.logger.propagate = self._saved[1]

    def lines(self) -> list[dict]:
        return [
            json.loads(line)
            for line in self.buffer.getvalue().splitlines()
            if line
        ]


@pytest.fixture
def capture_logs():
    created: list[LogCapture] = []

    def factory(name: str = "tests.s5.capture") -> LogCapture:
        cap = LogCapture(name)
        created.append(cap)
        return cap

    yield factory
    for cap in created:
        cap.close()


@pytest.fixture
def restore_root_logging():
    root = logging.getLogger()
    saved_handlers = root.handlers[:]
    saved_level = root.level
    root.handlers[:] = []
    try:
        yield root
    finally:
        for handler in root.handlers[:]:
            root.removeHandler(handler)
        root.handlers[:] = saved_handlers
        root.setLevel(saved_level)


def make_record(msg="mensagem", level=logging.INFO, name="tests.s5",
                args=(), created=None, **extra) -> logging.LogRecord:
    record = logging.LogRecord(name, level, __file__, 1, msg, args, None)
    if created is not None:
        record.created = created
    for key, value in extra.items():
        setattr(record, key, value)
    return record


def fmt(record: logging.LogRecord) -> dict:
    return json.loads(JSONFormatter().format(record))


def test_header_name_matches_contract():
    assert REQUEST_ID_HEADER == "X-Request-Id"


def test_default_context_has_no_identifiers():
    ctx = get_request_context()
    assert (ctx.request_id, ctx.reservation_id, ctx.event_id) == (
        None, None, None,
    )
    assert ctx == RequestContext()


def test_request_context_initializes_request_id_only():
    with request_context("req-1") as ctx:
        assert ctx == RequestContext(request_id="req-1")
        assert get_request_context() is ctx
        assert ctx.reservation_id is None and ctx.event_id is None


def test_bind_context_associates_event_and_reservation():
    with request_context("req-1"):
        bind_context(event_id=EVENT_ID, reservation_id=RESERVATION_ID)
        ctx = get_request_context()
    assert ctx == RequestContext(
        request_id="req-1",
        reservation_id="46dce83f-a4f7-5e6e-8037-38f2e9bb356e",
        event_id="e175663b-321a-45e2-8b32-fdbbc4271794",
    )


def test_bind_context_converts_uuid_to_canonical_string():
    with request_context("req-1"):
        bind_context(event_id=uuid.UUID(int=0xABCDEF))
        ctx = get_request_context()
    assert type(ctx.event_id) is str
    assert ctx.event_id == "00000000-0000-0000-0000-000000abcdef"

    with request_context("req-1"):
        bind_context(
            event_id=uuid.UUID("E175663B-321A-45E2-8B32-FDBBC4271794")
        )
        assert get_request_context().event_id == str(EVENT_ID)


def test_bind_context_accepts_strings_unchanged():
    with request_context("req-1"):
        bind_context(event_id="evento-qualquer", reservation_id="res-1")
        ctx = get_request_context()
    assert (ctx.event_id, ctx.reservation_id) == ("evento-qualquer", "res-1")


def test_bind_context_preserves_previously_bound_identifiers():
    with request_context("req-1"):
        bind_context(reservation_id=RESERVATION_ID)
        bind_context(event_id=EVENT_ID)
        ctx = get_request_context()
        assert ctx.reservation_id == str(RESERVATION_ID)
        assert ctx.event_id == str(EVENT_ID)
        assert ctx.request_id == "req-1"
        bind_context()
        bind_context(event_id=None, reservation_id=None)
        assert get_request_context() == ctx


def test_bind_context_can_replace_a_bound_identifier():
    with request_context("req-1"):
        bind_context(event_id="a")
        bind_context(event_id="b")
        assert get_request_context().event_id == "b"


def test_bind_context_arguments_are_keyword_only():
    with request_context("req-1"):
        with pytest.raises(TypeError):
            bind_context(EVENT_ID)


def test_request_context_object_is_immutable():
    ctx = RequestContext(request_id="r")
    for field in ("request_id", "reservation_id", "event_id"):
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(ctx, field, "x")
    with pytest.raises((AttributeError, TypeError)):
        ctx.outro = 1
    assert not hasattr(ctx, "outro")
    assert ctx == RequestContext(request_id="r")
    assert hash(ctx) == hash(RequestContext(request_id="r"))


def test_bind_does_not_mutate_the_previous_context_object():
    with request_context("req-1") as original:
        bind_context(event_id=EVENT_ID)
        assert original == RequestContext(request_id="req-1")
        assert get_request_context() is not original


def test_context_is_restored_after_normal_execution():
    with request_context("req-1"):
        bind_context(event_id=EVENT_ID)
    assert get_request_context() == EMPTY


def test_context_is_restored_after_exception():
    class Boom(Exception):
        pass

    with pytest.raises(Boom):
        with request_context("req-1"):
            bind_context(reservation_id=RESERVATION_ID)
            raise Boom
    assert get_request_context() == EMPTY


def test_context_manager_does_not_swallow_exceptions():
    marker = ValueError("original")
    with pytest.raises(ValueError) as info:
        with request_context("req-1"):
            raise marker
    assert info.value is marker


@pytest.mark.asyncio
async def test_context_is_restored_after_async_cancellation():
    started = asyncio.Event()
    never = asyncio.Event()
    after_exit: list[RequestContext] = []

    async def work():
        try:
            with request_context("req-cancel"):
                bind_context(event_id=EVENT_ID)
                started.set()
                await never.wait()
        finally:

            after_exit.append(get_request_context())

    task = asyncio.ensure_future(work())
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert after_exit == [EMPTY]
    assert get_request_context() == EMPTY


def test_nested_contexts_restore_the_outer_one():
    with request_context("outer"):
        bind_context(reservation_id="res-outer", event_id="ev-outer")
        outer = get_request_context()
        with request_context("inner"):

            assert get_request_context() == RequestContext(
                request_id="inner"
            )
            bind_context(event_id="ev-inner")
            assert get_request_context().event_id == "ev-inner"
        assert get_request_context() == outer
        with request_context("inner-2"):
            pass
        assert get_request_context() == outer
    assert get_request_context() == EMPTY


def test_nested_contexts_restore_in_order_even_with_inner_exception():
    with request_context("outer"):
        with pytest.raises(RuntimeError):
            with request_context("inner"):
                raise RuntimeError
        assert get_request_context() == RequestContext(request_id="outer")
    assert get_request_context() == EMPTY


@pytest.mark.asyncio
async def test_concurrent_tasks_are_isolated():
    n = 12
    barrier = asyncio.Barrier(n)
    results: dict[int, tuple] = {}

    async def request(i: int):
        with request_context(f"req-{i}"):
            bind_context(
                event_id=uuid.UUID(int=i),
                reservation_id=uuid.UUID(int=1000 + i),
            )
            await barrier.wait()
            first = get_request_context()
            await asyncio.sleep(0)
            second = get_request_context()
            results[i] = (first, second)

    await asyncio.gather(*(request(i) for i in range(n)))
    for i in range(n):
        expected = RequestContext(
            request_id=f"req-{i}",
            reservation_id=str(uuid.UUID(int=1000 + i)),
            event_id=str(uuid.UUID(int=i)),
        )
        assert results[i] == (expected, expected)
    assert get_request_context() == EMPTY


@pytest.mark.asyncio
async def test_identifiers_do_not_leak_between_sequential_requests():
    seen = []

    async def request(rid, bind):
        with request_context(rid):
            if bind:
                bind_context(event_id=EVENT_ID, reservation_id=RESERVATION_ID)
            seen.append(get_request_context())

    await request("a", True)
    await request("b", False)
    assert seen[1] == RequestContext(request_id="b")


@pytest.mark.asyncio
async def test_child_task_inherits_snapshot_but_cannot_change_parent():
    with request_context("parent"):
        async def child():
            seen = get_request_context()
            bind_context(event_id="criado-no-filho")
            return seen

        seen = await asyncio.ensure_future(child())
        assert seen.request_id == "parent"
        assert get_request_context().event_id is None


@pytest.mark.asyncio
async def test_framework_limitation_thread_offload_does_not_propagate_binds():
    with request_context("req-thread"):
        seen_in_thread = await asyncio.to_thread(get_request_context)
        assert seen_in_thread.request_id == "req-thread"

        await asyncio.to_thread(bind_context, event_id=EVENT_ID)
        assert get_request_context().event_id is None


def test_bind_outside_request_context_has_no_automatic_reset():
    ambient = contextvars.copy_context()

    def run():
        bind_context(event_id=EVENT_ID)
        return get_request_context()

    assert ambient.run(run) == RequestContext(event_id=str(EVENT_ID))
    assert get_request_context() == EMPTY


def test_context_module_has_no_other_mutable_global_state():
    mutable = [
        name
        for name, value in vars(context_module).items()
        if not name.startswith("__")
        and isinstance(value, (list, dict, set, bytearray))
    ]
    assert mutable == []


def test_resolve_request_id_preserves_incoming_value():
    assert resolve_request_id("meu-id") == "meu-id"
    assert resolve_request_id(" ") == " "
    assert resolve_request_id("x" * 300) == "x" * 300


@pytest.mark.parametrize("missing", [None, ""])
def test_resolve_request_id_generates_uuid4_when_missing(missing):
    generated = resolve_request_id(missing)
    parsed = uuid.UUID(generated)
    assert parsed.version == 4
    assert generated == str(parsed)


def test_resolve_request_id_generates_distinct_values():
    values = {resolve_request_id(None) for _ in range(200)}
    assert len(values) == 200


def test_output_is_one_valid_json_object_per_line(capture_logs):
    cap = capture_logs()
    cap.logger.info("primeira")
    cap.logger.warning("segunda\ncom quebra e \"aspas\"")
    raw = cap.buffer.getvalue()
    assert raw.count("\n") == 2
    lines = cap.lines()
    assert [line["message"] for line in lines] == [
        "primeira", 'segunda\ncom quebra e "aspas"',
    ]
    assert all(isinstance(line, dict) for line in lines)


def test_payload_has_exact_contract_keys():
    payload = fmt(make_record())
    assert set(payload) == {
        "timestamp", "level", "logger", "message",
        "request_id", "reservation_id", "event_id",
    }


def test_level_logger_and_message_fields():
    for level, name in ((logging.DEBUG, "DEBUG"), (logging.INFO, "INFO"),
                        (logging.WARNING, "WARNING"),
                        (logging.ERROR, "ERROR"),
                        (logging.CRITICAL, "CRITICAL")):
        payload = fmt(make_record(level=level, name="a.b.c"))
        assert payload["level"] == name
        assert payload["logger"] == "a.b.c"
        assert payload["message"] == "mensagem"


def test_message_arguments_are_interpolated():
    payload = fmt(make_record("valor=%s qtd=%d", args=("x", 3)))
    assert payload["message"] == "valor=x qtd=3"


def test_non_ascii_message_is_escaped_and_round_trips():
    record = make_record("ingresso São Paulo ✓")
    line = JSONFormatter().format(record)
    assert line.isascii()
    assert json.loads(line)["message"] == "ingresso São Paulo ✓"


def test_compact_separators():
    line = JSONFormatter().format(make_record())
    assert ", " not in line.split('"message"')[0]
    assert '": ' not in line


@pytest.mark.parametrize(
    "created,expected",
    [
        (1_700_000_000.0, "2023-11-14T22:13:20.000Z"),
        (1_700_000_000.123456, "2023-11-14T22:13:20.123Z"),
        (1_700_000_000.9999, "2023-11-14T22:13:20.999Z"),
        (0.0, "1970-01-01T00:00:00.000Z"),
    ],
)
def test_timestamp_is_utc_iso8601_with_milliseconds(created, expected):
    assert fmt(make_record(created=created))["timestamp"] == expected


def test_timestamp_is_independent_of_local_timezone():
    previous = os.environ.get("TZ")
    try:
        os.environ["TZ"] = "JST-9"
        time.tzset()
        assert time.localtime(0).tm_hour == 9
        assert fmt(make_record(created=1_700_000_000.0))["timestamp"] == (
            "2023-11-14T22:13:20.000Z"
        )
    finally:
        if previous is None:
            os.environ.pop("TZ", None)
        else:
            os.environ["TZ"] = previous
        time.tzset()


def test_timestamp_of_a_live_record_is_parseable_and_recent(capture_logs):
    cap = capture_logs()
    before = datetime.now(timezone.utc)
    cap.logger.info("agora")
    after = datetime.now(timezone.utc)
    stamp = cap.lines()[0]["timestamp"]
    parsed = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    assert parsed.tzinfo is not None and parsed.utcoffset().total_seconds() == 0

    assert before.timestamp() - 0.002 <= parsed.timestamp() <= after.timestamp()


def test_identifiers_are_null_when_unavailable():
    payload = fmt(make_record())
    assert payload["request_id"] is None
    assert payload["reservation_id"] is None
    assert payload["event_id"] is None


def test_identifiers_come_from_current_context():
    with request_context("req-9"):
        bind_context(event_id=EVENT_ID, reservation_id=RESERVATION_ID)
        payload = fmt(make_record())
    assert payload["request_id"] == "req-9"
    assert payload["event_id"] == str(EVENT_ID)
    assert payload["reservation_id"] == str(RESERVATION_ID)


def test_partial_context_yields_nulls_only_for_missing_ids():
    with request_context("req-9"):
        bind_context(event_id=EVENT_ID)
        payload = fmt(make_record())
    assert payload["request_id"] == "req-9"
    assert payload["event_id"] == str(EVENT_ID)
    assert payload["reservation_id"] is None


def test_explicit_record_identifiers_take_precedence_over_context():
    with request_context("ctx-req"):
        bind_context(event_id="ctx-event", reservation_id="ctx-res")
        payload = fmt(
            make_record(request_id="rec-req", event_id="rec-event",
                        reservation_id="rec-res")
        )
    assert payload["request_id"] == "rec-req"
    assert payload["event_id"] == "rec-event"
    assert payload["reservation_id"] == "rec-res"


def test_explicit_identifiers_override_each_one_independently():
    with request_context("ctx-req"):
        bind_context(event_id="ctx-event")
        payload = fmt(make_record(request_id="rec-req"))
    assert payload["request_id"] == "rec-req"
    assert payload["event_id"] == "ctx-event"


def test_explicit_none_overrides_context_value():
    with request_context("ctx-req"):
        payload = fmt(make_record(request_id=None))
    assert payload["request_id"] is None


def test_formatter_reads_context_at_format_time_not_import_time(
    capture_logs,
):
    cap = capture_logs()
    cap.logger.info("fora")
    with request_context("req-A"):
        cap.logger.info("dentro")
    cap.logger.info("fora de novo")
    ids = [line["request_id"] for line in cap.lines()]
    assert ids == [None, "req-A", None]


def test_exception_type_is_supported():
    payload = fmt(make_record(exception_type="RuntimeError"))
    assert payload["exception_type"] == "RuntimeError"


def test_exception_type_is_absent_when_not_provided_or_none():
    assert "exception_type" not in fmt(make_record())
    assert "exception_type" not in fmt(make_record(exception_type=None))


def test_extra_attributes_are_not_serialized_indiscriminately(capture_logs):
    cap = capture_logs()
    cap.logger.info(
        "pagamento",
        extra={
            "password": "senha-secreta",
            "card_number": "4111111111111111",
            "token": "abc.def.ghi",
            "idempotency_key": "chave-privada-1",
            "outro": {"x": 1},
        },
    )
    raw = cap.buffer.getvalue()
    for secret in ("senha-secreta", "4111111111111111", "abc.def.ghi",
                   "chave-privada-1"):
        assert secret not in raw
    line = cap.lines()[0]
    assert set(line) == {
        "timestamp", "level", "logger", "message",
        "request_id", "reservation_id", "event_id",
    }


def test_traceback_and_exception_message_are_not_included(capture_logs):
    cap = capture_logs()
    secret = "SEGREDO-NA-MENSAGEM-DA-EXCECAO"
    try:
        raise RuntimeError(secret)
    except RuntimeError:
        cap.logger.error("falha", exc_info=True)
        cap.logger.exception("falha 2")
        cap.logger.error("falha 3", stack_info=True)
    raw = cap.buffer.getvalue()
    assert secret not in raw
    assert "Traceback" not in raw
    assert "RuntimeError" not in raw
    assert all(
        set(line) == {"timestamp", "level", "logger", "message",
                      "request_id", "reservation_id", "event_id"}
        for line in cap.lines()
    )
    assert len(cap.lines()) == 3


def test_exception_type_is_the_only_exception_information(capture_logs):
    cap = capture_logs()
    try:
        raise KeyError("segredo")
    except KeyError as exc:
        cap.logger.error(
            "falha", exc_info=True,
            extra={"exception_type": type(exc).__name__},
        )
    line = cap.lines()[0]
    assert line["exception_type"] == "KeyError"
    assert "segredo" not in cap.buffer.getvalue()


@pytest.mark.parametrize("field", ["request_id", "event_id", "reservation_id"])
def test_uuid_identifier_is_serialized_as_string(field):
    payload = fmt(make_record(**{field: EVENT_ID}))
    assert payload[field] == str(EVENT_ID)


def test_uuid_identifier_preserves_log_records(capture_logs):
    cap = capture_logs()
    cap.logger.info("com uuid", extra={"event_id": EVENT_ID})
    cap.logger.info("com str", extra={"event_id": str(EVENT_ID)})
    lines = cap.lines()
    assert [line["message"] for line in lines] == ["com uuid", "com str"]
    assert all(line["event_id"] == str(EVENT_ID) for line in lines)


def test_configure_logging_defaults_to_info(restore_root_logging):
    configure_logging()
    assert restore_root_logging.level == logging.INFO


@pytest.mark.parametrize(
    "level,expected",
    [(logging.DEBUG, logging.DEBUG), (logging.WARNING, logging.WARNING),
     ("DEBUG", logging.DEBUG), ("ERROR", logging.ERROR)],
)
def test_configure_logging_sets_level(restore_root_logging, level, expected):
    configure_logging(level)
    assert restore_root_logging.level == expected


def test_configure_logging_rejects_unknown_level(restore_root_logging):
    with pytest.raises(ValueError):
        configure_logging("NAO_EXISTE")


def test_configure_logging_installs_one_json_stdout_handler(
    restore_root_logging, capsys
):
    configure_logging()
    handlers = restore_root_logging.handlers
    assert len(handlers) == 1
    assert isinstance(handlers[0].formatter, JSONFormatter)
    logging.getLogger("tests.s5.stdout").info("olá")
    out, err = capsys.readouterr()
    assert err == ""
    payload = json.loads(out)
    assert payload["message"] == "olá" and payload["level"] == "INFO"


def test_repeated_configure_logging_does_not_duplicate_handlers(
    restore_root_logging, capsys
):
    for _ in range(5):
        configure_logging()
    assert len(restore_root_logging.handlers) == 1
    logging.getLogger("tests.s5.dup").info("uma vez")
    out, _ = capsys.readouterr()
    assert len(out.strip().splitlines()) == 1


def test_configure_logging_replaces_preexisting_handlers(
    restore_root_logging,
):
    stale = logging.NullHandler()
    restore_root_logging.addHandler(stale)
    configure_logging()
    assert stale not in restore_root_logging.handlers
    assert len(restore_root_logging.handlers) == 1


def test_configured_logger_filters_below_level(restore_root_logging, capsys):
    configure_logging("WARNING")
    log = logging.getLogger("tests.s5.level")
    log.info("ignorado")
    log.warning("emitido")
    out, _ = capsys.readouterr()
    assert [json.loads(l)["message"] for l in out.splitlines()] == ["emitido"]


def test_configured_logging_includes_request_context(
    restore_root_logging, capsys
):
    configure_logging()
    with request_context("req-end2end"):
        bind_context(event_id=EVENT_ID, reservation_id=RESERVATION_ID)
        logging.getLogger("tests.s5.e2e").info("com contexto")
    payload = json.loads(capsys.readouterr().out)
    assert payload["request_id"] == "req-end2end"
    assert payload["event_id"] == str(EVENT_ID)
    assert payload["reservation_id"] == str(RESERVATION_ID)


def test_logging_state_is_restored_by_the_fixture():


    root = logging.getLogger()
    assert not any(
        isinstance(h.formatter, JSONFormatter) for h in root.handlers
    )


@pytest.mark.asyncio
async def test_incoming_request_id_is_propagated_to_context_state_and_header():
    observed: list = []
    app = RequestContextMiddleware(make_app(observed))
    response = await call_asgi(app, headers=[("X-Request-Id", "cliente-123")])
    assert response.status == 200
    assert response.header_values("X-Request-Id") == ["cliente-123"]
    assert observed[0]["context"] == RequestContext(request_id="cliente-123")
    assert observed[0]["state"] == {"request_id": "cliente-123"}


@pytest.mark.asyncio
async def test_request_id_header_name_is_case_insensitive():
    observed: list = []
    app = RequestContextMiddleware(make_app(observed))
    for name in ("x-request-id", "X-REQUEST-ID", "X-Request-Id"):
        await call_asgi(app, headers=[(name, f"id-{name}")])
    assert [o["context"].request_id for o in observed] == [
        "id-x-request-id", "id-X-REQUEST-ID", "id-X-Request-Id",
    ]


@pytest.mark.asyncio
async def test_uuid4_is_generated_when_header_is_absent():
    observed: list = []
    app = RequestContextMiddleware(make_app(observed))
    response = await call_asgi(app)
    generated = response.header("X-Request-Id")
    assert uuid.UUID(generated).version == 4
    assert observed[0]["context"].request_id == generated
    assert observed[0]["state"]["request_id"] == generated


@pytest.mark.asyncio
async def test_empty_header_is_treated_as_missing():
    observed: list = []
    app = RequestContextMiddleware(make_app(observed))
    response = await call_asgi(app, headers=[("X-Request-Id", "")])
    generated = response.header("X-Request-Id")
    assert generated and uuid.UUID(generated).version == 4
    assert observed[0]["context"].request_id == generated


@pytest.mark.asyncio
async def test_whitespace_only_header_is_preserved_today():
    app = RequestContextMiddleware(make_app())
    response = await call_asgi(app, headers=[("X-Request-Id", "   ")])
    assert response.header("X-Request-Id") == "   "


@pytest.mark.asyncio
async def test_long_and_unusual_incoming_ids_are_echoed_unvalidated():
    app = RequestContextMiddleware(make_app())
    for value in ("x" * 512, "id com espaços/e-símbolos:#%&", "ÿ-latin1"):
        response = await call_asgi(app, headers=[("X-Request-Id", value)])
        assert response.header("X-Request-Id") == value


@pytest.mark.asyncio
async def test_first_value_is_used_when_header_is_repeated():
    observed: list = []
    app = RequestContextMiddleware(make_app(observed))
    response = await call_asgi(
        app, headers=[("X-Request-Id", "primeiro"), ("X-Request-Id", "segundo")]
    )
    assert response.header_values("X-Request-Id") == ["primeiro"]
    assert observed[0]["context"].request_id == "primeiro"


@pytest.mark.asyncio
async def test_response_header_is_unique_and_overrides_the_inner_one():
    inner = make_app(
        headers=[(b"content-type", b"application/json"),
                 (b"x-request-id", b"id-do-app-interno")]
    )
    app = RequestContextMiddleware(inner)
    response = await call_asgi(app, headers=[("X-Request-Id", "id-externo")])
    assert response.header_values("X-Request-Id") == ["id-externo"]


@pytest.mark.asyncio
async def test_success_response_is_otherwise_unchanged():
    inner = make_app(
        status=201,
        headers=[(b"content-type", b"text/plain"), (b"x-outro", b"1")],
        body=b"conteudo",
    )
    response = await call_asgi(RequestContextMiddleware(inner))
    assert response.status == 201
    assert response.body == b"conteudo"
    assert response.header("content-type") == "text/plain"
    assert response.header("x-outro") == "1"
    assert response.header("X-Request-Id") is not None


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [200, 204, 404, 409, 422, 500, 503])
async def test_header_is_present_on_any_status_from_the_inner_app(status):
    app = RequestContextMiddleware(make_app(status=status))
    response = await call_asgi(app, headers=[("X-Request-Id", "abc")])
    assert response.status == status
    assert response.header_values("X-Request-Id") == ["abc"]


@pytest.mark.asyncio
async def test_request_body_and_receive_are_forwarded_untouched():
    received = []

    async def inner(scope, receive, send):
        message = await receive()
        received.append(message)
        await send({"type": "http.response.start", "status": 200,
                    "headers": []})
        await send({"type": "http.response.body", "body": message["body"]})

    response = await call_asgi(
        RequestContextMiddleware(inner), method="POST", body=b'{"a":1}'
    )
    assert response.body == b'{"a":1}'
    assert received[0]["body"] == b'{"a":1}'


@pytest.mark.asyncio
async def test_existing_scope_state_is_preserved_and_extended():
    observed: list = []
    app = RequestContextMiddleware(make_app(observed))
    await call_asgi(app, scope={"state": {"db": "pool"}},
                    headers=[("X-Request-Id", "r")])
    assert observed[0]["state"] == {"db": "pool", "request_id": "r"}


@pytest.mark.asyncio
async def test_context_is_restored_after_a_successful_request():
    app = RequestContextMiddleware(make_app())
    await call_asgi(app, headers=[("X-Request-Id", "r")])
    assert get_request_context() == EMPTY


@pytest.mark.asyncio
async def test_context_is_restored_after_inner_exception_and_error_propagates():
    seen_inside = []
    boom = RuntimeError("falha interna")

    async def inner(scope, receive, send):
        seen_inside.append(get_request_context())
        bind_context(event_id=EVENT_ID)
        raise boom

    response = await call_asgi(
        RequestContextMiddleware(inner), headers=[("X-Request-Id", "rx")]
    )
    assert response.exc is boom
    assert seen_inside == [RequestContext(request_id="rx")]
    assert get_request_context() == EMPTY


@pytest.mark.asyncio
async def test_context_is_restored_after_cancellation_of_the_request():
    started = asyncio.Event()
    never = asyncio.Event()
    after: list[RequestContext] = []

    async def inner(scope, receive, send):
        started.set()
        await never.wait()

    async def run():
        try:
            await call_asgi(RequestContextMiddleware(inner),
                            headers=[("X-Request-Id", "cancel-me")])
        finally:
            after.append(get_request_context())

    task = asyncio.ensure_future(run())
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert after == [EMPTY]


@pytest.mark.asyncio
async def test_context_remains_active_during_streaming_response():
    contexts = []

    async def inner(scope, receive, send):
        await send({"type": "http.response.start", "status": 200,
                    "headers": [(b"content-type", b"text/plain")]})
        for i in range(3):
            contexts.append(get_request_context().request_id)
            await send({"type": "http.response.body",
                        "body": f"parte{i}".encode(), "more_body": i < 2})
            await asyncio.sleep(0)

    response = await call_asgi(
        RequestContextMiddleware(inner), headers=[("X-Request-Id", "stream-1")]
    )
    assert contexts == ["stream-1"] * 3
    assert response.chunks == [b"parte0", b"parte1", b"parte2"]
    assert response.header_values("X-Request-Id") == ["stream-1"]
    assert get_request_context() == EMPTY


@pytest.mark.asyncio
async def test_request_id_header_is_added_only_to_response_start():
    messages = []

    async def inner(scope, receive, send):
        await send({"type": "http.response.start", "status": 200,
                    "headers": []})
        await send({"type": "http.response.body", "body": b"a",
                    "more_body": True})
        await send({"type": "http.response.body", "body": b"b"})

    async def spy_send(message):
        messages.append(message)

    async def receive():
        return {"type": "http.request", "body": b"", "more_body": False}

    scope = {"type": "http", "headers": [(b"x-request-id", b"rid")]}
    await RequestContextMiddleware(inner)(scope, receive, spy_send)
    assert [m["type"] for m in messages] == [
        "http.response.start", "http.response.body", "http.response.body",
    ]
    assert (b"x-request-id", b"rid") in messages[0]["headers"]
    assert "headers" not in messages[1] and "headers" not in messages[2]


@pytest.mark.asyncio
@pytest.mark.parametrize("scope_type", ["websocket", "lifespan"])
async def test_non_http_scopes_are_forwarded_without_context(scope_type):
    seen = {}

    async def inner(scope, receive, send):
        seen["scope"] = scope
        seen["context"] = get_request_context()
        seen["message"] = await receive()
        await send({"type": f"{scope_type}.accept"})

    sent = []

    async def receive():
        return {"type": f"{scope_type}.connect"}

    async def send(message):
        sent.append(message)

    scope = {"type": scope_type, "headers": [(b"x-request-id", b"ignorado")]}
    snapshot = dict(scope)
    await RequestContextMiddleware(inner)(scope, receive, send)

    assert seen["scope"] is scope
    assert scope == snapshot
    assert seen["context"] == EMPTY
    assert seen["message"] == {"type": f"{scope_type}.connect"}
    assert sent == [{"type": f"{scope_type}.accept"}]


@pytest.mark.asyncio
async def test_non_http_inner_exception_propagates_unchanged():
    error = RuntimeError("ws")

    async def inner(scope, receive, send):
        raise error

    with pytest.raises(RuntimeError) as info:
        await RequestContextMiddleware(inner)({"type": "websocket"}, None, None)
    assert info.value is error


@pytest.mark.asyncio
async def test_concurrent_requests_with_distinct_ids_are_isolated():
    n = 10
    barrier = asyncio.Barrier(n)
    seen: dict[str, list] = {}

    async def inner(scope, receive, send):
        rid = get_request_context().request_id
        await barrier.wait()
        seen[rid] = [get_request_context().request_id,
                     scope["state"]["request_id"]]
        await send({"type": "http.response.start", "status": 200,
                    "headers": []})
        await send({"type": "http.response.body",
                    "body": rid.encode()})

    app = RequestContextMiddleware(inner)
    responses = await asyncio.gather(
        *(call_asgi(app, headers=[("X-Request-Id", f"cli-{i}")])
          for i in range(n))
    )
    for i, response in enumerate(responses):
        assert response.header_values("X-Request-Id") == [f"cli-{i}"]
        assert response.body == f"cli-{i}".encode()
        assert seen[f"cli-{i}"] == [f"cli-{i}", f"cli-{i}"]
    assert get_request_context() == EMPTY


@pytest.mark.asyncio
async def test_concurrent_requests_without_ids_get_distinct_consistent_ids():
    n = 10
    barrier = asyncio.Barrier(n)

    async def inner(scope, receive, send):
        await barrier.wait()
        rid = get_request_context().request_id
        await send({"type": "http.response.start", "status": 200,
                    "headers": []})
        await send({"type": "http.response.body", "body": rid.encode()})

    app = RequestContextMiddleware(inner)
    responses = await asyncio.gather(*(call_asgi(app) for _ in range(n)))
    ids = [r.header("X-Request-Id") for r in responses]
    assert len(set(ids)) == n
    for response, rid in zip(responses, ids):
        assert response.body == rid.encode()
        assert uuid.UUID(rid).version == 4


@pytest.mark.asyncio
async def test_business_identifiers_are_isolated_between_concurrent_requests():
    n = 8
    barrier = asyncio.Barrier(n)
    seen: dict[str, RequestContext] = {}

    async def inner(scope, receive, send):
        number = int(dict(scope["headers"])[b"x-number"])
        bind_context(event_id=uuid.UUID(int=number),
                     reservation_id=uuid.UUID(int=100 + number))
        await barrier.wait()
        await asyncio.sleep(0)
        seen[get_request_context().request_id] = get_request_context()
        await send({"type": "http.response.start", "status": 200,
                    "headers": []})
        await send({"type": "http.response.body", "body": b""})

    app = RequestContextMiddleware(inner)
    await asyncio.gather(
        *(call_asgi(app, headers=[("X-Request-Id", f"r{i}"),
                                  ("X-Number", str(i))])
          for i in range(n))
    )
    for i in range(n):
        assert seen[f"r{i}"] == RequestContext(
            request_id=f"r{i}",
            event_id=str(uuid.UUID(int=i)),
            reservation_id=str(uuid.UUID(int=100 + i)),
        )


@pytest.mark.asyncio
async def test_business_identifiers_do_not_leak_to_the_next_request():
    observed: list = []
    binding = {"on": True}

    async def inner(scope, receive, send):
        if binding["on"]:
            bind_context(event_id=EVENT_ID, reservation_id=RESERVATION_ID)
        observed.append(get_request_context())
        await send({"type": "http.response.start", "status": 200,
                    "headers": []})
        await send({"type": "http.response.body", "body": b""})

    app = RequestContextMiddleware(inner)
    await call_asgi(app, headers=[("X-Request-Id", "primeira")])
    binding["on"] = False
    await call_asgi(app, headers=[("X-Request-Id", "segunda")])
    assert observed[0].event_id == str(EVENT_ID)
    assert observed[1] == RequestContext(request_id="segunda")


@pytest.mark.asyncio
async def test_logs_emitted_inside_a_request_carry_the_identifiers(
    capture_logs,
):
    cap = capture_logs()

    async def inner(scope, receive, send):
        cap.logger.info("início")
        bind_context(event_id=EVENT_ID, reservation_id=RESERVATION_ID)
        cap.logger.info("depois do bind")
        await send({"type": "http.response.start", "status": 200,
                    "headers": []})
        await send({"type": "http.response.body", "body": b""})

    await call_asgi(RequestContextMiddleware(inner),
                    headers=[("X-Request-Id", "log-req")])
    cap.logger.info("fora")
    first, second, outside = cap.lines()
    assert (first["request_id"], first["event_id"],
            first["reservation_id"]) == ("log-req", None, None)
    assert (second["request_id"], second["event_id"],
            second["reservation_id"]) == (
        "log-req", str(EVENT_ID), str(RESERVATION_ID))
    assert (outside["request_id"], outside["event_id"]) == (None, None)


@pytest.mark.asyncio
async def test_concurrent_logs_never_mix_request_ids(capture_logs):
    cap = capture_logs()
    n = 8
    barrier = asyncio.Barrier(n)

    async def inner(scope, receive, send):
        await barrier.wait()
        cap.logger.info("concorrente")
        await send({"type": "http.response.start", "status": 200,
                    "headers": []})
        await send({"type": "http.response.body", "body": b""})

    app = RequestContextMiddleware(inner)
    await asyncio.gather(
        *(call_asgi(app, headers=[("X-Request-Id", f"c{i}")])
          for i in range(n))
    )
    assert sorted(line["request_id"] for line in cap.lines()) == sorted(
        f"c{i}" for i in range(n)
    )
