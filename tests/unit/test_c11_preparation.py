from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from tests import scenario_c_preparation as preparation
from tests.scenario_c_stack import CStack


TESTS_ROOT = Path(preparation.__file__).resolve().parent


@pytest.mark.parametrize(
    "category,expected",
    [
        ("functional", True),
        ("concurrency", True),
        ("resilience", False),
        ("integration", False),
        ("experiment", False),
        ("unit", False),
    ],
)
def test_fast_preparation_allowed_categories(category, expected):
    path = TESTS_ROOT / category / "test_example.py"

    assert preparation.allows_fast_preparation(path) is expected


@pytest.mark.parametrize(
    "category",
    ["functional", "concurrency", "resilience"],
)
def test_resilience_marker_disables_fast_preparation(category):
    path = TESTS_ROOT / category / "test_example.py"

    assert preparation.allows_fast_preparation(
        path,
        resilience=True,
    ) is False


def test_external_path_disables_fast_preparation():
    path = TESTS_ROOT.parent / "functional" / "test_external.py"

    assert preparation.allows_fast_preparation(path) is False


class DrainReached(Exception):
    pass


@pytest.mark.parametrize("explicit_false", [False, True])
def test_full_drain_required(monkeypatch, explicit_false):
    env = Mock()
    broker = Mock()
    operation = Mock()

    broker.drain_and_purge.side_effect = DrainReached

    stack = SimpleNamespace(
        project="isolated-test",
        env=env,
        broker=broker,
        quiescent_identity={"previous": "identity"},
    )

    skip = Mock(return_value=True)

    monkeypatch.setattr(
        preparation,
        "require_isolated_target",
        Mock(),
    )

    monkeypatch.setattr(
        preparation,
        "exclusive",
        lambda project: nullcontext(operation),
    )

    monkeypatch.setattr(
        preparation,
        "can_skip_broker_drain",
        skip,
    )

    kwargs = {"seeded": False}

    if explicit_false:
        kwargs["allow_fast_path"] = False

    with pytest.raises(DrainReached):
        preparation.prepare_environment(stack, **kwargs)

    skip.assert_not_called()
    broker.drain_and_purge.assert_called_once()
    env.stop_after_failure.assert_called_once()
    operation.finish.assert_not_called()

    assert stack.quiescent_identity is None


def test_failed_identity_check_consumes_authorization(monkeypatch):
    stack = SimpleNamespace(
        quiescent_identity={"previous": "identity"},
    )

    monkeypatch.setattr(
        preparation,
        "require_isolated_target",
        Mock(side_effect=RuntimeError("wrong identity")),
    )

    with pytest.raises(RuntimeError, match="wrong identity"):
        preparation.prepare_environment(stack, seeded=False)

    assert stack.quiescent_identity is None


def test_profile_change_invalidates_authorization():
    env = Mock()
    env.check_identity.side_effect = RuntimeError("wrong identity")

    stack = SimpleNamespace(
        env=env,
        profile={"ttl_seconds": 60},
        quiescent_identity={"previous": "identity"},
    )

    with pytest.raises(RuntimeError, match="wrong identity"):
        CStack.configure_profile(
            stack,
            {"ttl_seconds": 5},
        )

    assert stack.quiescent_identity is None


def test_stack_preparation_defaults_to_full_drain(monkeypatch):
    stack = SimpleNamespace()

    prepare = Mock()

    monkeypatch.setattr(
        preparation,
        "prepare_environment",
        prepare,
    )

    CStack.prepare(stack, seeded=True)

    prepare.assert_called_once_with(
        stack,
        seeded=True,
        allow_fast_path=False,
    )



@pytest.mark.parametrize(
    "existing,mismatch",
    [
        (0, False),
        (1, False),
        (0, True),
    ],
)
def test_seed_transaction_guards(
    monkeypatch,
    existing,
    mismatch,
):
    from decimal import Decimal
    from uuid import UUID
    from ops.scenario_c.operational_lock import OperationalError

    event_id = UUID("11111111-1111-4111-8111-111111111111")

    manifest = [{
        "id": str(event_id),
        "capacity": 20,
        "price": "20.00",
    }]

    expected = [(
        event_id,
        "Event 0",
        "Experimental event 0",
        preparation.EVENT_TIMESTAMP,
        20,
        20,
        Decimal("20.00"),
        preparation.EVENT_TIMESTAMP,
    )]

    env = Mock()
    conn = Mock()
    cursor = Mock()

    env.database.return_value = nullcontext(conn)
    conn.transaction.return_value = nullcontext()
    conn.cursor.return_value = nullcontext(cursor)

    cursor.fetchone.return_value = (existing,)
    cursor.fetchall.return_value = (
        [] if mismatch else expected
    )

    initialize = AsyncMock()
    verify_sql = Mock()

    monkeypatch.setattr(
        preparation,
        "check_empty_sql",
        Mock(),
    )

    monkeypatch.setattr(
        preparation,
        "initialize_redis_events",
        initialize,
    )

    monkeypatch.setattr(
        preparation,
        "check_seed_sql",
        verify_sql,
    )

    if existing or mismatch:
        message = (
            "Events table is not empty"
            if existing
            else "SQL seed validation failed"
        )

        with pytest.raises(
            OperationalError,
            match=message,
        ):
            preparation.seed_stopped_environment(
                env, manifest
            )

        initialize.assert_not_awaited()
        verify_sql.assert_not_called()

        if existing:
            cursor.executemany.assert_not_called()

    else:
        rows = preparation.seed_stopped_environment(
            env, manifest
        )

        assert rows == expected

        cursor.executemany.assert_called_once_with(
            preparation.INSERT_EVENT_SQL,
            expected,
        )

        initialize.assert_awaited_once_with(
            "C", manifest
        )

        verify_sql.assert_called_once_with(
            env, expected
        )

        env.check_identity.assert_called_once()

    statements = [
        args.args[0]
        for args in cursor.execute.call_args_list
    ]

    assert any(
        statement.startswith("LOCK TABLE")
        and "SHARE ROW EXCLUSIVE MODE" in statement
        for statement in statements
    )

    assert (
        "SELECT count(*) FROM public.events"
        in statements
    )

    conn.transaction.assert_called_once()


def test_empty_seed_does_not_initialize_redis(monkeypatch):
    env = Mock()
    initialize = AsyncMock()
    verify_sql = Mock()

    monkeypatch.setattr(
        preparation,
        "check_empty_sql",
        Mock(),
    )

    monkeypatch.setattr(
        preparation,
        "initialize_redis_events",
        initialize,
    )

    monkeypatch.setattr(
        preparation,
        "check_seed_sql",
        verify_sql,
    )

    assert preparation.seed_stopped_environment(
        env, []
    ) == []

    env.database.assert_not_called()
    initialize.assert_not_awaited()
    verify_sql.assert_called_once_with(env, [])


def test_combined_preparation_order(monkeypatch):
    trace = []

    env = Mock()
    broker = Mock()
    operation = Mock()

    stack = SimpleNamespace(
        project="isolated-test",
        env=env,
        broker=broker,
        quiescent_identity=None,
    )

    env.preflight.side_effect = (
        lambda _: trace.append("preflight")
    )

    env.stop.side_effect = (
        lambda: trace.append("stop")
    )

    env.start.side_effect = (
        lambda _: trace.append("start")
    )

    broker.drain_and_purge.side_effect = (
        lambda: trace.append("drain")
    )

    env.exec.side_effect = ["OK", "0"]
    broker.empty.return_value = True

    operation.finish.side_effect = (
        lambda: trace.append("finish")
    )

    monkeypatch.setattr(
        preparation,
        "require_isolated_target",
        Mock(),
    )

    monkeypatch.setattr(
        preparation,
        "exclusive",
        lambda _: nullcontext(operation),
    )

    monkeypatch.setattr(
        preparation,
        "reset_sql",
        lambda _: trace.append("reset"),
    )

    def seed(_, manifest):
        trace.append("seed")
        return []

    monkeypatch.setattr(
        preparation,
        "seed_stopped_environment",
        seed,
    )

    monkeypatch.setattr(
        preparation,
        "check_seed_sql",
        Mock(),
    )

    assert preparation.prepare_environment(
        stack, seeded=False
    ) == []

    assert trace == [
        "preflight",
        "stop",
        "preflight",
        "drain",
        "reset",
        "preflight",
        "seed",
        "preflight",
        "start",
        "finish",
    ]


def test_intermediate_preflight_failure(monkeypatch):
    env = Mock()
    broker = Mock()
    operation = Mock()

    stack = SimpleNamespace(
        project="isolated-test",
        env=env,
        broker=broker,
        quiescent_identity=None,
    )

    env.preflight.side_effect = [
        None,
        RuntimeError("preflight failed"),
    ]

    reset = Mock()

    monkeypatch.setattr(
        preparation,
        "require_isolated_target",
        Mock(),
    )

    monkeypatch.setattr(
        preparation,
        "exclusive",
        lambda _: nullcontext(operation),
    )

    monkeypatch.setattr(
        preparation,
        "reset_sql",
        reset,
    )

    with pytest.raises(
        RuntimeError,
        match="preflight failed",
    ):
        preparation.prepare_environment(
            stack, seeded=False
        )

    broker.drain_and_purge.assert_not_called()
    reset.assert_not_called()
    env.start.assert_not_called()
    operation.finish.assert_not_called()
    env.stop_after_failure.assert_called_once()
