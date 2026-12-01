from unittest.mock import patch

import pytest

from ops.reset_environment import (
    RESET_SQL,
    check_redis,
    reset_redis,
    reset_environment,
    main,
)


COMPOSE = ["docker", "compose", "-f", "compose.yml"]


def test_redis_ping_success():
    with patch(
        "ops.reset_environment.redis_command",
        return_value="PONG",
    ) as command:
        check_redis(COMPOSE)

        command.assert_called_once_with(
            COMPOSE, "PING"
        )


@pytest.mark.parametrize(
    "response",
    ["", "ERR", "OK", "LOADING"],
)
def test_redis_ping_invalid(response):
    with patch(
        "ops.reset_environment.redis_command",
        return_value=response,
    ):
        with pytest.raises(RuntimeError):
            check_redis(COMPOSE)


def test_redis_reset_success():
    with patch(
        "ops.reset_environment.redis_command",
        side_effect=["OK", "0"],
    ) as command:
        reset_redis(COMPOSE)

        assert command.call_count == 2

        assert command.call_args_list[0].args == (
            COMPOSE, "FLUSHDB", "SYNC"
        )

        assert command.call_args_list[1].args == (
            COMPOSE, "DBSIZE"
        )


@pytest.mark.parametrize(
    "response",
    ["", "ERR", "PONG"],
)
def test_redis_flush_invalid(response):
    with patch(
        "ops.reset_environment.redis_command",
        return_value=response,
    ) as command:
        with pytest.raises(RuntimeError):
            reset_redis(COMPOSE)

        assert command.call_count == 1


@pytest.mark.parametrize(
    "response",
    ["1", "100", "", "ERR"],
)
def test_redis_not_empty(response):
    with patch(
        "ops.reset_environment.redis_command",
        side_effect=["OK", response],
    ):
        with pytest.raises(RuntimeError):
            reset_redis(COMPOSE)


@pytest.mark.parametrize("scenario", ["A", "B"])
def test_reset_order(scenario):
    operations = []

    def run(command, *, input_text=None):
        suffix = command[len(COMPOSE):]

        if suffix == ["config", "--quiet"]:
            operations.append("config")

        elif suffix[:2] == ["exec", "-T"]:
            if input_text is None:
                assert suffix[-1] == "SELECT 1;"
                operations.append("postgres_check")

            else:
                assert input_text == RESET_SQL
                operations.append("postgres_reset")

        elif suffix == ["stop", "app"]:
            operations.append("stop")

        elif suffix == [
            "up", "-d", "--no-deps",
            "--wait", "app",
        ]:
            operations.append("start")

        else:
            pytest.fail(
                f"Unexpected command: {command}"
            )

    with (
        patch(
            "ops.reset_environment.compose_command",
            return_value=COMPOSE,
        ),
        patch(
            "ops.reset_environment.run_command",
            side_effect=run,
        ),
        patch(
            "ops.reset_environment.check_redis",
            side_effect=lambda _: operations.append(
                "redis_check"
            ),
        ),
        patch(
            "ops.reset_environment.reset_redis",
            side_effect=lambda _: operations.append(
                "redis_reset"
            ),
        ),
    ):
        reset_environment(scenario)

    expected = [
        "config",
        "postgres_check",
    ]

    if scenario == "B":
        expected.append("redis_check")

    expected.extend([
        "stop",
        "postgres_reset",
    ])

    if scenario == "B":
        expected.append("redis_reset")

    expected.append("start")

    assert operations == expected


def test_redis_unavailable_before_stop():
    with (
        patch(
            "ops.reset_environment.compose_command",
            return_value=COMPOSE,
        ),
        patch(
            "ops.reset_environment.run_command"
        ) as run,
        patch(
            "ops.reset_environment.check_redis",
            side_effect=RuntimeError("Redis unavailable"),
        ),
        patch(
            "ops.reset_environment.reset_redis"
        ) as reset,
    ):
        with pytest.raises(RuntimeError):
            reset_environment("B")

        assert run.call_count == 2

        reset.assert_not_called()


def test_postgres_reset_failure():
    def run(command, *, input_text=None):
        if input_text is not None:
            raise OSError("PostgreSQL reset failed")

    with (
        patch(
            "ops.reset_environment.compose_command",
            return_value=COMPOSE,
        ),
        patch(
            "ops.reset_environment.run_command",
            side_effect=run,
        ) as command,
        patch(
            "ops.reset_environment.check_redis"
        ),
        patch(
            "ops.reset_environment.reset_redis"
        ) as reset,
    ):
        with pytest.raises(OSError):
            reset_environment("B")

        assert command.call_count == 4

        reset.assert_not_called()

        assert not any(
            "up" in call.args[0]
            for call in command.call_args_list
        )


def test_partial_reset_failure(capsys):
    with (
        patch(
            "ops.reset_environment.compose_command",
            return_value=COMPOSE,
        ),
        patch(
            "ops.reset_environment.run_command"
        ) as command,
        patch(
            "ops.reset_environment.check_redis"
        ),
        patch(
            "ops.reset_environment.reset_redis",
            side_effect=RuntimeError("Redis reset failed"),
        ),
    ):
        with pytest.raises(RuntimeError):
            reset_environment("B")

        assert command.call_count == 4

        assert not any(
            "up" in call.args[0]
            for call in command.call_args_list
        )

        assert (
            "Application remains stopped"
            in capsys.readouterr().err
        )


@pytest.mark.parametrize("scenario", ["A", "B"])
def test_main_success(scenario):
    with (
        patch(
            "sys.argv",
            ["reset_environment", "--scenario", scenario],
        ),
        patch(
            "ops.reset_environment.reset_environment"
        ) as reset,
    ):
        assert main() == 0

        reset.assert_called_once_with(scenario)


def test_main_failure():
    with (
        patch(
            "sys.argv",
            ["reset_environment", "--scenario", "B"],
        ),
        patch(
            "ops.reset_environment.reset_environment",
            side_effect=RuntimeError("Reset failed"),
        ),
    ):
        assert main() == 1


def test_main_invalid_scenario():
    with patch(
        "sys.argv",
        ["reset_environment", "--scenario", "D"],
    ):
        with pytest.raises(SystemExit) as exc:
            main()

        assert exc.value.code == 2
