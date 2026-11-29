# Carregamento e execução assíncrona dos scripts Lua compartilhados.

from enum import Enum, IntEnum
from hashlib import sha1
from inspect import isawaitable
from pathlib import Path
from typing import TypeVar

from redis.asyncio.client import Redis
from redis.exceptions import NoScriptError


LUA_DIRECTORY = Path(__file__).resolve().parent / "lua"

ResultT = TypeVar("ResultT", bound=IntEnum)


class ScriptName(str, Enum):
    INITIALIZE_STOCK = "initialize_stock.lua"
    RESERVE_STOCK = "reserve_stock.lua"
    FINALIZE_HOLD = "finalize_hold.lua"
    AUTHORIZE_RELEASE = "authorize_release.lua"
    RELEASE_STOCK = "release_stock.lua"
    ACQUIRE_LEASE = "acquire_lease.lua"
    RELEASE_LEASE = "release_lease.lua"
    READ_STOCK_SNAPSHOT = "read_stock_snapshot.lua"
    RECONCILE_STOCK = "reconcile_stock.lua"
    CLAIM_CYCLE_WINDOW = "claim_cycle_window.lua"
    INSPECT_STOCK = "inspect_stock.lua"


class ScriptProtocolError(RuntimeError):
    """Unexpected response from a Redis Lua script."""


async def resolve_response(response):
    if isawaitable(response):
        return await response

    return response


class LuaScriptExecutor:
    def __init__(self, client: Redis) -> None:
        self._client = client
        self._sources: dict[ScriptName, str] = {}
        self._digests: dict[ScriptName, str] = {}

        for script in ScriptName:
            source = (
                LUA_DIRECTORY / script.value
            ).read_text(encoding="utf-8")

            digest = sha1(
                source.encode("utf-8"),
                usedforsecurity=False,
            ).hexdigest()

            self._sources[script] = source
            self._digests[script] = digest

    async def load(
        self,
        script: ScriptName,
    ) -> None:
        loaded_digest = await resolve_response(
            self._client.script_load(
                self._sources[script]
            )
        )

        if isinstance(loaded_digest, bytes):
            loaded_digest = loaded_digest.decode("ascii")

        if loaded_digest != self._digests[script]:
            raise ScriptProtocolError(
                f"Unexpected SHA-1 for {script.value}."
            )

    async def load_all(self) -> None:
        for script in ScriptName:
            await self.load(script)

    async def execute_raw(
        self,
        script: ScriptName,
        *,
        keys: tuple[str, ...],
        args: tuple[str | int, ...],
    ) -> object:
        digest = self._digests[script]

        try:
            response = await resolve_response(
                self._client.evalsha(
                    digest,
                    len(keys),
                    *keys,
                    *args,
                )
            )

        except NoScriptError:
            await self.load(script)

            response = await resolve_response(
                self._client.evalsha(
                    digest,
                    len(keys),
                    *keys,
                    *args,
                )
            )

        return response

    async def execute(
        self,
        script: ScriptName,
        *,
        keys: tuple[str, ...],
        args: tuple[str | int, ...],
        result_type: type[ResultT],
    ) -> ResultT:
        response = await self.execute_raw(
            script,
            keys=keys,
            args=args,
        )

        if type(response) is not int:
            raise ScriptProtocolError(
                f"Unexpected response type from "
                f"{script.value}: "
                f"{type(response).__name__}."
            )

        try:
            return result_type(response)

        except ValueError as exc:
            raise ScriptProtocolError(
                f"Unexpected result code from "
                f"{script.value}: {response}."
            ) from exc
