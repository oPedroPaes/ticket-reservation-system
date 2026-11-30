# Coordenação temporal dos ciclos periódicos.

from redis.asyncio.client import Redis

from shared.redis.keys import (
    RECONCILER_NEXT_CYCLE_KEY,
)
from shared.redis.results import (
    ClaimCycleWindowResult,
)
from shared.redis.scripts import (
    LuaScriptExecutor,
    ScriptName,
)


class RedisCycleSchedule:
    def __init__(self, client: Redis) -> None:
        self._executor = LuaScriptExecutor(client)

    async def claim(
        self,
        interval_seconds: int,
    ) -> ClaimCycleWindowResult:
        if (
            type(interval_seconds) is not int
            or not 1 <= interval_seconds <= 2_147_483_647
        ):
            raise ValueError(
                "Invalid reconciliation interval."
            )

        return await self._executor.execute(
            ScriptName.CLAIM_CYCLE_WINDOW,
            keys=(RECONCILER_NEXT_CYCLE_KEY,),
            args=(interval_seconds,),
            result_type=ClaimCycleWindowResult,
        )
