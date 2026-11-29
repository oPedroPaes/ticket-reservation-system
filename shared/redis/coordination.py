# Coordenação compartilhada dos processos de recuperação Redis.

from uuid import UUID, uuid4

from redis.asyncio.client import Redis

from shared.redis.keys import (
    RECONCILER_CYCLE_KEY,
    RECONCILER_SEQUENCE_KEY,
    rebuilding_key,
    reconciling_key,
)
from shared.redis.results import (
    AcquireLeaseResult,
    ReleaseLeaseResult,
)
from shared.redis.scripts import (
    LuaScriptExecutor,
    ScriptName,
    ScriptProtocolError,
)
from shared.redis.types import (
    CycleLease,
    EventLease,
)


MAX_SEQUENCE = 9_007_199_254_740_990


class RedisCoordination:
    def __init__(self, client: Redis) -> None:
        self._executor = LuaScriptExecutor(client)

    @staticmethod
    def _parse_acquisition(
        response: object,
    ) -> tuple[AcquireLeaseResult, int]:
        if (
            not isinstance(response, (list, tuple))
            or len(response) != 2
        ):
            raise ScriptProtocolError(
                "Unexpected lease acquisition response."
            )

        code, sequence = response

        if type(code) is not int or type(sequence) is not int:
            raise ScriptProtocolError(
                "Invalid lease acquisition response types."
            )

        try:
            result = AcquireLeaseResult(code)

        except ValueError as exc:
            raise ScriptProtocolError(
                f"Unexpected lease result: {code}."
            ) from exc

        if not 0 <= sequence <= MAX_SEQUENCE:
            raise ScriptProtocolError(
                "Invalid lease sequence."
            )

        if (
            result is not AcquireLeaseResult.ACQUIRED
            and sequence != 0
        ):
            raise ScriptProtocolError(
                "Failed acquisition returned a sequence."
            )

        return result, sequence

    @staticmethod
    def _validate_ttl(ttl_seconds: int) -> None:
        if (
            type(ttl_seconds) is not int
            or not 1 <= ttl_seconds <= 2_147_483_647
        ):
            raise ValueError("Invalid lease TTL.")

    async def acquire_cycle(
        self,
        *,
        run_id: str,
        ttl_seconds: int,
    ) -> tuple[AcquireLeaseResult, CycleLease | None]:
        self._validate_ttl(ttl_seconds)

        token = uuid4()

        response = await self._executor.execute_raw(
            ScriptName.ACQUIRE_LEASE,
            keys=(
                RECONCILER_CYCLE_KEY,
                RECONCILER_SEQUENCE_KEY,
            ),
            args=(
                "cycle",
                str(token),
                run_id,
                ttl_seconds,
            ),
        )

        result, sequence = self._parse_acquisition(response)

        if result is not AcquireLeaseResult.ACQUIRED:
            return result, None

        if sequence <= 0:
            raise ScriptProtocolError(
                "Cycle acquisition returned no sequence."
            )

        return result, CycleLease(
            token=token,
            run_id=run_id,
            sequence=sequence,
        )

    async def acquire_event(
        self,
        *,
        event_id: UUID,
        run_id: str,
        ttl_seconds: int,
        rebuilding: bool,
    ) -> tuple[AcquireLeaseResult, EventLease | None]:
        self._validate_ttl(ttl_seconds)

        token = uuid4()

        if rebuilding:
            primary = rebuilding_key(event_id)
            competing = reconciling_key(event_id)

        else:
            primary = reconciling_key(event_id)
            competing = rebuilding_key(event_id)

        response = await self._executor.execute_raw(
            ScriptName.ACQUIRE_LEASE,
            keys=(primary, competing),
            args=(
                "event",
                str(token),
                run_id,
                ttl_seconds,
            ),
        )

        result, sequence = self._parse_acquisition(response)

        if sequence != 0:
            raise ScriptProtocolError(
                "Event lease returned an unexpected sequence."
            )

        if result is not AcquireLeaseResult.ACQUIRED:
            return result, None

        return result, EventLease(
            event_id=event_id,
            token=token,
            run_id=run_id,
            rebuilding=rebuilding,
        )

    async def release_cycle(
        self,
        lease: CycleLease,
    ) -> ReleaseLeaseResult:
        return await self._executor.execute(
            ScriptName.RELEASE_LEASE,
            keys=(RECONCILER_CYCLE_KEY,),
            args=(
                lease.run_id,
                str(lease.token),
                lease.sequence,
            ),
            result_type=ReleaseLeaseResult,
        )

    async def release_event(
        self,
        lease: EventLease,
    ) -> ReleaseLeaseResult:
        key = (
            rebuilding_key(lease.event_id)
            if lease.rebuilding
            else reconciling_key(lease.event_id)
        )

        return await self._executor.execute(
            ScriptName.RELEASE_LEASE,
            keys=(key,),
            args=(
                lease.run_id,
                str(lease.token),
                0,
            ),
            result_type=ReleaseLeaseResult,
        )
