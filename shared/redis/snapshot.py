# Leitura compartilhada do estado operacional do Redis.

from redis.asyncio.client import Redis

from shared.redis.keys import (
    RECONCILER_CYCLE_KEY,
    RECONCILER_SEQUENCE_KEY,
    available_key,
    holds_key,
    metadata_key,
    rebuilding_key,
    reconcile_observation_key,
    reconciling_key,
)
from shared.redis.results import (
    ReadStockSnapshotResult,
)
from shared.redis.scripts import (
    LuaScriptExecutor,
    ScriptName,
    ScriptProtocolError,
)
from shared.redis.types import (
    CycleLease,
    EventLease,
    HoldSnapshot,
    StockSnapshot,
)


class RedisStockReader:
    def __init__(self, client: Redis) -> None:
        self._executor = LuaScriptExecutor(client)

    @staticmethod
    def _text(value: object) -> str:
        if isinstance(value, bytes):
            try:
                return value.decode("utf-8")
            except UnicodeDecodeError as exc:
                raise ScriptProtocolError(
                    "Invalid UTF-8 in stock snapshot."
                ) from exc

        if isinstance(value, str):
            return value

        raise ScriptProtocolError(
            "Expected Redis string."
        )

    @classmethod
    def _optional_text(
        cls,
        value: object,
    ) -> str | None:
        if value is None or value is False:
            return None

        return cls._text(value)

    @classmethod
    def _pairs(
        cls,
        values: object,
    ) -> tuple[tuple[str, str], ...]:
        if (
            not isinstance(values, (list, tuple))
            or len(values) % 2 != 0
        ):
            raise ScriptProtocolError(
                "Invalid Redis snapshot pair list."
            )

        return tuple(
            (
                cls._text(values[index]),
                cls._text(values[index + 1]),
            )
            for index in range(0, len(values), 2)
        )

    @classmethod
    def _parse_response(
        cls,
        response: object,
        lease: EventLease,
    ) -> tuple[
        ReadStockSnapshotResult,
        StockSnapshot | None,
    ]:
        if (
            not isinstance(response, (list, tuple))
            or not response
            or type(response[0]) is not int
        ):
            raise ScriptProtocolError(
                "Unexpected stock snapshot response."
            )

        try:
            result = ReadStockSnapshotResult(
                response[0]
            )
        except ValueError as exc:
            raise ScriptProtocolError(
                "Unknown stock snapshot result."
            ) from exc

        if result is not ReadStockSnapshotResult.READ:
            if len(response) != 1:
                raise ScriptProtocolError(
                    "Unexpected failed snapshot payload."
                )

            return result, None

        if len(response) != 4:
            raise ScriptProtocolError(
                "Incomplete stock snapshot response."
            )

        _, timestamp_ms, raw_fingerprint, state = response

        if type(timestamp_ms) is not int or timestamp_ms <= 0:
            raise ScriptProtocolError(
                "Invalid snapshot timestamp."
            )

        fingerprint = cls._text(raw_fingerprint)

        if (
            len(fingerprint) != 40
            or any(
                char not in "0123456789abcdef"
                for char in fingerprint
            )
        ):
            raise ScriptProtocolError(
                "Invalid snapshot fingerprint."
            )

        if (
            not isinstance(state, (list, tuple))
            or len(state) != 8
        ):
            raise ScriptProtocolError(
                "Invalid stock snapshot state."
            )

        (
            available,
            metadata_exists,
            stored_run_id,
            generation,
            revision,
            dirty,
            raw_holds,
            raw_observation,
        ) = state

        if (
            type(metadata_exists) is not int
            or metadata_exists not in (0, 1)
        ):
            raise ScriptProtocolError(
                "Invalid metadata existence indicator."
            )

        holds = tuple(
            HoldSnapshot(member=member, score=score)
            for member, score in cls._pairs(raw_holds)
        )

        observation = cls._pairs(raw_observation)

        return result, StockSnapshot(
            event_id=lease.event_id,
            run_id=lease.run_id,
            timestamp_ms=timestamp_ms,
            available=cls._optional_text(available),
            metadata_exists=bool(metadata_exists),
            stored_run_id=cls._optional_text(stored_run_id),
            generation=cls._optional_text(generation),
            revision=cls._optional_text(revision),
            dirty=cls._optional_text(dirty),
            holds=holds,
            observation=observation,
            fingerprint=fingerprint,
        )

    async def read(
        self,
        lease: EventLease,
        *,
        cycle: CycleLease | None = None,
    ) -> tuple[
        ReadStockSnapshotResult,
        StockSnapshot | None,
    ]:
        if cycle is None:
            if not lease.rebuilding:
                raise ValueError(
                    "Periodic reconciliation requires a cycle lease."
                )

            cycle_token = ""
            cycle_sequence = 0

        else:
            if cycle.run_id != lease.run_id:
                raise ValueError(
                    "Cycle and event Redis identities differ."
                )

            if not 1 <= cycle.sequence <= 9_007_199_254_740_990:
                raise ValueError(
                    "Invalid cycle sequence."
                )

            cycle_token = str(cycle.token)
            cycle_sequence = cycle.sequence

        event_id = lease.event_id

        response = await self._executor.execute_raw(
            ScriptName.READ_STOCK_SNAPSHOT,
            keys=(
                available_key(event_id),
                metadata_key(event_id),
                holds_key(event_id),
                rebuilding_key(event_id),
                reconciling_key(event_id),
                reconcile_observation_key(event_id),
                RECONCILER_CYCLE_KEY,
                RECONCILER_SEQUENCE_KEY,
            ),
            args=(
                lease.run_id,
                str(lease.token),
                "rebuild" if lease.rebuilding else "reconcile",
                cycle_token,
                cycle_sequence,
            ),
        )

        return self._parse_response(
            response,
            lease,
        )
