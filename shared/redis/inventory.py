# Operações compartilhadas de controle de estoque Redis.

from uuid import UUID, uuid4

from redis.asyncio.client import Redis

from shared.domain.validators import (
    validate_capacity,
    validate_quantity,
)

from shared.redis.keys import (
    available_key,
    holds_key,
    metadata_key,
    rebuilding_key,
    reconciling_key,
    release_pending_key,
    released_key,
    reserved_key,
)

from shared.redis.results import (
    AuthorizeReleaseResult,
    CompensateStockResult,
    FinalizeHoldResult,
    InitializeStockResult,
    InspectStockResult,
    ReserveStockResult,
    RollbackStockResult,
)

from shared.redis.scripts import (
    LuaScriptExecutor,
    ScriptName,
    ScriptProtocolError,
    resolve_response,
)

from shared.redis.types import (
    CompensationAttempt,
    ReservationAttempt,
    StockGeneration,
)


class RedisInventory:
    def __init__(
        self,
        client: Redis,
        *,
        reserved_ttl_seconds: int,
        released_ttl_seconds: int,
    ) -> None:
        if (
            type(reserved_ttl_seconds) is not int
            or not 1 <= reserved_ttl_seconds <= 2_147_483_647
        ):
            raise ValueError("Invalid reserved marker TTL.")

        if (
            type(released_ttl_seconds) is not int
            or not 1 <= released_ttl_seconds <= 2_147_483_647
        ):
            raise ValueError("Invalid released marker TTL.")

        self._client = client

        self._executor = LuaScriptExecutor(client)

        self._reserved_ttl = reserved_ttl_seconds
        self._released_ttl = released_ttl_seconds

    async def load_scripts(self) -> None:
        await self._executor.load_all()

    @staticmethod
    def _as_text(value: str | bytes) -> str:
        if isinstance(value, bytes):
            return value.decode("utf-8")

        return value

    async def get_run_id(self) -> str:
        info = await resolve_response(
            self._client.info("server")
        )

        raw_run_id = info.get("run_id")

        if not isinstance(raw_run_id, (str, bytes)):
            raise ScriptProtocolError(
                "Redis server run_id not found."
            )

        run_id = self._as_text(raw_run_id)

        if (
            len(run_id) != 40
            or any(
                char not in "0123456789abcdef"
                for char in run_id
            )
        ):
            raise ScriptProtocolError(
                "Invalid Redis server run_id."
            )

        return run_id

    async def get_stock_generation(
        self,
        event_id: UUID,
    ) -> StockGeneration | None:
        metadata = await resolve_response(
            self._client.hmget(
                metadata_key(event_id),
                ["run_id", "generation"],
            )
        )

        if (
            not isinstance(metadata, (list, tuple))
            or len(metadata) != 2
        ):
            raise ScriptProtocolError(
                "Unexpected Redis metadata response."
            )

        raw_run_id, raw_generation = metadata

        if raw_run_id is None and raw_generation is None:
            return None

        if (
            not isinstance(raw_run_id, (str, bytes))
            or not isinstance(raw_generation, (str, bytes))
        ):
            raise ScriptProtocolError(
                "Incomplete Redis stock metadata."
            )

        run_id = self._as_text(raw_run_id)

        if (
            len(run_id) != 40
            or any(
                char not in "0123456789abcdef"
                for char in run_id
            )
        ):
            raise ScriptProtocolError(
                "Invalid Redis metadata run_id."
            )

        generation_text = self._as_text(raw_generation)

        try:
            generation = UUID(generation_text)

        except ValueError as exc:
            raise ScriptProtocolError(
                "Invalid Redis stock generation."
            ) from exc

        if str(generation) != generation_text:
            raise ScriptProtocolError(
                "Noncanonical Redis stock generation."
            )

        return StockGeneration(
            run_id=run_id,
            generation=generation,
        )

    @staticmethod
    def _initialize_keys(
        event_id: UUID,
    ) -> tuple[str, ...]:
        return (
            available_key(event_id),
            metadata_key(event_id),
            holds_key(event_id),
            rebuilding_key(event_id),
            reconciling_key(event_id),
        )

    @staticmethod
    def _finalize_keys(
        event_id: UUID,
        reservation_id: UUID,
    ) -> tuple[str, ...]:
        return (
            available_key(event_id),
            metadata_key(event_id),
            holds_key(event_id),
            reserved_key(reservation_id),
            rebuilding_key(event_id),
            reconciling_key(event_id),
        )

    @classmethod
    def _mutation_keys(
        cls,
        event_id: UUID,
        reservation_id: UUID,
    ) -> tuple[str, ...]:
        return (
            *cls._finalize_keys(
                event_id,
                reservation_id,
            ),
            released_key(reservation_id),
            release_pending_key(reservation_id),
        )

    @staticmethod
    def _reservation_args(
        attempt: ReservationAttempt,
    ) -> tuple[str | int, ...]:
        validate_quantity(attempt.quantity)

        return (
            str(attempt.event_id),
            str(attempt.reservation_id),
            attempt.quantity,
            attempt.request_hash,
            str(attempt.owner_token),
            str(
                attempt.stock_generation.generation
            ),
            attempt.stock_generation.run_id,
        )

    @staticmethod
    def _compensation_args(
        attempt: CompensationAttempt,
    ) -> tuple[str | int, ...]:
        validate_quantity(attempt.quantity)

        return (
            str(attempt.event_id),
            str(attempt.reservation_id),
            attempt.quantity,
            attempt.request_hash,
            str(attempt.compensation_token),
            str(
                attempt.stock_generation.generation
            ),
            attempt.stock_generation.run_id,
        )

    async def initialize(
        self,
        *,
        event_id: UUID,
        capacity: int,
    ) -> InitializeStockResult:
        validate_capacity(capacity)

        run_id = await self.get_run_id()

        return await self._executor.execute(
            ScriptName.INITIALIZE_STOCK,
            keys=self._initialize_keys(event_id),
            args=(
                capacity,
                str(uuid4()),
                run_id,
            ),
            result_type=InitializeStockResult,
        )

    async def reserve(
        self,
        attempt: ReservationAttempt,
        *,
        capacity: int,
    ) -> ReserveStockResult:
        validate_capacity(capacity)

        return await self._executor.execute(
            ScriptName.RESERVE_STOCK,
            keys=self._mutation_keys(
                attempt.event_id,
                attempt.reservation_id,
            ),
            args=(
                *self._reservation_args(attempt),
                capacity,
                self._reserved_ttl,
            ),
            result_type=ReserveStockResult,
        )

    async def finalize(
        self,
        attempt: ReservationAttempt,
    ) -> FinalizeHoldResult:
        return await self._executor.execute(
            ScriptName.FINALIZE_HOLD,
            keys=self._finalize_keys(
                attempt.event_id,
                attempt.reservation_id,
            ),
            args=self._reservation_args(attempt),
            result_type=FinalizeHoldResult,
        )

    async def rollback(
        self,
        attempt: ReservationAttempt,
        *,
        capacity: int,
    ) -> RollbackStockResult:
        validate_capacity(capacity)

        return await self._executor.execute(
            ScriptName.RELEASE_STOCK,
            keys=self._mutation_keys(
                attempt.event_id,
                attempt.reservation_id,
            ),
            args=(
                *self._reservation_args(attempt),
                capacity,
                "rollback",
            ),
            result_type=RollbackStockResult,
        )

    async def authorize_release(
        self,
        attempt: CompensationAttempt,
        *,
        capacity: int,
    ) -> AuthorizeReleaseResult:
        validate_capacity(capacity)

        return await self._executor.execute(
            ScriptName.AUTHORIZE_RELEASE,
            keys=self._mutation_keys(
                attempt.event_id,
                attempt.reservation_id,
            ),
            args=(
                *self._compensation_args(attempt),
                capacity,
                self._released_ttl,
            ),
            result_type=AuthorizeReleaseResult,
        )

    async def compensate(
        self,
        attempt: CompensationAttempt,
        *,
        capacity: int,
    ) -> CompensateStockResult:
        validate_capacity(capacity)

        return await self._executor.execute(
            ScriptName.RELEASE_STOCK,
            keys=self._mutation_keys(
                attempt.event_id,
                attempt.reservation_id,
            ),
            args=(
                *self._compensation_args(attempt),
                capacity,
                "compensate",
                self._released_ttl,
            ),
            result_type=CompensateStockResult,
        )


    async def inspect_stock(
        self,
        event_id: UUID,
        *,
        capacity: int,
    ) -> tuple[
        InspectStockResult,
        StockGeneration | None,
    ]:
        validate_capacity(capacity)

        response = await self._executor.execute_raw(
            ScriptName.INSPECT_STOCK,
            keys=(
                available_key(event_id),
                metadata_key(event_id),
                rebuilding_key(event_id),
                reconciling_key(event_id),
            ),
            args=(capacity,),
        )

        if (
            not isinstance(response, (list, tuple))
            or not response
            or type(response[0]) is not int
        ):
            raise ScriptProtocolError(
                "Invalid stock inspection response."
            )

        try:
            result = InspectStockResult(response[0])

        except ValueError as exc:
            raise ScriptProtocolError(
                "Unknown stock inspection result."
            ) from exc

        if result is not InspectStockResult.READY:
            if len(response) != 1:
                raise ScriptProtocolError(
                    "Unexpected inspection payload."
                )

            return result, None

        if (
            len(response) != 3
            or not isinstance(response[1], (str, bytes))
            or not isinstance(response[2], (str, bytes))
        ):
            raise ScriptProtocolError(
                "Incomplete stock inspection response."
            )

        run_id = self._as_text(response[1])
        raw_generation = self._as_text(response[2])

        if (
            len(run_id) != 40
            or any(
                char not in "0123456789abcdef"
                for char in run_id
            )
        ):
            raise ScriptProtocolError(
                "Invalid inspection run_id."
            )

        try:
            generation = UUID(raw_generation)

        except ValueError as exc:
            raise ScriptProtocolError(
                "Invalid inspection generation."
            ) from exc

        if str(generation) != raw_generation:
            raise ScriptProtocolError(
                "Noncanonical inspection generation."
            )

        return result, StockGeneration(
            run_id=run_id,
            generation=generation,
        )
