# Interface compartilhada de publicação de estoque Redis.

from uuid import uuid4

from redis.asyncio.client import Redis

from shared.redis.keys import (
    RECONCILER_CYCLE_KEY,
    RECONCILER_SEQUENCE_KEY,
    available_key,
    metadata_key,
    holds_key,
    rebuilding_key,
    reconciling_key,
    reconcile_observation_key,
    reserved_key,
)
from shared.redis.reconciliation_policy import (
    ReconciliationAction,
    ReconciliationPlan,
    observation_signature,
)
from shared.redis.results import ReconcileStockResult
from shared.redis.scripts import (
    LuaScriptExecutor,
    ScriptName,
    ScriptProtocolError,
)
from shared.redis.types import (
    CycleLease,
    EventLease,
    StockSnapshot,
)


CORRECTIVE_ACTIONS = frozenset({
    ReconciliationAction.INCREASE,
    ReconciliationAction.DECREASE,
    ReconciliationAction.CLEANUP,
    ReconciliationAction.RECOVER,
})


class RedisStockWriter:
    def __init__(self, client: Redis) -> None:
        self._executor = LuaScriptExecutor(client)

    @staticmethod
    def _keys(
        lease: EventLease,
    ) -> tuple[str, ...]:
        event_id = lease.event_id

        return (
            available_key(event_id),
            metadata_key(event_id),
            holds_key(event_id),
            rebuilding_key(event_id),
            reconciling_key(event_id),
            reconcile_observation_key(event_id),
            RECONCILER_CYCLE_KEY,
            RECONCILER_SEQUENCE_KEY,
        )

    @staticmethod
    def _args(
        lease: EventLease,
        snapshot: StockSnapshot,
        cycle: CycleLease | None,
        operation: str,
    ) -> tuple[str | int, ...]:
        if (
            snapshot.event_id != lease.event_id
            or snapshot.run_id != lease.run_id
        ):
            raise ValueError(
                "Snapshot and lease identities differ."
            )

        if cycle is None:
            if not lease.rebuilding:
                raise ValueError(
                    "Periodic reconciliation requires a cycle."
                )

        elif (
            cycle.run_id != lease.run_id
            or not 1 <= cycle.sequence <= 9_007_199_254_740_990
        ):
            raise ValueError(
                "Invalid cycle lease."
            )

        return (
            lease.run_id,
            str(lease.token),
            "rebuild" if lease.rebuilding else "reconcile",
            str(cycle.token) if cycle else "",
            cycle.sequence if cycle else 0,
            operation,
            snapshot.fingerprint,
        )

    @staticmethod
    def _validate_plan(
        snapshot: StockSnapshot,
        plan: ReconciliationPlan,
        capacity: int,
        required_cycles: int,
    ) -> None:
        if plan.action not in CORRECTIVE_ACTIONS:
            raise ValueError(
                "Plan does not authorize recovery."
            )

        if (
            type(capacity) is not int
            or not 1 <= capacity <= 2_147_483_647
        ):
            raise ValueError("Invalid capacity.")

        if (
            type(required_cycles) is not int
            or not 2 <= required_cycles <= 2_147_483_647
        ):
            raise ValueError("Invalid confirmation count.")

        if (
            type(plan.expected_available) is not int
            or not 0 <= plan.expected_available <= capacity
        ):
            raise ValueError(
                "Invalid expected availability."
            )

        if plan.live_quantity != 0:
            raise ValueError(
                "Live holds prevent publication."
            )

        snapshot_members = {
            hold.member
            for hold in snapshot.holds
        }

        plan_members = {
            hold.member
            for hold in plan.removable_holds
        }

        if (
            len(snapshot.holds)
                != len(plan.removable_holds)
            or snapshot_members != plan_members
        ):
            raise ValueError(
                "Plan does not cover all observed holds."
            )

    async def _execute(
        self,
        *,
        keys: tuple[str, ...],
        args: tuple[str | int, ...],
        operation: str,
        required_cycles: int = 2,
    ) -> tuple[ReconcileStockResult, int | None]:
        response = await self._executor.execute_raw(
            ScriptName.RECONCILE_STOCK,
            keys=keys,
            args=args,
        )

        if (
            not isinstance(response, (list, tuple))
            or not response
            or type(response[0]) is not int
        ):
            raise ScriptProtocolError(
                "Invalid reconciliation response."
            )

        try:
            result = ReconcileStockResult(
                response[0]
            )

        except ValueError as exc:
            raise ScriptProtocolError(
                "Unknown reconciliation result."
            ) from exc

        if result in (
            ReconcileStockResult.OBSERVED,
            ReconcileStockResult.CONFIRMED,
        ):
            if (
                operation != "observe"
                or len(response) != 2
                or type(response[1]) is not int
                or response[1] <= 0
            ):
                raise ScriptProtocolError(
                    "Invalid observation response."
                )

            count = response[1]

            if (
                result is ReconcileStockResult.OBSERVED
                and count >= required_cycles
            ) or (
                result is ReconcileStockResult.CONFIRMED
                and count < required_cycles
            ):
                raise ScriptProtocolError(
                    "Invalid confirmation count."
                )

            return result, count

        if len(response) != 1:
            raise ScriptProtocolError(
                "Unexpected reconciliation payload."
            )

        valid_success = {
            "reset": ReconcileStockResult.RESET,
            "publish": ReconcileStockResult.PUBLISHED,
        }

        if result.value > 0:
            if result is not valid_success.get(operation):
                raise ScriptProtocolError(
                    "Unexpected operation result."
                )

        return result, None

    async def reset(
        self,
        lease: EventLease,
        snapshot: StockSnapshot,
        *,
        cycle: CycleLease | None = None,
    ) -> ReconcileStockResult:
        result, _ = await self._execute(
            keys=self._keys(lease),
            args=self._args(
                lease,
                snapshot,
                cycle,
                "reset",
            ),
            operation="reset",
        )

        return result

    async def observe(
        self,
        lease: EventLease,
        snapshot: StockSnapshot,
        plan: ReconciliationPlan,
        *,
        cycle: CycleLease,
        capacity: int,
        required_cycles: int,
    ) -> tuple[ReconcileStockResult, int | None]:
        self._validate_plan(
            snapshot,
            plan,
            capacity,
            required_cycles,
        )

        return await self._execute(
            keys=self._keys(lease),
            args=(
                *self._args(
                    lease,
                    snapshot,
                    cycle,
                    "observe",
                ),
                plan.action.value,
                required_cycles,
                observation_signature(
                    snapshot,
                    plan,
                    capacity=capacity,
                ),
            ),
            operation="observe",
            required_cycles=required_cycles,
        )

    async def publish(
        self,
        lease: EventLease,
        snapshot: StockSnapshot,
        plan: ReconciliationPlan,
        *,
        cycle: CycleLease | None,
        capacity: int,
        required_cycles: int,
    ) -> ReconcileStockResult:
        self._validate_plan(
            snapshot,
            plan,
            capacity,
            required_cycles,
        )

        selected = plan.removable_holds

        marker_keys = tuple(
            reserved_key(hold.reservation_id)
            for hold in selected
        )

        marker_args = tuple(
            value
            for hold in selected
            for value in (
                hold.member,
                hold.expected_marker(
                    snapshot.event_id
                ),
            )
        )

        result, _ = await self._execute(
            keys=(
                *self._keys(lease),
                *marker_keys,
            ),
            args=(
                *self._args(
                    lease,
                    snapshot,
                    cycle,
                    "publish",
                ),
                plan.action.value,
                required_cycles,
                plan.expected_available,
                capacity,
                str(uuid4()),
                len(selected),
                *marker_args,
                observation_signature(
                    snapshot,
                    plan,
                    capacity=capacity,
                ),
            ),
            operation="publish",
        )

        return result
