# Orquestração compartilhada de reconciliação de estoque.

import logging

from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, replace
from enum import Enum
from typing import Mapping, Protocol
from uuid import UUID

from shared.redis.coordination import RedisCoordination
from shared.redis.inventory import RedisInventory
from shared.redis.reconciliation_policy import (
    ReconciliationAction,
    ReconciliationPlan,
    ReconciliationPolicyError,
    ReservationEvidence,
    parse_hold,
    plan_reconciliation,
    recovery_signature,
)
from shared.redis.reconciliation_writer import (
    RedisStockWriter,
)
from shared.redis.results import (
    AcquireLeaseResult,
    ReadStockSnapshotResult,
    ReconcileStockResult,
    ReleaseLeaseResult,
)
from shared.redis.snapshot import RedisStockReader
from shared.redis.types import (
    CycleLease,
    EventLease,
    StockSnapshot,
)


logger = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class PersistentStock:
    event_id: UUID
    capacity: int
    available: int


class ReconciliationTransaction(Protocol):
    async def verify_exclusive(
        self,
        event_id: UUID,
    ) -> bool:
        ...


    async def try_acquire_exclusive(
        self,
        event_id: UUID,
    ) -> bool:
        ...

    async def read_stock(
        self,
        event_id: UUID,
    ) -> PersistentStock | None:
        ...

    async def read_evidence(
        self,
        reservation_ids: tuple[UUID, ...],
    ) -> Mapping[
        UUID,
        ReservationEvidence | None,
    ]:
        ...


class ReconciliationPersistence(Protocol):
    async def list_event_ids(
        self,
    ) -> tuple[UUID, ...]:
        ...

    def transaction(
        self,
    ) -> AbstractAsyncContextManager[
        ReconciliationTransaction
    ]:
        ...


@dataclass(frozen=True, slots=True)
class ReconciliationConfig:
    hold_min_age_seconds: int
    required_cycles: int
    lease_ttl_seconds: int

    def __post_init__(self) -> None:
        for value in (
            self.hold_min_age_seconds,
            self.required_cycles,
            self.lease_ttl_seconds,
        ):
            if (
                type(value) is not int
                or not 1 <= value <= 2_147_483_647
            ):
                raise ValueError(
                    "Invalid reconciliation configuration."
                )

        if self.required_cycles < 2:
            raise ValueError(
                "At least two confirmation cycles are required."
            )


class ReconciliationStatus(str, Enum):
    CONSISTENT = "consistent"
    DEFERRED = "deferred"
    INCONSISTENT = "inconsistent"
    OBSERVED = "observed"
    CORRECTED = "corrected"
    REBUILT = "rebuilt"
    BUSY = "busy"
    EVENT_NOT_FOUND = "event_not_found"
    NOT_REQUIRED = "not_required"
    ABORTED = "aborted"
    FAILED = "failed"


@dataclass(frozen=True, slots=True)
class EventReconciliationResult:
    event_id: UUID
    status: ReconciliationStatus
    plan: ReconciliationPlan | None = None
    reason: str | None = None
    confirmations: int | None = None
    cleanup_failed: bool = False


@dataclass(frozen=True, slots=True)
class CycleReconciliationResult:
    acquired: bool
    sequence: int | None = None
    events: tuple[EventReconciliationResult, ...] = ()
    reason: str | None = None


class StockReconciler:
    def __init__(
        self,
        *,
        persistence: ReconciliationPersistence,
        inventory: RedisInventory,
        coordination: RedisCoordination,
        reader: RedisStockReader,
        writer: RedisStockWriter,
        config: ReconciliationConfig,
    ) -> None:
        self._persistence = persistence
        self._inventory = inventory
        self._coordination = coordination
        self._reader = reader
        self._writer = writer
        self._config = config

    async def _release_event(
        self,
        lease: EventLease,
    ) -> None:
        try:
            result = await self._coordination.release_event(
                lease
            )

            if result not in (
                ReleaseLeaseResult.RELEASED,
                ReleaseLeaseResult.NOT_FOUND,
            ):
                logger.warning(
                    "Event lease release: event=%s result=%s",
                    lease.event_id,
                    result.name,
                )

        except Exception:
            logger.exception(
                "Event lease release failed: event=%s",
                lease.event_id,
            )

    async def _release_cycle(
        self,
        lease: CycleLease,
    ) -> None:
        try:
            result = await self._coordination.release_cycle(
                lease
            )

            if result not in (
                ReleaseLeaseResult.RELEASED,
                ReleaseLeaseResult.NOT_FOUND,
            ):
                logger.warning(
                    "Cycle lease release: sequence=%s result=%s",
                    lease.sequence,
                    result.name,
                )

        except Exception:
            logger.exception(
                "Cycle lease release failed: sequence=%s",
                lease.sequence,
            )

    async def _make_plan(
        self,
        transaction: ReconciliationTransaction,
        snapshot: StockSnapshot,
    ) -> tuple[
        PersistentStock | None,
        ReconciliationPlan | None,
    ]:
        stock = await transaction.read_stock(
            snapshot.event_id
        )

        if stock is None:
            return None, None

        if stock.event_id != snapshot.event_id:
            raise ValueError(
                "Persistent event identity differs."
            )

        reservation_ids: set[UUID] = set()

        try:
            for raw in snapshot.holds:
                reservation_ids.add(
                    parse_hold(raw).reservation_id
                )

        except ReconciliationPolicyError:
            # A política produzirá INCONSISTENT.
            evidence = {}

        else:
            evidence = (
                await transaction.read_evidence(
                    tuple(sorted(reservation_ids))
                )
                if reservation_ids
                else {}
            )

        plan = plan_reconciliation(
            snapshot,
            capacity=stock.capacity,
            postgres_available=stock.available,
            evidence=evidence,
            hold_min_age_seconds=(
                self._config.hold_min_age_seconds
            ),
        )

        return stock, plan

    async def _process(
        self,
        transaction: ReconciliationTransaction,
        lease: EventLease,
        cycle: CycleLease | None,
    ) -> EventReconciliationResult:
        event_id = lease.event_id

        result, snapshot = await self._reader.read(
            lease,
            cycle=cycle,
        )

        if (
            result is not ReadStockSnapshotResult.READ
            or snapshot is None
        ):
            return EventReconciliationResult(
                event_id=event_id,
                status=ReconciliationStatus.ABORTED,
                reason=result.name,
            )

        # Reconstrução sob demanda não sobrescreve
        # um contador que já tenha sido inicializado.

        if cycle is None and snapshot.available is not None:
            return EventReconciliationResult(
                event_id=event_id,
                status=ReconciliationStatus.NOT_REQUIRED,
            )

        stock, plan = await self._make_plan(
            transaction,
            snapshot,
        )

        if stock is None or plan is None:
            return EventReconciliationResult(
                event_id=event_id,
                status=ReconciliationStatus.EVENT_NOT_FOUND,
            )

        non_corrective = {
            ReconciliationAction.CONSISTENT:
                ReconciliationStatus.CONSISTENT,

            ReconciliationAction.DEFER:
                ReconciliationStatus.DEFERRED,

            ReconciliationAction.INCONSISTENT:
                ReconciliationStatus.INCONSISTENT,
        }

        if plan.action in non_corrective:
            if snapshot.observation:
                reset_result = await self._writer.reset(
                    lease,
                    snapshot,
                    cycle=cycle,
                )

                if reset_result is not ReconcileStockResult.RESET:
                    return EventReconciliationResult(
                        event_id=event_id,
                        status=ReconciliationStatus.ABORTED,
                        plan=plan,
                        reason=reset_result.name,
                    )

            return EventReconciliationResult(
                event_id=event_id,
                status=non_corrective[plan.action],
                plan=plan,
                reason=plan.reason,
            )

        signature = recovery_signature(
            snapshot,
            plan,
            capacity=stock.capacity,
        )

        confirmations = None

        if cycle is not None:
            observation, confirmations = (
                await self._writer.observe(
                    lease,
                    snapshot,
                    plan,
                    cycle=cycle,
                    capacity=stock.capacity,
                    required_cycles=(
                        self._config.required_cycles
                    ),
                )
            )

            if observation is ReconcileStockResult.OBSERVED:
                return EventReconciliationResult(
                    event_id=event_id,
                    status=ReconciliationStatus.OBSERVED,
                    plan=plan,
                    confirmations=confirmations,
                )

            if observation is not ReconcileStockResult.CONFIRMED:
                return EventReconciliationResult(
                    event_id=event_id,
                    status=ReconciliationStatus.ABORTED,
                    plan=plan,
                    reason=observation.name,
                )

        # A observação altera a fingerprint.
        # Obter um snapshot atualizado antes de publicar.

        result, current_snapshot = await self._reader.read(
            lease,
            cycle=cycle,
        )

        if (
            result is not ReadStockSnapshotResult.READ
            or current_snapshot is None
        ):
            return EventReconciliationResult(
                event_id=event_id,
                status=ReconciliationStatus.ABORTED,
                plan=plan,
                reason=result.name,
            )

        # Revalidar PostgreSQL utilizando a mesma
        # transação que adquiriu o lock exclusivo.

        current_stock, current_plan = (
            await self._make_plan(
                transaction,
                current_snapshot,
            )
        )

        if current_stock is None or current_plan is None:
            return EventReconciliationResult(
                event_id=event_id,
                status=ReconciliationStatus.EVENT_NOT_FOUND,
            )

        current_signature = recovery_signature(
            current_snapshot,
            current_plan,
            capacity=current_stock.capacity,
        )

        if current_signature != signature:
            reset_result = await self._writer.reset(
                lease,
                current_snapshot,
                cycle=cycle,
            )

            reason = "RECOVERY_EVIDENCE_CHANGED"

            if reset_result is not ReconcileStockResult.RESET:
                reason += ":" + reset_result.name

            return EventReconciliationResult(
                event_id=event_id,
                status=ReconciliationStatus.ABORTED,
                plan=current_plan,
                reason=reason,
            )

        if not await transaction.verify_exclusive(
            event_id
        ):
            return EventReconciliationResult(
                event_id=event_id,
                status=ReconciliationStatus.ABORTED,
                plan=current_plan,
                reason="POSTGRES_EVENT_LOCK_LOST",
            )

        publication = await self._writer.publish(
            lease,
            current_snapshot,
            current_plan,
            cycle=cycle,
            capacity=current_stock.capacity,
            required_cycles=self._config.required_cycles,
        )

        if publication is not ReconcileStockResult.PUBLISHED:
            return EventReconciliationResult(
                event_id=event_id,
                status=ReconciliationStatus.ABORTED,
                plan=current_plan,
                reason=publication.name,
            )

        return EventReconciliationResult(
            event_id=event_id,
            status=(
                ReconciliationStatus.REBUILT
                if current_snapshot.available is None
                else ReconciliationStatus.CORRECTED
            ),
            plan=current_plan,
            confirmations=confirmations,
        )

    async def reconcile_event(
        self,
        event_id: UUID,
        *,
        run_id: str,
        cycle: CycleLease | None,
        rebuilding: bool,
    ) -> EventReconciliationResult:
        if cycle is None and not rebuilding:
            raise ValueError(
                "Reconciliation requires a cycle."
            )

        if cycle is not None and cycle.run_id != run_id:
            raise ValueError(
                "Cycle and server identities differ."
            )

        processed: EventReconciliationResult | None = None

        try:
            async with self._persistence.transaction() as tx:
                acquired = await tx.try_acquire_exclusive(
                    event_id
                )

                if not acquired:
                    return EventReconciliationResult(
                        event_id=event_id,
                        status=ReconciliationStatus.BUSY,
                        reason="POSTGRES_EVENT_LOCK_BUSY",
                    )

                result, lease = (
                    await self._coordination.acquire_event(
                        event_id=event_id,
                        run_id=run_id,
                        ttl_seconds=(
                            self._config.lease_ttl_seconds
                        ),
                        rebuilding=rebuilding,
                    )
                )

                if (
                    result is not AcquireLeaseResult.ACQUIRED
                    or lease is None
                ):
                    return EventReconciliationResult(
                        event_id=event_id,
                        status=(
                            ReconciliationStatus.BUSY
                            if result is AcquireLeaseResult.BUSY
                            else ReconciliationStatus.ABORTED
                        ),
                        reason=result.name,
                    )

                try:
                    if not await tx.verify_exclusive(
                        event_id
                    ):
                        return EventReconciliationResult(
                            event_id=event_id,
                            status=ReconciliationStatus.ABORTED,
                            reason="POSTGRES_EVENT_LOCK_LOST",
                        )

                    processed = await self._process(
                        tx,
                        lease,
                        cycle,
                    )

                    return processed

                finally:
                    await self._release_event(lease)

        except Exception:
            if processed is not None:
                if processed.status in (
                    ReconciliationStatus.CORRECTED,
                    ReconciliationStatus.REBUILT,
                ):
                    logger.exception(
                        "Redis publication confirmed but "
                        "reconciliation cleanup failed: event=%s",
                        event_id,
                    )

                    return replace(
                        processed,
                        cleanup_failed=True,
                        reason="CLEANUP_FAILED_AFTER_PUBLICATION",
                    )

            logger.exception(
                "Event reconciliation failed: event=%s",
                event_id,
            )

            return EventReconciliationResult(
                event_id=event_id,
                status=ReconciliationStatus.FAILED,
                reason="RECONCILIATION_FAILURE",
            )

    async def rebuild_event(
        self,
        event_id: UUID,
    ) -> EventReconciliationResult:
        try:
            run_id = await self._inventory.get_run_id()

        except Exception:
            logger.exception(
                "Redis identity lookup failed during rebuild."
            )

            return EventReconciliationResult(
                event_id=event_id,
                status=ReconciliationStatus.FAILED,
                reason="REDIS_IDENTITY_UNAVAILABLE",
            )

        return await self.reconcile_event(
            event_id,
            run_id=run_id,
            cycle=None,
            rebuilding=True,
        )

    async def run_cycle(
        self,
    ) -> CycleReconciliationResult:
        try:
            run_id = await self._inventory.get_run_id()

            result, cycle = (
                await self._coordination.acquire_cycle(
                    run_id=run_id,
                    ttl_seconds=self._config.lease_ttl_seconds,
                )
            )

        except Exception:
            logger.exception(
                "Reconciliation cycle acquisition failed."
            )

            return CycleReconciliationResult(
                acquired=False,
                reason="CYCLE_ACQUISITION_FAILURE",
            )

        if (
            result is not AcquireLeaseResult.ACQUIRED
            or cycle is None
        ):
            return CycleReconciliationResult(
                acquired=False,
                reason=result.name,
            )

        results = []
        reason = None

        try:
            event_ids = (
                await self._persistence.list_event_ids()
            )

            for event_id in sorted(set(event_ids)):
                event_result = await self.reconcile_event(
                    event_id,
                    run_id=run_id,
                    cycle=cycle,
                    rebuilding=False,
                )

                results.append(event_result)

                if event_result.reason in (
                    "LEASE_LOST",
                    "STALE_GENERATION",
                ):
                    reason = event_result.reason
                    break

        except Exception:
            logger.exception(
                "Reconciliation cycle failed: sequence=%s",
                cycle.sequence,
            )

            reason = "CYCLE_FAILURE"

        finally:
            await self._release_cycle(cycle)

        return CycleReconciliationResult(
            acquired=True,
            sequence=cycle.sequence,
            events=tuple(results),
            reason=reason,
        )
