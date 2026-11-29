# Centralização das chaves Redis

from uuid import UUID

def available_key(event_id: UUID) -> str:
    return f"event:{event_id}:available"


def holds_key(event_id: UUID) -> str:
    return f"holds:{event_id}"


def reserved_key(reservation_id: UUID) -> str:
    return f"reserved:{reservation_id}"


def released_key(reservation_id: UUID) -> str:
    return f"released:{reservation_id}"


def rebuilding_key(event_id: UUID) -> str:
    return f"rebuilding:{event_id}"


def metadata_key(event_id: UUID) -> str:
    return f"event:{event_id}:meta"


def release_pending_key(reservation_id: UUID) -> str:
    return f"release_pending:{reservation_id}"


def reconciling_key(event_id: UUID) -> str:
    return f"reconciling:{event_id}"


def reconcile_observation_key(event_id: UUID) -> str:
    return f"reconcile_observation:{event_id}"


RECONCILER_CYCLE_KEY = "reconciler:cycle"

RECONCILER_SEQUENCE_KEY = "reconciler:sequence"

RECONCILER_NEXT_CYCLE_KEY = "reconciler:next_cycle_at"
