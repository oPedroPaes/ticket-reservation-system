"""Host-side correlation of local database snapshots, never cross-service SQL."""
import json
import re
from collections import Counter, defaultdict
from datetime import timedelta
from decimal import Decimal
from uuid import UUID

from shared.idempotency.reservation_id import calculate_request_hash, generate_reservation_id
from shared.messaging.envelope import decode_event
from shared.messaging.exceptions import PermanentMessageError
from shared.messaging.routing import routing_key_for

DESTINATION = {"reservation.created": "payment", "reservation.cancelled": "payment",
               "reservation.confirmed": "ticket", "payment.approved": "reservation",
               "payment.rejected": "reservation"}


def evaluate(data, checked_at, grace_seconds, interval_seconds):
    from ops.verify_invariants import evaluate_events, RESERVATION_STATUSES, CANCEL_REASONS
    res, pay, tic = (data[k] for k in ("reservation", "payment", "ticket"))
    events, reservations = ({r["id"]: r for r in res[t]} for t in ("events", "reservations"))
    payments, tickets, idempotencies, tombstones = (pay["payments"], tic["tickets"], res["idempotency_keys"], pay["cancelled_reservations"])
    violations, cross = [], []

    def issue(code, *, deferred=False, **fields):
        (cross if deferred else violations).append({"code": code, **{k: str(v) if isinstance(v, (UUID, Decimal)) else v for k, v in fields.items()}})

    groups = defaultdict(list)
    ticket_groups = defaultdict(list)
    idem_groups = defaultdict(list)
    tomb_map = {r["reservation_id"]: r for r in tombstones}
    committed, active, issued = Counter(), Counter(), Counter()
    status_counts, reason_counts = dict.fromkeys(RESERVATION_STATUSES, 0), dict.fromkeys(CANCEL_REASONS, 0)
    expired = []
    threshold = checked_at - timedelta(seconds=grace_seconds + interval_seconds)
    for rid, r in reservations.items():
        status, reason, qty, eid = r["status"], r["cancel_reason"], r["quantity"], r["event_id"]
        status_counts[status] = status_counts.get(status, 0) + 1
        if status == "CANCELLED" and reason is not None:
            reason_counts[reason] = reason_counts.get(reason, 0) + 1
        if eid not in events:
            issue("RESERVATION_EVENT_NOT_FOUND", reservation_id=rid)
        elif r["total_amount"] != events[eid]["price"] * qty:
            issue("RESERVATION_AMOUNT_MISMATCH", reservation_id=rid)
        if not 1 <= qty <= 100:
            issue("INVALID_RESERVATION_QUANTITY", reservation_id=rid)
        if status not in RESERVATION_STATUSES:
            issue("INVALID_RESERVATION_STATUS", reservation_id=rid)
        if (status == "CANCELLED" and reason not in CANCEL_REASONS) or (status != "CANCELLED" and reason is not None):
            issue("INVALID_CANCEL_REASON", reservation_id=rid)
        if r["expires_at"] <= r["created_at"]:
            issue("INVALID_EXPIRATION", reservation_id=rid)
        if status in ("CONFIRMED", "PENDING_PAYMENT"):
            committed[eid] += qty
        if status == "PENDING_PAYMENT":
            if r["expires_at"] > checked_at:
                active[eid] += qty
            if r["expires_at"] < threshold:
                expired.append(rid)
                issue("EXPIRED_PENDING", reservation_id=rid, expires_at=r["expires_at"].isoformat())
            issue("PENDING_SAGA", reservation_id=rid)
    for p in payments:
        rid = p["reservation_id"]
        groups[rid].append(p)
        r = reservations.get(rid)
        if p["status"] not in ("APPROVED", "REJECTED"):
            issue("INVALID_PAYMENT_STATUS", payment_id=p["id"])
        if r is None:
            issue("PAYMENT_RESERVATION_NOT_FOUND", deferred=True, payment_id=p["id"])
            continue
        if p["amount"] != r["total_amount"]:
            issue("PAYMENT_AMOUNT_MISMATCH", deferred=True, payment_id=p["id"], reservation_id=rid)
        if p["processed_at"] is None or p["processed_at"] < r["created_at"]:
            issue("INVALID_PAYMENT_TIMESTAMP", deferred=True, payment_id=p["id"])
        if p["status"] == "APPROVED" and p["processed_at"] is not None and p["processed_at"] >= r["expires_at"]:
            issue("LATE_PAYMENT_APPROVAL", deferred=True, payment_id=p["id"])
        if p["status"] == "APPROVED" and r["status"] != "CONFIRMED":
            issue("APPROVED_PAYMENT_WITHOUT_CONFIRMATION", deferred=True, reservation_id=rid)
        if p["status"] == "REJECTED" and r["status"] != "CANCELLED":
            issue("REJECTED_PAYMENT_WITHOUT_CANCELLATION", deferred=True, reservation_id=rid)
    for rid, rows in groups.items():
        if len(rows) != 1:
            issue("DUPLICATE_PAYMENT", reservation_id=rid, count=len(rows))
    codes, sequences = Counter(), Counter()
    for t in tickets:
        rid, eid = t["reservation_id"], t["event_id"]
        ticket_groups[rid].append(t)
        codes[t["validation_code"]] += 1
        sequences[rid, t["sequence_number"]] += 1
        if t["status"] == "ISSUED":
            issued[eid] += 1
        else:
            issue("INVALID_TICKET_STATUS", ticket_id=t["id"])
        if not re.fullmatch(r"[A-Z2-7]{16}", t["validation_code"] or ""):
            issue("INVALID_TICKET_CODE", ticket_id=t["id"])
        if eid not in events:
            issue("TICKET_EVENT_NOT_FOUND", deferred=True, ticket_id=t["id"])
        r = reservations.get(rid)
        if r is None:
            issue("TICKET_RESERVATION_NOT_FOUND", deferred=True, ticket_id=t["id"])
        else:
            if eid != r["event_id"]:
                issue("TICKET_EVENT_MISMATCH", deferred=True, ticket_id=t["id"])
            if not 1 <= t["sequence_number"] <= r["quantity"]:
                issue("INVALID_TICKET_SEQUENCE", deferred=True, ticket_id=t["id"])
    for code, n in codes.items():
        if n > 1:
            issue("DUPLICATE_TICKET_CODE", validation_code=code, count=n)
    for (rid, seq), n in sequences.items():
        if n > 1:
            issue("DUPLICATE_TICKET_SEQUENCE", reservation_id=rid, sequence_number=seq, count=n)
    for row in idempotencies:
        rid = row["reservation_id"]
        idem_groups[rid].append(row)
        if not re.fullmatch(r"[0-9a-f]{64}", row["request_hash"] or ""):
            issue("INVALID_IDEMPOTENCY_HASH", reservation_id=rid)
        r = reservations.get(rid)
        if r is None:
            issue("IDEMPOTENCY_RESERVATION_NOT_FOUND", reservation_id=rid)
            continue
        try:
            if generate_reservation_id(row["key"]) != rid:
                issue("IDEMPOTENCY_ID_MISMATCH", reservation_id=rid)
            if calculate_request_hash(r["event_id"], r["quantity"]) != row["request_hash"]:
                issue("IDEMPOTENCY_HASH_MISMATCH", reservation_id=rid)
        except ValueError:
            issue("INVALID_IDEMPOTENCY_EVIDENCE", reservation_id=rid)
    routes = Counter()
    rejection_reasons = defaultdict(list)
    outbox_ids = set()
    published = []
    pending = []
    inbox = {role: {r["message_id"] for r in data[role]["processed_events"]} for role in data}
    for role in ("reservation", "payment"):
        for row in data[role]["outbox_events"]:
            rid, mid, route = row["aggregate_id"], row["message_id"], row["routing_key"]
            routes[rid, route] += 1
            if mid in outbox_ids:
                issue("DUPLICATE_OUTBOX_MESSAGE", message_id=mid)
            outbox_ids.add(mid)
            if rid not in reservations:
                issue("OUTBOX_AGGREGATE_NOT_FOUND", deferred=True, message_id=mid)
            try:
                event = decode_event(json.dumps(row["payload"]).encode())
                if (event.message_id != mid or event.aggregate_id != rid or routing_key_for(event) != route
                        or route not in DESTINATION or not route.startswith(role + ".")):
                    raise ValueError("Envelope metadata mismatch")
                payload = row["payload"]["payload"]
                r = reservations.get(rid)
                if r is not None:
                    if route in ("reservation.created", "reservation.confirmed"):
                        if payload["event_id"] != str(r["event_id"]) or payload["quantity"] != r["quantity"]:
                            issue("OUTBOX_RESERVATION_PAYLOAD_MISMATCH", message_id=mid)
                    if route == "reservation.created" and Decimal(payload["total_amount"]) != r["total_amount"]:
                        issue("OUTBOX_AMOUNT_MISMATCH", message_id=mid)
                    if route == "reservation.cancelled" and payload["cancel_reason"] != r["cancel_reason"]:
                        issue("OUTBOX_CANCEL_REASON_MISMATCH", message_id=mid)
                    if route == "payment.rejected":
                        rejection_reasons[rid].append(payload["reason"])
                    if route == "payment.approved" and not any(str(p["id"]) == payload["payment_id"] for p in groups[rid]):
                        issue("OUTBOX_PAYMENT_ID_MISMATCH", deferred=True, message_id=mid)
            except (ValueError, TypeError, KeyError, RuntimeError, PermanentMessageError):
                issue("INVALID_OUTBOX_ENVELOPE", message_id=mid)
            if row["published_at"] is None:
                pending.append((role, row))
            elif route in DESTINATION:
                published.append((mid, DESTINATION[route]))
    for mid, dest in published:
        if mid not in inbox[dest]:
            issue("MISSING_DESTINATION_INBOX", deferred=True, message_id=mid, destination=dest)
    for rid, r in reservations.items():
        status, reason = r["status"], r["cancel_reason"]
        p = groups[rid]
        if len(idem_groups[rid]) != 1:
            issue("INVALID_IDEMPOTENCY_COUNT", reservation_id=rid, count=len(idem_groups[rid]))
        expected = r["quantity"] if status == "CONFIRMED" else 0
        if len(ticket_groups[rid]) != expected:
            issue("INVALID_TICKET_COUNT", deferred=True, reservation_id=rid, expected_count=expected, actual_count=len(ticket_groups[rid]))
        if status == "CONFIRMED" and (len(p) != 1 or p[0]["status"] != "APPROVED"):
            issue("CONFIRMED_WITHOUT_APPROVED_PAYMENT", deferred=True, reservation_id=rid)
        if status == "CANCELLED" and reason in ("PAYMENT_REJECTED", "PAYMENT_ERROR") and (len(p) != 1 or p[0]["status"] != "REJECTED"):
            issue("MISSING_REJECTED_PAYMENT", deferred=True, reservation_id=rid)
        cancel_count = routes[rid, "reservation.cancelled"]
        expected_cancel = int(status == "CANCELLED" and reason == "USER_REQUEST")
        if status == "CANCELLED" and reason == "EXPIRED":
            # EXPIRED from PaymentRejected does not emit ReservationCancelled.
            expected_cancel = int(not routes[rid, "payment.rejected"] or cancel_count > 0)
        if routes[rid, "reservation.created"] != 1 or routes[rid, "reservation.confirmed"] != int(status == "CONFIRMED") or cancel_count != expected_cancel:
            issue("INVALID_RESERVATION_OUTBOX_COUNT", deferred=True, reservation_id=rid)
        if cancel_count:
            if rid not in tomb_map:
                issue("MISSING_TOMBSTONE", deferred=True, reservation_id=rid)
        elif rid in tomb_map:
            issue("TOMBSTONE_WITHOUT_CANCELLATION_EVENT", deferred=True, reservation_id=rid)
        approved_count, rejected_count = routes[rid, "payment.approved"], routes[rid, "payment.rejected"]
        if approved_count + rejected_count > 1:
            issue("INVALID_PAYMENT_OUTBOX_COUNT", deferred=True, reservation_id=rid)
        if approved_count + rejected_count and len(p) != 1:
            issue("PAYMENT_RESULT_WITHOUT_PAYMENT", deferred=True, reservation_id=rid)
        if status == "CONFIRMED" and approved_count != 1:
            issue("MISSING_PAYMENT_APPROVED_EVENT", deferred=True, reservation_id=rid)
        if status == "CANCELLED" and not cancel_count:
            if not p or rejected_count != 1:
                issue("MISSING_PAYMENT_REJECTED_EVENT", deferred=True, reservation_id=rid)
            elif rejection_reasons[rid] != [reason]:
                issue("PAYMENT_REJECTED_REASON_MISMATCH", deferred=True, reservation_id=rid)
    for rid, tomb in tomb_map.items():
        r = reservations.get(rid)
        if r is None:
            issue("ORPHAN_TOMBSTONE", deferred=True, reservation_id=rid)
        elif r["status"] != "CANCELLED" or r["cancel_reason"] != tomb["cancel_reason"] or tomb["cancel_reason"] not in ("USER_REQUEST", "EXPIRED"):
            issue("INVALID_TOMBSTONE_REASON", deferred=True, reservation_id=rid)
        if any(p["status"] == "APPROVED" for p in groups[rid]):
            issue("TOMBSTONE_WITH_APPROVED_PAYMENT", deferred=True, reservation_id=rid)
    metrics, event_violations = evaluate_events([
        {"event_id": str(eid), "capacity": e["capacity"], "available_quantity": e["available_quantity"],
         "committed_quantity": committed[eid], "active_pending_quantity": active[eid], "issued_tickets": issued[eid]}
        for eid, e in sorted(events.items())])
    violations.extend(event_violations)
    pending_counts = Counter(role for role, _ in pending)
    age = max((max(0.0, (checked_at - r["created_at"]).total_seconds()) for _, r in pending), default=None)
    report = {"scenario": "C", "checked_at": checked_at.isoformat(), "expiration_grace_seconds": grace_seconds,
              "expirer_interval_seconds": interval_seconds, "expiration_threshold_seconds": grace_seconds + interval_seconds,
              "overbooking": sum(e["overbooking"] for e in metrics), "unsold_temporarily": sum(e["unsold_temporarily"] for e in metrics),
              "drift": None, "expired_pending": len(expired), "status_counts": status_counts, "cancel_reason_counts": reason_counts,
              "counts": {"events": len(events), "reservations": len(reservations), "idempotency_keys": len(idempotencies), "payments": len(payments), "tickets": len(tickets)},
              "events": metrics, "violations": violations, "dlq_messages": None, "unroutable_messages": None}
    return report, cross, {"outbox_pending": len(pending), "outbox_pending_by_service": {role: pending_counts[role] for role in ("reservation", "payment")}, "oldest_pending_age_seconds": age,
                           "inbox_counts": {role: len(ids) for role, ids in inbox.items()}}
