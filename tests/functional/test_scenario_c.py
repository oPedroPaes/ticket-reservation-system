"""Functional cases requiring deterministic control of C workers."""
import asyncio
import json
from time import monotonic, sleep
from uuid import UUID
import aio_pika
import pytest
from shared.messaging.envelope import decode_event
from shared.messaging.publisher import ConfirmedPublisher
from shared.messaging.routing import validate_routing_key
from shared.payment.simulator import PaymentOutcome
from tests.client.payment_outcome import find_payment_key
from tests.client.purchase_flow import wait_for_terminal, complete_purchase
from tests.client.routing import RoutingError

pytestmark=pytest.mark.c_only


def buy_pending(client,event,qty,label):
    key=find_payment_key(label,PaymentOutcome.APPROVED)
    response=client.purchase(event['id'],qty,key)
    assert response.status_code==202,response.text
    r=response.json()
    assert r['status']=='PENDING_PAYMENT'
    return r,key


def assert_cancelled(client,r,reason,capacity):
    rid=r['reservation_id']
    current=client.get_reservation(rid)
    assert current.status_code==200
    assert current.json()['status']=='CANCELLED' and current.json()['cancel_reason']==reason
    p=client.get_reservation_payment(rid)
    assert p.status_code in (200,404)
    if p.status_code==200: assert p.json()['status']=='REJECTED'
    else: assert p.json()['error']['code']=='PAYMENT_NOT_FOUND'
    t=client.get_reservation_tickets(rid)
    assert t.status_code==200 and t.json()==[]
    assert client.get_event(r['event_id']).json()['available_quantity']==capacity


def test_c_contract_routes(scenario_client):
    assert len(scenario_client.health_all())==3
    assert all(r.status_code==200 and r.json()['status']=='healthy' for r in scenario_client.health_all().values())
    for route in ('reservations','payments'):
        with pytest.raises(RoutingError): scenario_client.url(route)
    for role,path in [('reservation','/api/reservations'),('payment','/api/payments')]:
        base=scenario_client.router.service_urls()[role]
        response=scenario_client.http.post(base+path,json={})
        assert response.status_code in (404,405),response.text
        assert response.json()['error']['code'] in ('ROUTE_NOT_FOUND','METHOD_NOT_ALLOWED')


def test_c_pending_replay_and_cancel(scenario_client,seeded_events,test_stack,invariant_report):
    event=seeded_events[0]
    with test_stack.worker_paused('payment'):
        r,key=buy_pending(scenario_client,event,4,'c10-pending-cancel')
        rid=r['reservation_id']
        assert scenario_client.get_event(event['id']).json()['available_quantity']==16
        p=scenario_client.get_reservation_payment(rid)
        assert p.status_code==404 and p.json()['error']['code']=='PAYMENT_NOT_FOUND'
        replay=scenario_client.purchase(event['id'],4,key)
        assert replay.status_code==200 and replay.headers['Idempotent-Replayed']=='true'
        assert replay.json()==r
        cancelled=scenario_client.cancel_reservation(rid)
        assert cancelled.status_code==200 and cancelled.json()['cancel_reason']=='USER_REQUEST'
        repeat=scenario_client.cancel_reservation(rid)
        assert repeat.status_code==409 and repeat.json()['error']['code']=='INVALID_STATE_TRANSITION'
    report=invariant_report()
    assert report['counts']['reservations']==report['counts']['idempotency_keys']==1
    assert report['counts']['tickets']==0
    assert_cancelled(scenario_client,r,'USER_REQUEST',20)


@pytest.mark.short_expiration
def test_c_abandoned_purchase_expires(scenario_client,seeded_events,test_stack,invariant_report):
    with test_stack.worker_paused('payment'):
        r,_=buy_pending(scenario_client,seeded_events[0],5,'c10-abandoned')
        expired=wait_for_terminal(scenario_client,r,deadline=monotonic()+15)
        assert expired['status']=='CANCELLED' and expired['cancel_reason']=='EXPIRED'
        assert scenario_client.get_event(r['event_id']).json()['available_quantity']==20
        assert scenario_client.get_reservation_payment(r['reservation_id']).status_code==404
    invariant_report()
    assert_cancelled(scenario_client,r,'EXPIRED',20)


def publish_created(test_stack, rid):
    """Publish the committed Outbox event while the relay is stopped."""

    with test_stack.connect("reservation") as conn:
        row = conn.execute(
            """
            SELECT message_id, routing_key, payload
            FROM outbox_events
            WHERE aggregate_id = %s
              AND routing_key = %s
            """,
            (UUID(rid), "reservation.created"),
        ).fetchone()

    assert row is not None

    message_id, routing, payload = row

    event = decode_event(
        json.dumps(
            payload,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
    )

    assert event.message_id == message_id
    assert event.aggregate_id == UUID(rid)
    assert event.event_type == "ReservationCreated"

    validate_routing_key(event, routing)

    async def send():
        port = test_stack.target.ports["rabbitmq"][5672]

        connection = await aio_pika.connect(
            f"amqp://ops_user:ops_local@127.0.0.1:{port}/scenario-c"
        )

        async with connection:
            channel = await connection.channel(
                publisher_confirms=True,
                on_return_raises=True,
            )

            publisher = ConfirmedPublisher(
                channel,
                service_name="reservation-service",
            )

            await publisher.publish_event(event)

    test_stack.env.check_identity()
    asyncio.run(send())


def wait_approved(client,rid,timeout=10):
    deadline=monotonic()+timeout
    while monotonic()<deadline:
        response=client.get_reservation_payment(rid)
        if response.status_code==200:
            assert response.json()['status']=='APPROVED',response.text
            return
        assert response.status_code==404,response.text
        sleep(.05)
    pytest.fail('Payment did not reach APPROVED with reservation worker paused')


def test_c_cancel_after_payment_before_confirmation(scenario_client,seeded_events,test_stack,invariant_report):
    with test_stack.worker_paused('reservation'):
        r,_=buy_pending(scenario_client,seeded_events[0],3,'c10-approved-cancel')
        rid=r['reservation_id']
        publish_created(test_stack,rid)
        wait_approved(scenario_client,rid)
        assert scenario_client.get_reservation(rid).json()['status']=='PENDING_PAYMENT'
        assert scenario_client.cancel_reservation(rid).status_code==200
    invariant_report()
    assert_cancelled(scenario_client,r,'USER_REQUEST',20)
    assert scenario_client.get_reservation_payment(rid).json()['status']=='REJECTED'


@pytest.mark.short_expiration
def test_c_late_approval_cannot_confirm(scenario_client,seeded_events,test_stack,invariant_report):
    with test_stack.worker_paused('reservation'):
        r,_=buy_pending(scenario_client,seeded_events[0],3,'c10-late-approved')
        rid=r['reservation_id']
        publish_created(test_stack,rid)
        wait_approved(scenario_client,rid)
        deadline=monotonic()+12
        while monotonic()<deadline:
            with test_stack.connect('reservation') as conn:
                expired=conn.execute('SELECT clock_timestamp() >= expires_at FROM reservations WHERE id=%s',(UUID(rid),)).fetchone()[0]
            if expired: break
            sleep(.05)
        else: pytest.fail('SQL expiration not observed')
        assert scenario_client.get_reservation(rid).json()['status']=='PENDING_PAYMENT'
    invariant_report()
    assert_cancelled(scenario_client,r,'EXPIRED',20)
    assert scenario_client.get_reservation_payment(rid).json()['status']=='REJECTED'


@pytest.mark.short_expiration
def test_c_confirmed_survives_expirer(scenario_client,seeded_events,test_stack):
    event=seeded_events[0]
    result=complete_purchase(scenario_client,event['id'],2,find_payment_key('c10-confirmed-expiry',PaymentOutcome.APPROVED))
    assert result.reservation['status']=='CONFIRMED'
    rid=result.reservation['reservation_id']
    deadline=monotonic()+15
    while monotonic()<deadline:
        with test_stack.connect('reservation') as conn:
            expired=conn.execute("SELECT clock_timestamp() >= expires_at + interval '3 seconds' FROM reservations WHERE id=%s",(UUID(rid),)).fetchone()[0]
        if expired: break
        sleep(.1)
    else: pytest.fail('Expiration observation deadline exceeded')
    assert scenario_client.get_reservation(rid).json()['status']=='CONFIRMED'
    assert scenario_client.get_reservation_tickets(rid).json()==result.tickets
