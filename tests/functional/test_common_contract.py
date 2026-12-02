"""Additional public contract checks shared by A/B/C."""
from uuid import uuid4
import pytest
from shared.payment.simulator import PaymentOutcome
from tests.client.payment_outcome import find_payment_key
from tests.client.purchase_flow import complete_purchase

pytestmark=pytest.mark.all


def event_payload(capacity=100):
    return dict(name='C10 event',description='Common contract',event_date='2030-01-01T00:00:00Z',capacity=capacity,price='10.25')


def test_create_then_exact_purchase(scenario_client):
    response=scenario_client.create_event(event_payload())
    assert response.status_code==201,response.text
    event=response.json()
    key=find_payment_key('c10-exact-limit',PaymentOutcome.APPROVED)
    result=complete_purchase(scenario_client,event['id'],100,key)
    assert result.reservation['status']=='CONFIRMED'
    assert result.reservation['total_amount']=='1025.00'
    assert len(result.tickets)==100
    assert scenario_client.get_event(event['id']).json()['available_quantity']==0
    rejected=scenario_client.purchase(event['id'],1,'c10-no-stock-01')
    assert rejected.status_code==409 and rejected.json()['error']['code']=='OUT_OF_STOCK'
    payment=scenario_client.get_reservation_payment(result.reservation['reservation_id'])
    assert payment.status_code==200
    assert scenario_client.get_payment(payment.json()['id']).json()==payment.json()
    for ticket in (result.tickets[0],result.tickets[-1]):
        lookup=scenario_client.get_ticket(ticket['id'])
        assert lookup.status_code==200 and lookup.json()==ticket


def test_event_pagination(scenario_client,seeded_events):
    all_events=scenario_client.list_events(limit=3,offset=0)
    page=scenario_client.list_events(limit=1,offset=1)
    assert all_events.status_code==page.status_code==200
    items=all_events.json()['items']
    assert len(items)==3 and {e['id'] for e in items}=={e['id'] for e in seeded_events}
    assert page.json()['items']==items[1:2]


def test_not_found_contract(scenario_client):
    missing=str(uuid4())
    for response,code in [(scenario_client.get_event(missing),'EVENT_NOT_FOUND'),(scenario_client.get_reservation(missing),'RESERVATION_NOT_FOUND'),(scenario_client.cancel_reservation(missing),'RESERVATION_NOT_FOUND'),(scenario_client.get_payment(missing),'PAYMENT_NOT_FOUND'),(scenario_client.get_reservation_payment(missing),'PAYMENT_NOT_FOUND'),(scenario_client.get_ticket(missing),'TICKET_NOT_FOUND'),(scenario_client.purchase(missing,1,'c10-missing-event'),'EVENT_NOT_FOUND')]:
        assert response.status_code==404,response.text
        assert response.json()['error']['code']==code
    response=scenario_client.get_reservation_tickets(missing)
    assert response.status_code==200 and response.json()==[]


@pytest.mark.parametrize('key',[None,'short','x'*65])
def test_invalid_idempotency_header(scenario_client,seeded_events,key):
    headers={} if key is None else {'Idempotency-Key':key}
    response=scenario_client.request('POST','purchases',headers=headers,json={'event_id':seeded_events[0]['id'],'quantity':1})
    assert response.status_code==422 and response.json()['error']['code']=='VALIDATION_ERROR'


def test_error_envelope_and_request_id(scenario_client):
    for supplied in (None,str(uuid4())):
        headers={'Content-Type':'application/json','Idempotency-Key':'c10-bad-body'}
        if supplied: headers['X-Request-Id']=supplied
        response=scenario_client.request('POST','purchases',headers=headers,content=b'{')
        assert response.status_code==422,response.text
        body=response.json()
        assert body['error']['code']=='VALIDATION_ERROR'
        assert isinstance(body['error']['message'],str)
        assert body['request_id']==response.headers['X-Request-Id']
        if supplied: assert body['request_id']==supplied


@pytest.mark.ab_only
def test_payment_on_terminal_without_existing_payment(scenario_client,seeded_events):
    r=scenario_client.reserve(seeded_events[0]['id'],1,'c10-terminal-payment')
    assert r.status_code==201
    rid=r.json()['reservation_id']
    assert scenario_client.cancel_reservation(rid).status_code==200
    response=scenario_client.create_payment(rid)
    assert response.status_code==409 and response.json()['error']['code']=='INVALID_STATE_TRANSITION'


@pytest.mark.ab_only
def test_ab_expired_payment_rejected_before_sweeper(scenario_client,seeded_events,database):
    # Wait for the real SQL clock to reach the deadline. The normal 10s grace
    # provides a window for the payment path before the sweeper.
    key=find_payment_key('c10-ab-late-payment',PaymentOutcome.APPROVED)
    response=scenario_client.reserve(seeded_events[0]['id'],2,key)
    assert response.status_code==201
    rid=response.json()['reservation_id']
    from time import monotonic,sleep
    deadline=monotonic()+70
    while monotonic()<deadline:
        with database() as conn:
            expired=conn.execute("SELECT clock_timestamp() >= expires_at FROM reservations WHERE id=%s",(rid,)).fetchone()[0]
        if expired: break
        sleep(.1)
    else: pytest.fail('SQL expiration not observed')
    response=scenario_client.create_payment(rid)
    assert response.status_code==201,response.text
    assert response.json()['status']=='REJECTED'
    r=scenario_client.get_reservation(rid).json()
    assert r['status']=='CANCELLED' and r['cancel_reason']=='EXPIRED'
    assert scenario_client.get_reservation_tickets(rid).json()==[]
    assert scenario_client.get_event(seeded_events[0]['id']).json()['available_quantity']==20


@pytest.mark.ab_only
@pytest.mark.short_expiration
def test_ab_confirmed_survives_expirer(scenario_client,seeded_events,database):
    from time import monotonic,sleep
    r=complete_purchase(scenario_client,seeded_events[0]['id'],2,find_payment_key('c10-ab-confirmed-expiry',PaymentOutcome.APPROVED))
    assert r.reservation['status']=='CONFIRMED'
    rid=r.reservation['reservation_id']
    deadline=monotonic()+15
    while monotonic()<deadline:
        with database() as conn:
            expired=conn.execute("SELECT clock_timestamp() >= expires_at + interval '3 seconds' FROM reservations WHERE id=%s",(rid,)).fetchone()[0]
        if expired: break
        sleep(.1)
    else: pytest.fail('Expiration observation deadline exceeded')
    assert scenario_client.get_reservation(rid).json()['status']=='CONFIRMED'
    assert scenario_client.get_reservation_tickets(rid).json()==r.tickets
