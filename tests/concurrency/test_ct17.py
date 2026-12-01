"""CT-17 additional deterministic contention cases (correctness, not benchmark)."""
import asyncio
import json
from collections import Counter
from uuid import uuid4
import pytest
from shared.payment.simulator import PaymentOutcome
from shared.idempotency.reservation_id import generate_reservation_id
from tests.client.payment_outcome import find_payment_key
from tests.concurrency.test_concurrency import parallel_requests

pytestmark=pytest.mark.all


def create_event(client,capacity):
    r=client.create_event(dict(name=f'CT17 {uuid4()}',description='Concurrency fixture',event_date='2030-01-01T00:00:00Z',capacity=capacity,price='10.00'))
    assert r.status_code==201,r.text
    return r.json()


def request(client,event,quantity,key):
    return ('POST',client.url('purchases'),{'json':{'event_id':event['id'],'quantity':quantity},'headers':{'Idempotency-Key':key}})


def validate_responses(
    client,
    responses,
    *,
    duplicates=False,
    technical_errors=None,
):
    new=202 if client.scenario=='C' else 201
    created=[]
    for response in responses:
        if response.status_code==new:
            assert response.json()['status']==('PENDING_PAYMENT' if new==202 else 'CONFIRMED')
            created.append(response.json())
        elif duplicates and response.status_code==200:
            assert response.headers['Idempotent-Replayed']=='true'
        elif response.status_code==409:
            allowed={'REQUEST_IN_PROGRESS'} if duplicates else {'OUT_OF_STOCK'}
            assert response.json()['error']['code'] in allowed,response.text
        elif response.status_code == 503 and technical_errors is not None:
            body = response.json()
            error = body["error"]

            assert error["code"] == "SERVICE_UNAVAILABLE", body
            assert error["reason"] == "DB_UNAVAILABLE", body
            assert body.get("request_id"), body
            assert error.get("message"), body

            technical_errors.append({
                "status_code": response.status_code,
                "reason": error["reason"],
                "request_id": body["request_id"],
            })
        else:
            pytest.fail(f'Unexpected response: {response.status_code} {response.text}')
    return created


def check_counts(report,reservations,tickets):
    assert report['overbooking']==0 and report['violations']==[]
    counts=report['counts']
    assert counts['reservations']==counts['idempotency_keys']==counts['payments']==reservations
    assert counts['tickets']==tickets


@pytest.mark.parametrize('capacity,number',[(100,500),(50,50)],ids=['C01-excess','C08-exact'])
async def test_stock_contention(scenario_client,invariant_report,capacity,number):
    event=create_event(scenario_client,capacity)
    reqs=[request(scenario_client,event,1,find_payment_key(f'ct17-stock-{i}',PaymentOutcome.APPROVED)) for i in range(number)]
    responses=await parallel_requests(scenario_client,reqs)

    assert len(responses) == number

    # C-01 separates technical rejection from business rejection.
    # C-08 retains the strict healthy-environment criterion.
    technical_errors = [] if number > capacity else None

    created = validate_responses(
        scenario_client,
        responses,
        technical_errors=technical_errors,
    )

    summary = {
        "scenario": scenario_client.scenario,
        "case": "C01-excess" if number > capacity else "C08-exact",
        "requests": number,
        "capacity": capacity,
        "accepted": len(created),
        "out_of_stock": sum(
            r.status_code == 409 for r in responses
        ),
        "technical_errors": len(technical_errors or []),
        "technical_error_details": technical_errors or [],
        "availability_errors_observed": bool(technical_errors),
    }

    print(
        "[CT17 RESULT] " + json.dumps(summary, sort_keys=True),
        flush=True,
    )

    assert (
        summary["accepted"]
        + summary["out_of_stock"]
        + summary["technical_errors"]
        == number
    )

    assert len(created)==capacity
    assert len({r['reservation_id'] for r in created})==capacity
    report=await asyncio.to_thread(invariant_report)
    check_counts(report,capacity,capacity)
    assert scenario_client.get_event(event['id']).json()['available_quantity']==0


async def test_mixed_quantities(scenario_client,invariant_report):
    event=create_event(scenario_client,100)
    reqs=[request(scenario_client,event,1+i%4,find_payment_key(f'ct17-mixed-{i}',PaymentOutcome.APPROVED)) for i in range(100)]
    created=validate_responses(scenario_client,await parallel_requests(scenario_client,reqs))
    committed=sum(r['quantity'] for r in created)
    assert 0<committed<=100
    report=await asyncio.to_thread(invariant_report)
    check_counts(report,len(created),committed)
    assert scenario_client.get_event(event['id']).json()['available_quantity']==100-committed


async def test_duplicate_groups(scenario_client,invariant_report):
    event=create_event(scenario_client,20)
    keys=[find_payment_key(f'ct17-group-{i}',PaymentOutcome.APPROVED) for i in range(20)]
    reqs=[request(scenario_client,event,1,key) for _ in range(5) for key in keys]
    responses=await parallel_requests(scenario_client,reqs)
    created=validate_responses(scenario_client,responses,duplicates=True)
    assert Counter(r['reservation_id'] for r in created)==Counter(str(generate_reservation_id(key)) for key in keys)
    for req,response in zip(reqs,responses):
        if response.status_code in (200,201,202):
            assert response.json()['reservation_id']==str(generate_reservation_id(req[2]['headers']['Idempotency-Key']))
    report=await asyncio.to_thread(invariant_report)
    check_counts(report,20,20)
    assert scenario_client.get_event(event['id']).json()['available_quantity']==0


async def test_multiple_events(scenario_client,invariant_report):
    events=[create_event(scenario_client,5) for _ in range(10)]
    reqs=[request(scenario_client,event,1,find_payment_key(f'ct17-event-{i}-{j}',PaymentOutcome.APPROVED)) for j in range(8) for i,event in enumerate(events)]
    created=validate_responses(scenario_client,await parallel_requests(scenario_client,reqs))
    assert Counter(r['event_id'] for r in created)==Counter({e['id']:5 for e in events})
    report=await asyncio.to_thread(invariant_report)
    check_counts(report,50,50)
    for event in events:
        assert scenario_client.get_event(event['id']).json()['available_quantity']==0


@pytest.mark.c_only
async def test_concurrent_cancellations_c(scenario_client,seeded_events,test_stack,invariant_report):
    # This fixture controls admission, not a timing-dependent race against a running consumer.
    event=seeded_events[0]
    key=find_payment_key('ct17-cancel-c',PaymentOutcome.APPROVED)
    pause=test_stack.worker_paused('payment')
    await asyncio.to_thread(pause.__enter__)
    try:
        r=scenario_client.purchase(event['id'],4,key)
        assert r.status_code==202 and r.json()['status']=='PENDING_PAYMENT'
        rid=r.json()['reservation_id']
        url=scenario_client.url('cancel_reservation',reservation_id=rid)
        responses=await parallel_requests(scenario_client,[('POST',url,{}) for _ in range(30)])
        assert Counter(r.status_code for r in responses)=={200:1,409:29}
        for r in responses:
            if r.status_code==409: assert r.json()['error']['code']=='INVALID_STATE_TRANSITION'
    finally:
        await asyncio.to_thread(pause.__exit__,None,None,None)
    report=await asyncio.to_thread(invariant_report)
    assert report['counts']['reservations']==report['counts']['idempotency_keys']==1
    assert report['counts']['tickets']==0 and report['overbooking']==0 and not report['violations']
    assert scenario_client.get_event(event['id']).json()['available_quantity']==20
