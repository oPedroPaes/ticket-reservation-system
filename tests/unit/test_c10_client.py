import httpx
import pytest
from tests.client.scenario_client import ScenarioClient, TARGETS_FILE
from tests.client.routing import load_router, RoutingError
from tests.client.purchase_flow import complete_purchase

@pytest.mark.parametrize('scenario,ports', [('A', {'app':8000}), ('B', {'app':8001}), ('C', {'reservation':8002,'payment':8003,'ticket':8004})])
def test_targets(scenario, ports):
    router=load_router(TARGETS_FILE,scenario)
    assert router.service_urls()=={k:f'http://127.0.0.1:{v}' for k,v in ports.items()}
    assert router.health_urls()=={k:f'http://127.0.0.1:{v}/health' for k,v in ports.items()}
    if scenario=='C':
        assert router.route('reservation_payment').service=='payment'
        assert router.route('tickets').service=='ticket'
        with pytest.raises(RoutingError): router.url('payments')
        with pytest.raises(RoutingError): router.with_service_urls({'reservation':'http://127.0.0.1:28002'})
    else:
        assert router.url('reservations').endswith('/api/reservations')
    assert router.url('event',event_id='a/b').endswith('/a%2Fb')

@pytest.mark.parametrize('scenario', ['A','B','C'])
def test_isolated_client_never_uses_normal_ports(scenario):
    overrides={'reservation':'http://127.0.0.1:28002','payment':'http://127.0.0.1:28003','ticket':'http://127.0.0.1:28004'} if scenario=='C' else {'app':'http://127.0.0.1:18000'}
    requests=[]
    def respond(request):
        requests.append((request.url.port,request.url.path))
        return httpx.Response(200,json={'status':'healthy'})
    with ScenarioClient(scenario,service_urls=overrides,transport=httpx.MockTransport(respond)) as client:
        client.health_all(); client.purchase('event',1,'test-key-01'); client.get_reservation_payment('r'); client.get_reservation_tickets('r'); client.set_payment_fault('normal')
    assert set(p for p,_ in requests)==({28002,28003,28004} if scenario=='C' else {18000})
    if scenario=='C':
        assert requests[-4:]==[(28002,'/api/purchases'),(28003,'/api/reservations/r/payment'),(28004,'/api/reservations/r/tickets'),(28003,'/test/payment-fault')]

@pytest.mark.parametrize('code,status', [(201,'CONFIRMED'),(202,'CONFIRMED'),(200,'CANCELLED')])
def test_invalid_c_initial_response(code,status):
    def respond(request):
        return httpx.Response(code,json={'status':status,'reservation_id':'r','quantity':1})
    with ScenarioClient('C',transport=httpx.MockTransport(respond)) as client:
        with pytest.raises(ValueError): complete_purchase(client,'e',1,'test-key-01')

def test_c_polls_reservation_and_tickets_on_correct_services():
    seen=[]
    def respond(req):
        seen.append((req.url.port,req.url.path))
        if req.method=='POST': return httpx.Response(202,json={'status':'PENDING_PAYMENT','reservation_id':'r','quantity':1})
        if req.url.port==8002: return httpx.Response(200,json={'status':'CONFIRMED','reservation_id':'r','quantity':1})
        return httpx.Response(200,json=[] if sum(p==8004 for p,_ in seen)==1 else [{'id':'t'}])
    with ScenarioClient('C',transport=httpx.MockTransport(respond)) as client:
        result=complete_purchase(client,'e',1,'test-key-01',interval_ms=1,timeout_s=2)
    assert result.reservation['status']=='CONFIRMED' and len(result.tickets)==1
    assert [p for p,_ in seen]==[8002,8002,8004,8004]
