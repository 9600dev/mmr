"""A peer can only run a registered endpoint.

The RPC ports carry no authentication: whoever can reach the socket can send
any method name. ``RPCServer._handle_request`` is what stands between that
name and the service object, and it resolves ONLY a single-segment name whose
attribute was registered with ``@rpcmethod``. Without it ``trader.red_button``
(a global cancel), ``trader.place_order_simple`` (an order with no approval
gate) and ``trader.client.ib.placeOrder`` are one message away.

No test executed the two lines that refuse a non-endpoint: replacing the whole
guard with "walk any dotted chain and call it" passed 1,552 tests (gap register
G01, S13-D01, S01-D69).

Driven here exactly as the wire drives it - a request dict through
``_handle_request`` - with the REAL API classes over a recorder standing where
the Trader / StrategyRuntime / DataService stands. The recorder fabricates no
private attribute (a ``MagicMock`` would fabricate ``_is_rpc_method`` itself)
and records every call made on it at any depth, so "nothing ran" is observed,
not inferred from the reply.
"""

import asyncio
import inspect

from typing import Any, Dict, List

import msgpack
import pytest

from hypothesis import given, HealthCheck, settings, strategies as st
from trader.messaging import clientserver as cs
from trader.messaging.data_service_api import DataServiceApi
from trader.messaging.strategy_service_api import StrategyServiceApi
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.trading_runtime import Trader


class _Recorder:
    """Stands where the service object stands. Every public attribute is another
    recorder; every CALL, at any depth, is recorded under its dotted path."""

    def __init__(self, calls: List[str], path: str):
        self.__dict__['_calls'] = calls
        self.__dict__['_path'] = path

    def __getattr__(self, name: str) -> '_Recorder':
        if name.startswith('_'):
            raise AttributeError(name)      # as on the real object: nothing private is made up
        return _Recorder(self._calls, f'{self._path}.{name}')

    def __call__(self, *args: Any, **kwargs: Any) -> '_Recorder':
        self._calls.append(self._path)
        return _Recorder(self._calls, f'{self._path}()')

    def __await__(self):
        async def itself():
            return self
        return itself().__await__()

    def __iter__(self):
        return iter(())


class _Socket:
    """Keeps the replies. An endpoint that ran on the recorder answers with a
    recorder, which only the reply's plain fields are read around."""

    def __init__(self):
        self.sent: List[dict] = []

    async def send_multipart(self, frames):
        self.sent.append(msgpack.unpackb(
            frames[-1], ext_hook=lambda code, data: '<object>', raw=False, strict_map_key=False))


class _Service:
    """One real API object behind one real RPCServer, without a network socket."""

    def __init__(self, api_class):
        self.calls: List[str] = []
        self.api = api_class(_Recorder(self.calls, 'service'))
        self.server = cs.RPCServer(instance=self.api, zmq_rpc_server_port=1)
        self.server.socket = _Socket()
        self.loop = asyncio.new_event_loop()
        self.endpoints = frozenset(
            name for name, member in inspect.getmembers(api_class)
            if getattr(member, '_is_rpc_method', False))

    def send(self, request: Any) -> Dict[str, Any]:
        """What a peer gets back for one request; ``self.calls`` is what ran."""
        self.calls.clear()
        self.server.socket.sent.clear()
        self.loop.run_until_complete(self.server._handle_request(b'peer', request))
        reply, = self.server.socket.sent
        return reply

    def call(self, method: Any, args=(), kwargs=None) -> Dict[str, Any]:
        return self.send({'method': method, 'args': list(args), 'kwargs': kwargs or {}, 'req_id': 'r'})

    def close(self):
        self.loop.close()
        self.server.ctx.term()


APIS = [TraderServiceApi, StrategyServiceApi, DataServiceApi]


@pytest.fixture(scope='module', params=APIS, ids=lambda api: api.__name__)
def service(request):
    served = _Service(request.param)
    yield served
    served.close()


@pytest.fixture(scope='module')
def trader_service():
    served = _Service(TraderServiceApi)
    yield served
    served.close()


def _refused(reply: Dict[str, Any]) -> bool:
    return reply.get('error') is True and reply.get('exc_type') == 'AttributeError'


# ----------------------------------------------------------------------------- the walk

def test_the_endpoints_are_the_decorated_methods_and_there_are_some(service):
    """Guard the guard: an empty endpoint set would make every test below pass."""
    assert len(service.endpoints) >= 4
    assert all(not name.startswith('_') and '.' not in name for name in service.endpoints)


def test_every_attribute_that_is_not_an_endpoint_is_refused(service):
    """EVERY name reachable by a single getattr on the API object - walked, not listed."""
    names = sorted(set(dir(service.api)) | set(vars(service.api)))
    refused = []
    for name in names:
        if name in service.endpoints:
            continue
        reply = service.call(name)
        assert _refused(reply), (name, reply)
        assert service.calls == [], (name, service.calls)
        refused.append(name)
    # the walk saw the dangerous single-segment names, not just dunders
    assert {'__init__', '__class__', '__dict__', 'rpcmethod'} <= set(refused)
    assert set(vars(service.api)) <= set(refused), 'the service object itself must not be callable'


def test_every_endpoint_passes_the_guard(service):
    """The other direction: the guard refuses nothing that is registered."""
    for name in sorted(service.endpoints):
        reply = service.call(name)
        text = str((reply.get('exc_args') or [''])[0])
        assert not (reply.get('exc_type') == 'AttributeError' and text.startswith('RPC method')), (name, reply)


@pytest.mark.parametrize('api_class,endpoint,forwarded', [
    (TraderServiceApi, 'get_positions', 'service.get_positions'),
    (TraderServiceApi, 'get_status', 'service.status'),
    (TraderServiceApi, 'cancel_all', 'service.cancel_all'),
    (StrategyServiceApi, 'runtime_status', 'service.runtime_status'),
    (DataServiceApi, 'status', 'service.status'),
])
def test_a_registered_endpoint_is_dispatched(api_class, endpoint, forwarded):
    served = _Service(api_class)
    try:
        served.call(endpoint)
        assert forwarded in served.calls
    finally:
        served.close()


# ----------------------------------------------------------------------------- named routes

# What the guard's own comment says it exists to stop, and the obvious variations.
_ROUTES_AROUND_THE_API = [
    'trader.place_order_simple', 'trader.place_expressive_order', 'trader.red_button',
    'trader.cancel_all', 'trader.client.ib.reqGlobalCancel', 'trader.client.ib.placeOrder',
    'trader.client.ib.cancelOrder', 'trader.client.subscribe_place_order',
    'trader.executioner.subscribe_place_order_direct', 'trader.executioner.place_order',
    'trader.risk_gate.limits.__setattr__', 'trader.set_risk_limits',
    'trader', 'trader.', '.trader', 'trader..red_button',
    'place_order_simple.__func__', 'place_order_simple.__globals__', 'place_order_simple.__self__.trader',
    'cancel_all.__call__', 'cancel_all.__self__.trader.red_button',
    '__init__', '__class__', '__dict__', '__getattribute__', '__setattr__', '__reduce__',
    '_placement_deadline_s', 'rpcmethod', '',
    ' place_order_simple', 'place_order_simple ', 'PLACE_ORDER_SIMPLE', 'place_order_simple\x00',
    'place-order-simple', 'place_order_simple()', 'TraderServiceApi.cancel_all', 'self.cancel_all',
]


@pytest.mark.parametrize('name', _ROUTES_AROUND_THE_API)
def test_no_route_around_the_api_is_dispatched(trader_service, name):
    reply = trader_service.call(name, args=['contract', 'BUY', 100.0])
    assert _refused(reply), (name, reply)
    assert trader_service.calls == [], (name, trader_service.calls)


@pytest.mark.parametrize('name', [None, 7, 7.5, True, b'cancel_all', ['cancel_all'], ('cancel_all',),
                                  {'method': 'cancel_all'}, {'cancel_all'}])
def test_a_method_name_that_is_not_text_is_refused(trader_service, name):
    reply = trader_service.call(name)
    assert _refused(reply), (name, reply)
    assert trader_service.calls == []


@pytest.mark.parametrize('request_', [None, [], 'cancel_all', 7, {}, {'args': []}, {'method': None},
                                      {'kwargs': {'method': 'cancel_all'}}])
def test_a_request_that_names_no_method_runs_nothing(trader_service, request_):
    reply = trader_service.send(request_)
    assert _refused(reply), (request_, reply)
    assert trader_service.calls == []


# ----------------------------------------------------------------------------- for ALL names

_OBJECT_GRAPH = sorted(
    set(dir(TraderServiceApi)) | set(dir(StrategyServiceApi)) | set(dir(DataServiceApi))
    | set(dir(Trader))
    | {'trader', 'strategy', 'service', 'client', 'ib', 'executioner', 'risk_gate', 'limits',
       'book', 'auto_executor', 'placeOrder', 'cancelOrder', 'reqGlobalCancel',
       'subscribe_place_order', 'subscribe_place_order_direct', '__func__', '__self__',
       '__globals__', '__wrapped__', '__call__', '__closure__'})

_SEGMENTS = st.sampled_from(_OBJECT_GRAPH)
_DOTTED = st.lists(_SEGMENTS, min_size=2, max_size=5).map('.'.join)
_DECORATION = st.sampled_from(['', ' ', '_', '__', '.', '..', '\x00', '\n', '\t', '()', 'trader.', 'self.',
                               '.__call__', '.__func__', '.__self__', '/', ';', '-'])
_DECORATED = st.builds(lambda before, name, after: before + name + after,
                       _DECORATION, _SEGMENTS, _DECORATION)
_CASED = _SEGMENTS.map(str.upper) | _SEGMENTS.map(str.capitalize)
_NOT_TEXT = st.one_of(st.none(), st.booleans(), st.integers(), st.floats(allow_nan=True),
                      st.binary(max_size=24), st.lists(_SEGMENTS, max_size=3),
                      st.dictionaries(st.text(max_size=5), _SEGMENTS, max_size=2))
_NAMES = st.one_of(_SEGMENTS, _DOTTED, _DECORATED, _CASED, st.text(max_size=40), _NOT_TEXT)
_VALUES = st.one_of(st.none(), st.integers(-5, 5), st.text(max_size=8), st.floats(allow_nan=False))


@given(name=_NAMES, args=st.lists(_VALUES, max_size=4),
       kwargs=st.dictionaries(st.sampled_from(['contract', 'action', 'quantity', 'self', 'name']),
                              _VALUES, max_size=3))
@settings(max_examples=1500, deadline=None,
          suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow])
def test_for_all_method_names_only_an_exact_endpoint_name_runs_anything(service, name, args, kwargs):
    """For ALL method names a peer can send - any type, any spelling, any arguments.

    Either the name is exactly a registered endpoint, or the peer gets an
    AttributeError and NOTHING ran on the service: no method of the Trader, of
    its IB client, of the executioner; no attribute of the API object.
    """
    exact = isinstance(name, str) and name in service.endpoints
    reply = service.call(name, args, kwargs)
    if not exact:
        assert _refused(reply), (name, reply)
        assert service.calls == [], (name, service.calls)


def test_the_generator_reaches_both_sides(service):
    """Not vacuous: the names above include real endpoints AND real non-endpoints of this API."""
    graph = set(_OBJECT_GRAPH)
    assert service.endpoints <= graph
    assert graph - service.endpoints


# ----------------------------------------------------------------------------- the stock client

class _Loopback:
    """Stands where the client's DEALER socket stands: the request the REAL client packs is
    handed to the REAL server's dispatch, and the reply the server packs is handed back.
    No network; both halves of the wire format are exercised."""

    def __init__(self, server: cs.RPCServer):
        self._server = server
        self._loop = asyncio.new_event_loop()
        self._replies: List[list] = []
        server.socket = self

    # the server's side
    async def send_multipart(self, frames):
        self._replies.append([frames[-1]])

    # the client's side
    def poll(self, timeout=None, flags=None):
        return True

    def send(self, payload, flags=0):
        self._loop.run_until_complete(self._server._handle_request(b'peer', cs.unpack(payload)))

    def recv_multipart(self, flags=0):
        return self._replies.pop(0)

    def close(self, linger=0):
        self._loop.close()


def _client_of(instance) -> cs.RPCClient:
    server = cs.RPCServer(instance=instance, zmq_rpc_server_port=1)
    client = cs.RPCClient(zmq_server_port=1, timeout=5)
    client.socket = _Loopback(server)
    client.is_setup = True
    client._served = server
    return client


def _hang_up(client: cs.RPCClient) -> None:
    client.socket.close()
    client.socket = None
    client.ctx.term()
    client._served.ctx.term()


class _Adder(cs.RPCHandler):
    def __init__(self):
        self.backdoor_calls = 0

    @cs.rpcmethod
    def add(self, a: int, b: int) -> int:
        return a + b

    def backdoor(self):
        self.backdoor_calls += 1


def test_the_stock_client_reaches_a_registered_endpoint():
    """The control: the loopback carries a real call and a real answer."""
    service = _Adder()
    client = _client_of(service)
    try:
        assert client.rpc().add(2, 3) == 5
        with pytest.raises(AttributeError):
            client.rpc().backdoor()
        assert service.backdoor_calls == 0
    finally:
        _hang_up(client)


@pytest.mark.parametrize('route', [
    lambda rpc: rpc.trader.red_button(),
    lambda rpc: rpc.trader.cancel_all(),
    lambda rpc: rpc.trader.place_order_simple('contract', 'BUY', None, 100.0, None, True),
    lambda rpc: rpc.trader.client.ib.reqGlobalCancel(),
    lambda rpc: rpc.trader.client.ib.placeOrder('contract', 'order'),
    lambda rpc: rpc.trader.executioner.subscribe_place_order_direct('token'),
    lambda rpc: rpc.trader(),
    lambda rpc: rpc._placement_deadline_s(),
], ids=['trader.red_button', 'trader.cancel_all', 'trader.place_order_simple',
        'trader.client.ib.reqGlobalCancel', 'trader.client.ib.placeOrder',
        'trader.executioner.subscribe_place_order_direct', 'trader', '_placement_deadline_s'])
def test_attribute_chaining_on_the_stock_client_reaches_nothing(route):
    """``RPCClient`` turns ``rpc().a.b.c()`` into the method name 'a.b.c'. Typing one more
    attribute is all it takes to ASK for the Trader's own methods; the answer is no."""
    calls: List[str] = []
    client = _client_of(TraderServiceApi(_Recorder(calls, 'service')))
    try:
        with pytest.raises(AttributeError, match='RPC method'):
            route(client.rpc())
        assert calls == []
    finally:
        _hang_up(client)
