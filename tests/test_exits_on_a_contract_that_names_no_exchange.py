"""Where an EXIT goes when its contract names no exchange - by every door, before and after the one rule.

Fix unit D114 (owner decision 77: "US or USD via SMART, everything else to
its listing exchange, everywhere") replaces two rules by one
(``ib_compat.blank_exchange_route``) for a stock or an option whose contract
names NO exchange and a listing. Nothing is refused, reported, delayed or
resized by it; orders that are sent are sent to another venue in two sets of
contracts. This file is that statement measured for exits, and kept:

* eleven exits - a plain close (``mmr close``), a partial close, a close and
  a trim beside the caller's own working stop, the reduction half of an order
  through zero, a strategy's close and its time exit beside its own stop, a
  protective stop, a resize trim, the emergency close, and an exit handed to
  the chokepoint as it is (no RPC boundary in front of it);
* on six stocks that name no exchange - two the rules always agreed on (a US
  listing; US dollars on a foreign listing), two US venues only
  ``ib_compat``'s table of fourteen knows, not in US dollars (set b of the
  brief), two foreign listings not in US dollars (set c) - and on the same
  six instruments named with a route, which no rule touches;
* through the real stack of ``tests/reconnect_harness.py`` (the real
  ``Trader``, RPC handlers, reduction coordination, executioner, intent
  journal, ``IBAIORx`` and ib_async; a gateway in memory that records every
  frame it decodes).

WHAT IS COMPARED. Every order frame whole (contract, action, quantity, type,
prices, time in force, account, owner and intent, parent, transmit), the
cancels in their place, every reply, and every market-data request with the
contract it names. The same 132 scenarios were driven on the tree before the
unit (53e5c501) and on the tree with it, and the two records compared field
by field:

* 110 scenarios identical in every field;
* 22 differ, in ONE field - ``contract.exchange`` of each order frame (and of
  the snapshot request ``mmr close`` makes first):
    - set c, by the ten doors that route before the chokepoint (20
      scenarios): SMART before, the listing exchange after. Decision 77:
      "everything else to its listing exchange, everywhere";
    - set b, handed to the chokepoint unrouted (2 scenarios): the listing
      exchange before, SMART after. Decision 77: "US ... via SMART ...
      everywhere". No production door hands the chokepoint an unrouted
      record; the scenario exists to show the backstop.
* no order more, none fewer (168 order frames and 36 cancels on both trees),
  no cancel moved, no reply changed, no quantity, side, type, price or time
  in force changed.

``BEFORE`` is that measurement of the old tree, written out; ``AFTER`` is
asserted here against the wire. Without the unit 22 of the cases below fail,
each on the venue.

The four read entries of the RPC API that route a contract the same way
(``get_snapshot``, ``get_market_depth``, ``get_snapshots_batch``,
``check_order_margin``) move with the orders: for set c the quote, the depth
and the margin preview are asked of the listing exchange (8 of the 24 reads
below differ from the old tree, which said SMART for all 24). They are held
at the foot of the file, with a trader whose read methods record what they
are handed behind the real RPC handlers and the real resolver.

WHAT THE GATEWAY DOES NOT MODEL: a broker - whether IB takes the route. The
harness has no risk gate, so the opening half of an order through zero is
refused here while its reduction goes out.
"""
import asyncio
import copy
import dataclasses
import importlib
from types import SimpleNamespace

import pytest
from google.protobuf.json_format import MessageToDict
from ib_async import Contract, Order

import test_exits_after_refused_publication as exits
from reconnect_harness import LinkWorld
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.trading_runtime import Trader

MARKET = {'order_type': 'MARKET'}
STRATEGY = 'orb_audit'

# (listing, currency) of a stock that names no exchange, and which set of the brief it is in.
SHAPES = {
    'a US listing': ('NYSE', 'USD', 'a'),
    'US dollars on a foreign listing': ('LSEETF', 'USD', 'a'),
    'a US venue only the table of fourteen knows, in Canadian dollars': ('NYSENAT', 'CAD', 'b'),
    'the pink sheets, in euros': ('PINK', 'EUR', 'b'),
    'Hong Kong': ('SEHK', 'HKD', 'c'),
    'Australia': ('ASX', 'AUD', 'c'),
}
CON_ID = {shape: 7_000_001 + n for n, shape in enumerate(SHAPES)}


def unrouted(shape) -> Contract:
    """The contract as the exit is handed it: no exchange, its listing named."""
    listing, currency, _set = SHAPES[shape]
    return Contract(secType='STK', conId=CON_ID[shape], symbol='AUDIT', exchange='', primaryExchange=listing,
                    currency=currency)


def routed_by_its_caller(shape) -> Contract:
    """The same instrument on a contract that NAMES a route: SMART for a US
    listing or a US-dollar instrument, the listing exchange otherwise. No
    rule under test reads such a contract."""
    contract = unrouted(shape)
    listing, currency, _set = SHAPES[shape]
    contract.exchange = 'SMART' if (_set in ('a', 'b')) else listing
    return contract


class World(LinkWorld):
    """The harness world with the order path, 100 shares of each instrument,
    and every order frame and market-data request kept whole."""

    def __init__(self, tmp_path, monkeypatch):
        super().__init__(tmp_path, monkeypatch, order_path=True)
        for shape, (listing, currency, _set) in SHAPES.items():
            # held as ib_async 3 reports it: the listing exchange as the route
            self.hold(Contract(secType='STK', conId=CON_ID[shape], symbol='AUDIT', exchange=listing,
                               currency=currency), 100.0, 10.0)
        self.gateway.acknowledge_orders = True
        self.broker = []
        self.asked = []                                         # market-data requests: (conId, exchange, primaryExch)
        decode = self.gateway._decode

        def decode_and_keep(session, name, payload):
            detail = decode(session, name, payload)
            if name == 'placeOrder':
                request = importlib.import_module('ib_async._pb.PlaceOrderRequest_pb2').PlaceOrderRequest
                frame = MessageToDict(request.FromString(payload), preserving_proto_field_name=True)
                self.broker.append(('place', frame, session))
            elif name == 'cancelOrder':
                self.broker.append(('cancel', detail, session))
            elif name == 'mktData':
                request = importlib.import_module('ib_async._pb.MarketDataRequest_pb2').MarketDataRequest
                asked = request.FromString(payload)
                self.asked.append((asked.contract.conId, asked.contract.exchange, asked.contract.primaryExch,
                                   bool(asked.snapshot)))
            return detail

        self.gateway._decode = decode_and_keep
        self.start()

    @property
    def api(self) -> TraderServiceApi:
        return TraderServiceApi(self.trader)


# ============================================================================= the exits
# Each as the RPC handler receives it - the door production uses - but the last.

def _expressive(world, contract, quantity, intent, owner='proposal'):
    return world.run(world.api.place_expressive_order(contract, 'SELL', quantity, dict(MARKET), algo_name=owner,
                                                      client_intent_id=intent))


def _stop(world, contract, intent, owner=''):
    return world.run(world.api.place_standalone_order(contract, 'SELL', 100, 'STP', aux_price=8.25,
                                                      order_ref=owner, client_intent_id=intent))


def plain_close(world, contract):
    """`mmr close`: the direct door."""
    return [world.run(world.api.place_order_simple(contract, 'SELL', None, 100, None, market_order=True,
                                                   client_intent_id='close-all'))]


def partial_close(world, contract):
    return [_expressive(world, contract, 40, 'close-part')]


def close_beside_the_callers_own_stop(world, contract):
    return [_stop(world, contract, 'stop'), _expressive(world, contract, 100, 'close-beside-stop')]


def trim_beside_the_callers_own_stop(world, contract):
    return [_stop(world, contract, 'stop'), _expressive(world, contract, 30, 'trim-beside-stop')]


def sell_through_the_long(world, contract):
    """SELL 150 against 100 held: the reduction goes out, the opening 50 is withheld."""
    return [_expressive(world, contract, 150, 'flip')]


def strategy_close(world, contract):
    return [_expressive(world, contract, 100, f'{STRATEGY}:close:signal', owner=STRATEGY)]


def strategy_time_exit_beside_its_stop(world, contract):
    return [_stop(world, contract, f'{STRATEGY}:stop', owner=STRATEGY),
            _expressive(world, contract, 100, f'{STRATEGY}:close:time', owner=STRATEGY)]


def protective_stop(world, contract):
    """`mmr protect`."""
    return [_stop(world, contract, 'protect')]


def resize_trim(world, contract):
    return [world.run(world.api.resize_position(contract, 60.0, client_intent_id='trim-to-60'))]


def emergency_close(world, contract):
    """The executor's reduction-only recovery door. It takes a conId and
    routes the POSITION RECORD (``Trader.routable_contract``), so the record
    is given the shape under test here: ib_async 3 reports a holding with its
    listing exchange as the route; ib_async 2 reported a portfolio contract
    with no exchange and the listing named, and so does a record whose
    exchange was blanked."""
    held = world.trader.get_positions

    def as_handed():
        return [dataclasses.replace(position, contract=copy.copy(contract))
                if position.contract.conId == contract.conId else position for position in held()]

    world.trader.get_positions = as_handed
    return [world.run(world.api.emergency_close_position(contract.conId, 100.0, STRATEGY, f'{STRATEGY}:emergency'))]


def handed_to_the_chokepoint_unrouted(world, contract):
    """No RPC boundary in front: the trader's own entry, called in process.
    The chokepoint's rule is the backstop for a record nothing routed."""
    return [world.run(world.trader.place_expressive_order(contract, 'SELL', 100, dict(MARKET), algo_name='proposal',
                                                          client_intent_id='in-process'))]


EXITS = [plain_close, partial_close, close_beside_the_callers_own_stop, trim_beside_the_callers_own_stop,
         sell_through_the_long, strategy_close, strategy_time_exit_beside_its_stop, protective_stop, resize_trim,
         emergency_close, handed_to_the_chokepoint_unrouted]

# What each exit sends, whatever the contract's route: ('place', action, quantity, order type, the owner the
# order carries - none for a stop or a trim nobody named one for, 'global' for the direct door) and
# ('cancel', which of this exit's orders, by its place).
SENT = {
    plain_close: [('place', 'SELL', 100.0, 'MKT', 'global')],
    partial_close: [('place', 'SELL', 40.0, 'MKT', 'proposal')],
    close_beside_the_callers_own_stop: [('place', 'SELL', 100.0, 'STP', ''), ('cancel', 1),
                                        ('place', 'SELL', 100.0, 'MKT', 'proposal')],
    trim_beside_the_callers_own_stop: [('place', 'SELL', 100.0, 'STP', ''), ('cancel', 1),
                                       ('place', 'SELL', 30.0, 'MKT', 'proposal')],
    sell_through_the_long: [('place', 'SELL', 100.0, 'MKT', 'proposal')],
    strategy_close: [('place', 'SELL', 100.0, 'MKT', STRATEGY)],
    strategy_time_exit_beside_its_stop: [('place', 'SELL', 100.0, 'STP', STRATEGY), ('cancel', 1),
                                         ('place', 'SELL', 100.0, 'MKT', STRATEGY)],
    protective_stop: [('place', 'SELL', 100.0, 'STP', '')],
    resize_trim: [('place', 'SELL', 40.0, 'MKT', '')],
    emergency_close: [('place', 'SELL', 100.0, 'MKT', STRATEGY)],
    handed_to_the_chokepoint_unrouted: [('place', 'SELL', 100.0, 'MKT', 'proposal')],
}


# ============================================================================= the venues

def one_rule(shape) -> str:
    """Decision 77, written out: SMART for a US listing or a US-dollar
    instrument, the listing exchange for anything else."""
    listing, _currency, _set = SHAPES[shape]
    return listing if _set == 'c' else 'SMART'


def BEFORE(exit_, shape) -> str:
    """MEASURED on the tree before the unit (53e5c501): the exchange every
    order frame of the exit named. The resolver in front of every RPC door
    said SMART whatever the listing; the chokepoint, handed the record as it
    is, knew eight US venues and the US dollar."""
    listing, _currency, _set = SHAPES[shape]
    if exit_ is handed_to_the_chokepoint_unrouted:
        return 'SMART' if _set == 'a' else listing
    return 'SMART'


def AFTER(exit_, shape) -> str:
    return one_rule(shape)


# ============================================================================== the record

def drive(tmp_path, exit_, contract):
    """One world, one exit on one contract: what went where."""
    with pytest.MonkeyPatch.context() as monkeypatch:
        world = World(tmp_path, monkeypatch)
        try:
            del world.broker[:], world.asked[:]
            replies = [exits._reply(result) for result in exit_(world, contract)]
            world.settle()
            newest = world.gateway.session
            assert all(session is newest for _kind, _what, session in world.broker)
            frames, replies = exits._by_place(world.broker, replies)
            return {'frames': frames, 'replies': replies, 'asked': list(world.asked), 'loop_errors': list(world.errors)}
        finally:
            world.close()


def _without_the_route(record) -> dict:
    """The record with the one field the rule decides taken out of every
    order frame and every market-data request."""
    frames = []
    for kind, what in record['frames']:
        if kind == 'place':
            what = {**what, 'contract': {k: v for k, v in what['contract'].items() if k != 'exchange'}}
        frames.append((kind, what))
    return {**record, 'frames': frames, 'asked': [(con_id, primary, snapshot)
                                                  for con_id, _exchange, primary, snapshot in record['asked']]}


def _routes(record) -> list:
    return ([what['contract'].get('exchange', '') for kind, what in record['frames'] if kind == 'place']
            + [exchange for _con_id, exchange, _primary, _snapshot in record['asked']])


def _summary(record) -> list:
    out = []
    for kind, what in record['frames']:
        if kind == 'cancel':
            out.append(('cancel', what))
        else:
            order = what['order']
            out.append(('place', order['action'], float(order['totalQuantity']), order['orderType'],
                        order['orderRef'].split('|mmr:', 1)[0]))
    return out


def _cases():
    return [pytest.param(exit_, shape, id=f'{exit_.__name__}-{SHAPES[shape][0]}-{SHAPES[shape][1]}')
            for exit_ in EXITS for shape in SHAPES]


# ============================================================================== the tests

def test_the_differential_is_the_two_sets_of_the_brief_and_nothing_else():
    changed = {(exit_.__name__, SHAPES[shape][2]) for exit_ in EXITS for shape in SHAPES
               if BEFORE(exit_, shape) != AFTER(exit_, shape)}
    by_rpc = [exit_.__name__ for exit_ in EXITS if exit_ is not handed_to_the_chokepoint_unrouted]
    assert changed == {(name, 'c') for name in by_rpc} | {('handed_to_the_chokepoint_unrouted', 'b')}
    assert sum(BEFORE(exit_, shape) != AFTER(exit_, shape) for exit_ in EXITS for shape in SHAPES) == 22
    assert len(EXITS) * len(SHAPES) * 2 == 132
    for exit_ in EXITS:
        for shape in SHAPES:
            listing, _currency, _set = SHAPES[shape]
            if BEFORE(exit_, shape) != AFTER(exit_, shape):
                # c: SMART -> the listing exchange; b at the chokepoint: the listing exchange -> SMART
                assert {BEFORE(exit_, shape), AFTER(exit_, shape)} == {'SMART', listing}
                assert AFTER(exit_, shape) == ('SMART' if _set == 'b' else listing)


@pytest.mark.parametrize('exit_, shape', _cases())
def test_an_exit_on_a_contract_that_names_no_exchange_leaves_by_the_one_rule_and_is_otherwise_the_same_exit(
        tmp_path, exit_, shape):
    (tmp_path / 'unrouted').mkdir(), (tmp_path / 'routed').mkdir()
    record = drive(tmp_path / 'unrouted', exit_, unrouted(shape))
    listing, currency, _set = SHAPES[shape]
    # --- the exit went out: the same orders, sizes, sides, types, owners and cancels as on any contract
    assert _summary(record) == SENT[exit_], record['replies']
    assert record['loop_errors'] == []
    for kind, frame in record['frames']:
        if kind == 'place':
            sent = frame['contract']
            assert (sent['conId'], sent['secType'], sent['currency'], sent.get('primaryExch', '')) == (
                CON_ID[shape], 'STK', currency, listing)
            assert frame['order']['account'] == 'DU_FAKE'
    last = record['replies'][-1]
    if exit_ is sell_through_the_long:
        assert not last['success'] and last['error'].startswith('PARTIAL: flip split: reduction')
    else:
        assert all(reply['success'] for reply in record['replies']), record['replies']
    # --- by one venue, the rule's, in every frame and in the quote the direct door asks for first
    assert _routes(record) and set(_routes(record)) == {AFTER(exit_, shape)}, _routes(record)
    # --- and in every other field of every frame, cancel, reply and market-data request it is the exit
    #     the same instrument gets on a contract that names its route
    named = drive(tmp_path / 'routed', exit_, routed_by_its_caller(shape))
    assert set(_routes(named)) == {routed_by_its_caller(shape).exchange}
    assert _without_the_route(record) == _without_the_route(named)
    assert record == named


@pytest.mark.parametrize('exit_', [pytest.param(exit_, id=exit_.__name__) for exit_ in EXITS])
def test_a_contract_that_names_a_route_is_not_read_by_the_rule(tmp_path, exit_):
    """The position shape of ib_async 3 for a foreign listing (its listing
    exchange as the route, nothing as the listing), and a foreign stock named
    through SMART: both leave as they were named, before the unit and after."""
    for n, (exchange, primary) in enumerate([('ASX', ''), ('SMART', 'ASX'), ('SEHK', 'SEHK')]):
        shape = 'Australia' if 'ASX' in (exchange, primary) else 'Hong Kong'
        contract = Contract(secType='STK', conId=CON_ID[shape], symbol='AUDIT', exchange=exchange,
                            primaryExchange=primary, currency=SHAPES[shape][1])
        if exit_ is emergency_close and exchange == 'SMART':
            continue                                    # a position record is never reported through SMART
        (tmp_path / str(n)).mkdir()
        record = drive(tmp_path / str(n), exit_, contract)
        assert _summary(record) == SENT[exit_]
        assert set(_routes(record)) == {exchange}


# ============================================================ the reads that route the same way

class _Recorder:
    """A trader whose five read methods write down the contract they are
    handed; the routing is the real one."""
    routable_contract = staticmethod(Trader.routable_contract)

    def __init__(self):
        self.handed = []
        self.client = SimpleNamespace(get_snapshot=self._snapshot)

    async def _snapshot(self, contract, delayed):
        self.handed.append(contract)

    async def get_market_depth(self, contract, num_rows, is_smart_depth):
        self.handed.append(contract)

    async def get_snapshots_batch(self, contracts, delayed):
        self.handed.extend(contracts)

    async def check_order_margin(self, contract, order):
        self.handed.append(contract)

    async def price_steps(self, contract):
        self.handed.append(contract)

    async def opening_quote(self, contract):
        self.handed.append(contract)


READS = {
    'get_snapshot': lambda api, contract: api.get_snapshot(contract, False),
    'get_opening_quote': lambda api, contract: api.get_opening_quote(contract),
    'get_price_steps': lambda api, contract: api.get_price_steps(contract),
    'get_market_depth': lambda api, contract: api.get_market_depth(contract),
    'get_snapshots_batch': lambda api, contract: api.get_snapshots_batch([contract]),
    'check_order_margin': lambda api, contract: api.check_order_margin(contract, Order(action='SELL', totalQuantity=1)),
}


@pytest.mark.parametrize('read', sorted(READS))
@pytest.mark.parametrize('shape', list(SHAPES))
def test_the_quote_the_depth_and_the_margin_preview_are_asked_of_the_venue_the_order_goes_to(read, shape):
    trader = _Recorder()
    contract = unrouted(shape)
    asyncio.run(READS[read](TraderServiceApi(trader), contract))
    handed, = trader.handed
    listing, currency, _set = SHAPES[shape]
    assert (handed.exchange, handed.primaryExchange, handed.conId, handed.currency) == (
        one_rule(shape), listing, CON_ID[shape], currency)
    assert handed is not contract and contract.exchange == ''          # the caller's record is not touched
    # BEFORE the unit: SMART for every one of them (measured on 53e5c501) - set c is what moved.
    assert (one_rule(shape) != 'SMART') is (_set == 'c')


def test_the_rpc_entries_that_route_are_the_ones_covered_here():
    import ast
    import inspect
    import textwrap
    api, = ast.parse(textwrap.dedent(inspect.getsource(TraderServiceApi))).body
    routing = [method.name for method in api.body if isinstance(method, (ast.FunctionDef, ast.AsyncFunctionDef))
               and any((isinstance(node, ast.Name) and node.id == '_routed')
                       or (isinstance(node, ast.Attribute) and node.attr == 'routable_contract')
                       for node in ast.walk(method))]
    assert sorted(routing) == sorted([
        'place_order_simple', 'place_expressive_order', 'resize_position', 'emergency_close_position',
        'place_standalone_order', 'get_snapshot', 'get_market_depth', 'get_snapshots_batch', 'check_order_margin',
        'get_opening_quote',                # the tenth (2026-12-15): the quote an opening is sized on, a read
        'get_price_steps',                  # 2026-12-28: which prices it has on that route, a read
        'get_recent', 'get_glance'])        # 2026-12-23: history for a person and a called LLM, reads
