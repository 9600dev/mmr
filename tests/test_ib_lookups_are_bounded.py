"""A lookup IB never answers is given up before its caller's 30 s are over.

``resolve_contract``, the scanner, the news providers and the scan codes were
bare waits on ib_async requests that have no limit of their own. With a gateway
that does not answer, the caller gave up after 30 s and the handler stayed, with
the RPC request slot it holds, until the socket next closed: 64 of them and
trader_service read no request at all, a close included. The portfolio-universe
update waited the same way while holding its lock, so one unanswered lookup
stopped every later position from being recorded.

The real ``Trader``, ``IBAIORx`` and ib_async over a gateway that exists only in
memory (``tests/reconnect_harness.py``: it leaves these requests unanswered
unless a test answers them), on a clock that jumps from timer to timer:

  1. each lookup ends just under the caller's limit, in a ``TimeoutError`` that
     says what was not answered, and gives its request slot back;
  2. ib_async is told nothing of it: the request stays its own, a late answer
     completes only itself, and ``Trader._no_request_given_up`` still holds. An
     abandoned or withdrawn request would switch off, for the whole connection,
     the release of other clients' ended orders - and an exit that goes out
     today would be deferred behind one;
  3. an answer that reached the caller before still does: a lookup answered
     after 29.5 s resolves, so an exit that waited for it still goes out;
  4. the portfolio-universe lock is free again after one unanswered lookup.
"""
import asyncio
import inspect
import logging
from types import SimpleNamespace

import pytest
from ib_async import Contract
from ib_async._pb import ContractData_pb2, ContractDataEnd_pb2, ContractDetails_pb2, Contract_pb2

from ib3_harness import proto_frame
from reconnect_harness import LinkWorld, stock
from trader.listeners.ibreactive import LOOKUP_TIMEOUT_S
from trader.messaging import clientserver
from trader.messaging.trader_service_api import TraderServiceApi
from trader.sdk import MMR

AAPL = stock(265598, 'AAPL')
CONTRACT_DATA, CONTRACT_DATA_END = 10, 52
#: Virtual seconds a test is prepared to wait for something that should take under 30.
PATIENCE_S = 600.0
CALLERS_LIMIT_S = inspect.signature(MMR.__init__).parameters['timeout'].default


@pytest.fixture
def world(tmp_path, monkeypatch):
    world = LinkWorld(tmp_path, monkeypatch)
    world.hold(AAPL, 100.0, 150.25)
    world.start()
    yield world
    world.close()


def _timed(world, awaitable):
    """(result or the exception raised, virtual seconds it took)."""
    started = world.loop.time()

    async def bounded():
        try:
            return await asyncio.wait_for(awaitable, PATIENCE_S)
        except BaseException as ex:      # noqa: BLE001 - the exception is what is asserted
            return ex

    outcome = world.run(bounded())
    return outcome, world.loop.time() - started


def _counters(world):
    counters = world.ib.runtimeState().counters
    return counters.requestsAbandoned, counters.requestsWithdrawn


def _answer_details(world, req_id, con_id, symbol):
    """The gateway answers one contract-details request."""
    contract = Contract_pb2.Contract(conId=con_id, symbol=symbol, secType='STK', exchange='SMART',
                                     primaryExch='NASDAQ', currency='USD', localSymbol=symbol)
    details = ContractDetails_pb2.ContractDetails(marketName=symbol, minTick='0.01', stockType='COMMON')
    world.gateway.session.deliver(
        proto_frame(CONTRACT_DATA, ContractData_pb2.ContractData(
            reqId=req_id, contract=contract, contractDetails=details)),
        proto_frame(CONTRACT_DATA_END, ContractDataEnd_pb2.ContractDataEnd(reqId=req_id)))


# Every lookup an RPC caller can start, by the RPC method it arrives through, and
# what its timeout has to name.
LOOKUPS = {
    'resolve_contract': (lambda api: api.resolve_contract(Contract(conId=4391)), 'contract details of conId 4391'),
    'scanner_data': (lambda api: api.scanner_data(), 'the market scan TOP_PERC_GAIN of STK.US.MAJOR'),
    'scanner_locations': (lambda api: api.scanner_locations(), 'the scanner parameters'),
    'get_news_headlines': (lambda api: api.get_news_headlines(4391), 'the news providers'),
}


@pytest.mark.parametrize('method', sorted(LOOKUPS))
def test_a_lookup_nobody_answers_ends_under_the_callers_limit_and_names_itself(world, method):
    call, named = LOOKUPS[method]
    asked_before = len(world.gateway.session.unhandled)
    outcome, took = _timed(world, call(TraderServiceApi(world.trader)))
    assert len(world.gateway.session.unhandled) == asked_before + 1, 'premise: one request reached the gateway'
    assert isinstance(outcome, TimeoutError), outcome
    assert took == pytest.approx(LOOKUP_TIMEOUT_S) and took < CALLERS_LIMIT_S
    assert str(outcome) == f'IB did not answer the request for {named} within {LOOKUP_TIMEOUT_S:g}s'


@pytest.mark.parametrize('method', sorted(LOOKUPS))
def test_giving_up_is_not_a_request_given_up_in_the_library(world, method):
    """The release of another client's ended order, which an exit can depend on, stays on."""
    assert world.trader._no_request_given_up(world.ib) is True, 'premise'
    before = _counters(world)
    outcome, _took = _timed(world, LOOKUPS[method][0](TraderServiceApi(world.trader)))
    assert isinstance(outcome, TimeoutError), outcome
    assert _counters(world) == before
    assert world.trader._no_request_given_up(world.ib) is True


def test_a_late_answer_completes_only_its_own_request(world):
    requests = world.ib.wrapper.requests
    first, _took = _timed(world, world.trader.resolve_contract(Contract(conId=4391)))
    assert isinstance(first, TimeoutError), first
    late = world.ib.client._reqIdSeq - 1

    async def second_with_the_firsts_answer_arriving_meanwhile():
        task = asyncio.ensure_future(world.trader.resolve_contract(Contract(conId=265598)))
        await asyncio.sleep(1.0)
        _answer_details(world, late, 4391, 'AMD')
        await asyncio.sleep(1.0)
        untouched = not task.done()
        _answer_details(world, world.ib.client._reqIdSeq - 1, 265598, 'AAPL')
        return untouched, await task

    (untouched, answered), _took = _timed(world, second_with_the_firsts_answer_arriving_meanwhile())
    assert untouched, 'the late answer completed the next request'
    assert [row.conId for row in answered] == [265598]
    assert requests.find_by_reqid(late) is None, 'the late answer left its request waiting'


def test_an_answer_that_reached_the_caller_before_still_does(world):
    """An exit can wait for this: a ``sell`` of a ticker the CLI has to look
    up, an ``approve`` whose pinned conId is in no local universe, a
    strategy's close of one. What came inside the caller's 30 s is not cut off."""
    async def answered_late():
        task = asyncio.ensure_future(world.trader.resolve_contract(Contract(conId=4391)))
        await asyncio.sleep(29.5)
        _answer_details(world, world.ib.client._reqIdSeq - 1, 4391, 'AMD')
        return await task

    rows, took = _timed(world, answered_late())
    assert [(row.conId, row.symbol) for row in rows] == [(4391, 'AMD')]
    assert took == pytest.approx(29.5)


def test_the_rows_of_a_scan_whose_details_are_not_answered_come_back_inside_the_same_limit(world, monkeypatch, caplog):
    """The scan is answered at 10 s, the instrument class of its row never: the
    row is returned with an unknown class, and the two waits share one limit."""
    row = SimpleNamespace(rank=0, contractDetails=SimpleNamespace(contract=stock(4391, 'AMD')))

    async def answered(subscription, options, filters):
        await asyncio.sleep(10.0)
        return [row]

    monkeypatch.setattr(world.ib, 'reqScannerDataAsync', answered)
    with caplog.at_level(logging.WARNING):
        rows, took = _timed(world, world.client.scanner_data())
    assert [(each['conId'], each['stockType']) for each in rows] == [(4391, None)]
    assert took == pytest.approx(LOOKUP_TIMEOUT_S)
    assert [r.getMessage() for r in caplog.records if r.getMessage().startswith('scanner: contract details failed')] == [
        'scanner: contract details failed for AMD (conId 4391): '
        'IB did not answer the request for contract details of conId 4391 within 19.9s']


def test_one_unanswered_lookup_does_not_keep_later_positions_out_of_the_universe(world, monkeypatch, caplog):
    trader, written = world.trader, []
    universe = SimpleNamespace(name='portfolio', security_definitions=[])
    monkeypatch.setattr(trader, 'universe_accessor', SimpleNamespace(
        get=lambda name: universe, update=lambda u: written.append([d.conId for d in u.security_definitions])),
                        raising=False)

    async def two_new_positions():
        first = asyncio.ensure_future(trader.update_portfolio_universe(
            SimpleNamespace(contract=stock(4391, 'AMD'), position=1.0)))
        await asyncio.sleep(1.0)
        second = asyncio.ensure_future(trader.update_portfolio_universe(
            SimpleNamespace(contract=stock(272093, 'MSFT'), position=1.0)))
        await first
        await asyncio.sleep(1.0)
        _answer_details(world, world.ib.client._reqIdSeq - 1, 272093, 'MSFT')
        await second

    with caplog.at_level(logging.WARNING):
        outcome, _took = _timed(world, two_new_positions())
    assert outcome is None, outcome
    assert written == [[272093]]
    assert 4391 not in trader._known_portfolio_conids, 'the unanswered one has to be asked again at its next update'
    assert [r.getMessage() for r in caplog.records if 'Failed to get contract details' in r.getMessage()
            and 'IB did not answer the request for contract details of conId 4391' in r.getMessage()]


def test_the_request_slot_is_given_back_at_the_limit(world):
    api = TraderServiceApi(world.trader)
    server = object.__new__(clientserver.RPCServer)
    server._request_slots = asyncio.Semaphore(1)
    ended = []

    async def handle(client_id, request):
        try:
            await api.resolve_contract(Contract(conId=4391))
        except TimeoutError as ex:
            ended.append(str(ex))

    server._handle_request = handle

    async def one_request():
        await server._request_slots.acquire()        # as _serve_loop does before it reads a request
        task = asyncio.ensure_future(server._dispatch([b'client', clientserver.pack(('resolve_contract', [], {}))]))
        await asyncio.sleep(LOOKUP_TIMEOUT_S - 0.5)
        held = server._request_slots.locked()
        await asyncio.sleep(1.0)
        free = not server._request_slots.locked()
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        return held, free

    assert world.run(one_request()) == (True, True)
    assert len(ended) == 1
