"""What reaches the broker for an EXIT does not depend on reconcile, nor on anyone reading a proposal's outcome.

Fix unit U21 changed four things, all of them on read paths: what
``reconciliation.reconcile`` says when an input could not be read, what
``Trader.reconcile_with_broker`` hands it when a read fails, the average fill
price ``fill_outcome`` derives, and which journal events reconcile and the SDK
take for a proposal. Its exit-safety argument is one sentence - these
functions place nothing, cancel nothing and change no proposal, and no order
path reads what they return - and this file is that sentence measured, and
kept.

The real stack of ``tests/reconnect_harness.py`` with the order path wired
(the real ``Trader``, executioner, reduction coordination, durable intent
journal, ``IBAIORx`` and ib_async; a gateway in memory that records every
frame it decodes), over a trading database that holds what the changed code
reads - an EXECUTED proposal whose journal has a fill with no price (the
average), a recent proposal that shares its order number with a 90-day-old
one (the floor), two APPROVED proposals, a sleeve group - and the nineteen
exits of tests/test_exits_after_refused_publication.py: a plain and a partial
close, a cover and a partial cover of a short, closes beside the caller's own
working stop, both directions of a position-crossing order (its reduction
half), an executor's close and its time exit beside its own stop, the direct
path with and without a limit, a currency, a future and an option, a
protective stop, a resize trim, a GTC limit.

Each exit is placed

  * by a trader nobody reconciled (the control);
  * after a reconcile, and with another one after it;
  * after a reconcile in which EVERY one of its six reads failed;
  * after a reconcile in which one read failed - each read in turn;
  * with a reconcile IN FLIGHT during every placement call (its two broker
    requests are on the wire between the order's);
  * between two readings of every proposal's outcome through the SDK
    (``MMR.proposals``, ``MMR.proposal_detail``);

and what the gateway received is compared with the control in EVERY field of
the order frame, in the cancels, in the replies and in what was asked of
market data. Around each exit the file also asserts what "report-only" means:
no order frame and no cancel left the process for the reconcile or the read
itself, and the proposal rows, the journal and the groups are, row for row,
what they were.

The last section is the path a STRATEGY's exit takes to those doors - the
real AutoExecutor, ``MMR.propose`` / ``approve`` and the handler - beside a
reconcile, a reconcile whose reads all failed, and an outcome read, compared
with a second stack in which nothing was reconciled or read.

The same exits in the same states were driven on the tree before the unit as
well (4e44d43, with this file copied into it) and the two records compared:
114 placements, 132 order frames, 18 cancels and 132 replies, and the four
strategy closes - identical in every field. What the reconcile and the SDK
RETURNED differs between the trees, and only where the unit says.

WHAT THE GATEWAY DOES NOT MODEL: a broker. No fills, no open orders listed to
a new connection; and the harness has no risk gate, so an OPENING order is
refused here - which is how the opening half of a position-crossing order is
seen to be withheld while its reduction goes out.
"""
import asyncio
import contextlib
import dataclasses
import datetime as dt
import re
import shutil
from types import SimpleNamespace
from unittest.mock import AsyncMock

import duckdb
import pytest

import test_exits_after_refused_publication as at_the_broker
from test_executor_close_identity import (  # noqa: F401  (native is a fixture: the executor's real stack)
    HELD, NATIVE_OWNER, _native_holding_of_four, _native_sell, native)
from test_exits_after_refused_publication import ASKED_OF_MARKET_DATA, EXITS, SENT, World
from trader.data.event_store import EventStore, EventType, TradingEvent
from trader.data.position_groups import PositionGroupStore
from trader.data.proposal_store import ProposalStore
from trader.sdk import MMR
from trader.trading.proposal import ExecutionSpec, TradeProposal

# The six reads of Trader.reconcile_with_broker, by the names its report uses.
READS = ('open_orders', 'executions', 'positions', 'proposals', 'position_groups', 'order_journal')


# ============================================================================ the trading database

def _write_the_book(path):
    """What reconcile and the outcome readers find: built once, copied into every world."""
    proposals, events, groups = ProposalStore(path), EventStore(path), PositionGroupStore(path)
    now = dt.datetime.now()
    long_ago = now - dt.timedelta(days=90)

    def proposed(symbol, action, quantity, *, order_ids=None, approved=True, created=None):
        proposal_id = proposals.add(TradeProposal(symbol=symbol, action=action, quantity=float(quantity),
                                                  execution=ExecutionSpec(order_type='MARKET')))
        if approved:
            assert proposals.try_transition(proposal_id, 'PENDING', 'APPROVED')
        if order_ids is not None:
            assert proposals.try_transition(proposal_id, 'APPROVED', 'EXECUTED', order_ids=order_ids)
        if created is not None:
            proposals.db.execute('UPDATE trade_proposals SET created_at = ?, updated_at = ? WHERE id = ?',
                                 [created, created, proposal_id])
        return proposal_id

    def journaled(kind, when, order_id, action, quantity, price=0.0, **metadata):
        events.append(TradingEvent(event_type=kind, timestamp=when, strategy_name='proposal', order_id=order_id,
                                   symbol='X', action=action, quantity=quantity, price=price, metadata=metadata))

    # 1 - the average: 40 shares the tracker could prove but not price, then 20 @ 12.00
    proposed('AAPL', 'BUY', 100, order_ids=[9001])
    journaled(EventType.ORDER_FILLED, now, 9001, 'BUY', 40.0, 0.0,
              cumulative_filled=40.0, remaining=60.0, price_evaluable=False)
    journaled(EventType.ORDER_FILLED, now + dt.timedelta(seconds=1), 9001, 'BUY', 20.0, 12.0,
              cumulative_filled=60.0, remaining=40.0, price_evaluable=True)
    # 2 and 3 - the floor: order 9002 filled ninety days ago; today's proposal got the same number
    proposed('BHP', 'SELL', 40, order_ids=[9002], created=long_ago)
    journaled(EventType.ORDER_FILLED, long_ago + dt.timedelta(seconds=1), 9002, 'SELL', 40.0, 45.0,
              cumulative_filled=40.0, remaining=0.0)
    proposed('BHP', 'SELL', 40, order_ids=[9002])
    # 4 and 5 - APPROVED and never advanced: what an approve() that timed out leaves behind
    proposed('AAPL', 'SELL', 100)
    proposed('NVDA', 'BUY', 10)
    # 6 - one that is still PENDING
    proposed('MSFT', 'BUY', 5, approved=False)
    groups.create_group('sleeve_paper')
    groups.add_member('sleeve_paper', 'BHP')


@pytest.fixture(scope='module')
def book(tmp_path_factory):
    path = tmp_path_factory.mktemp('book') / 'mmr.duckdb'
    _write_the_book(str(path))
    return path


def _rows(world):
    """Every row reconcile and the outcome readers could have changed (one read-only connection)."""
    with duckdb.connect(world.trader.duckdb_path, read_only=True) as connection:
        return {table: connection.execute(f'SELECT * FROM {table} ORDER BY ALL').fetchall()
                for table in ('trade_proposals', 'trading_events', 'position_groups', 'position_group_members')}


# ============================================================================ the states

def _locked(*args, **kwargs):
    raise duckdb.IOException('IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held')


def _unavailable():
    raise RuntimeError('positions unavailable')


@contextlib.contextmanager
def _failing(world, reads):
    """Those of reconcile's reads fail, as they fail in service, while inside."""
    with pytest.MonkeyPatch.context() as patch:
        if 'open_orders' in reads:
            patch.setattr(world.trader.client, 'get_open_orders', AsyncMock(side_effect=asyncio.TimeoutError()))
        if 'executions' in reads:
            patch.setattr(world.trader.client, 'get_executions', AsyncMock(side_effect=ConnectionError('socket down')))
        if 'positions' in reads:
            patch.setattr(world.trader, 'get_positions', _unavailable)
        if 'proposals' in reads:
            patch.setattr(ProposalStore, 'query', _locked)
        if 'position_groups' in reads:
            patch.setattr(PositionGroupStore, 'list_groups', _locked)
        if 'order_journal' in reads:
            patch.setattr(EventStore, 'query_by_order_ids', _locked)
        yield


def _reconcile(world):
    return world.run(world.trader.reconcile_with_broker())


@contextlib.contextmanager
def never_reconciled(world, seen, exit_):
    """The control."""
    yield


@contextlib.contextmanager
def reconciled_before_and_after(world, seen, exit_):
    seen.append(_reconcile(world))
    yield
    seen.append(_reconcile(world))


@contextlib.contextmanager
def reconciled_while_every_read_failed(world, seen, exit_):
    with _failing(world, READS):
        seen.append(_reconcile(world))
    yield
    with _failing(world, READS):
        seen.append(_reconcile(world))


def the_read_that_fails_for(exit_):
    """Each read in turn: nineteen exits, six reads, every read with three exits or more."""
    return READS[EXITS.index(exit_) % len(READS)]


@contextlib.contextmanager
def reconciled_while_one_read_failed(world, seen, exit_):
    read = the_read_that_fails_for(exit_)
    with _failing(world, [read]):
        seen.append(_reconcile(world))
    yield
    with _failing(world, [read]):
        seen.append(_reconcile(world))


@contextlib.contextmanager
def reconciling_during_every_placement(world, seen, exit_):
    """A reconcile is started as each placement call begins and awaited when
    it has returned: its open-orders and executions requests travel between
    the order's own frames, and its storage reads run between the placement's
    steps on the same loop."""
    run = world.run

    def run_beside_a_reconcile(awaitable):
        async def both():
            reconcile = asyncio.ensure_future(world.trader.reconcile_with_broker())
            try:
                return await awaitable
            finally:
                seen.append(await reconcile)
        return run(both())

    world.run = run_beside_a_reconcile
    try:
        yield
    finally:
        world.run = run


def _sdk(world):
    """The SDK as `mmr proposals` builds it, over the world's database, with no service behind it."""
    mmr = object.__new__(MMR)
    mmr._container = SimpleNamespace(config=lambda: {'duckdb_path': world.trader.duckdb_path})
    mmr._prop_store = ProposalStore(world.trader.duckdb_path)
    mmr._proposal_ttl = lambda: None
    return mmr


def _outcomes(world):
    mmr = _sdk(world)
    listing = mmr.proposals(status='EXECUTED')
    ids = [int(proposal_id) for proposal_id in listing['id']]
    return {'listing': dict(zip(ids, listing['outcome'])),
            'fills': {proposal_id: mmr.proposal_detail(proposal_id)['fill'] for proposal_id in ids}}


@contextlib.contextmanager
def outcomes_read_through_the_sdk(world, seen, exit_):
    seen.append(_outcomes(world))
    yield
    seen.append(_outcomes(world))


CONTROL = never_reconciled
TOUCHED = [reconciled_before_and_after, reconciled_while_every_read_failed, reconciled_while_one_read_failed,
           reconciling_during_every_placement, outcomes_read_through_the_sdk]


# ============================================================================ the record

def drive(tmp_path, book, state, exit_):
    """One world over a copy of the book: enter the state, place the exit,
    leave the state; return what went where and what the state saw."""
    shutil.copy(book, tmp_path / 'mmr.duckdb')
    with pytest.MonkeyPatch.context() as monkeypatch:
        world = World(tmp_path, monkeypatch)
        try:
            at_the_broker.nothing_refused(world)        # the two streams of that file's control state
            rows, seen = _rows(world), []
            del world.broker[:]
            with state(world, seen, exit_):
                world.settle()
                assert world.broker == [], 'an order or a cancel left the process before the exit was placed'
                sent_before = {session.index: len(session.requests) for session in world.gateway.sessions}
                replies = [at_the_broker._reply(result) for result in exit_(world)]
                world.settle()
                of_the_exit = list(world.broker)
            world.settle()
            assert world.broker == of_the_exit, 'an order or a cancel left the process after the exit'
            assert _rows(world) == rows, 'a proposal, a journal row or a group was changed'
            newest = world.gateway.session
            assert all(session is newest for _kind, _what, session in world.broker)
            frames, replies = at_the_broker._by_place(world.broker, replies)
            market_data = [(name, {k: v for k, v in detail.items() if k != 'reqId'} if name == 'mktData' else detail)
                           for session in world.gateway.sessions
                           for name, detail in session.requests[sent_before.get(session.index, 0):]
                           if name in ('mktData', 'cancelMktData', 'marketDataType')]
            return {'frames': frames, 'replies': replies, 'market_data': market_data,
                    'loop_errors': list(world.errors), 'seen': seen}
        finally:
            world.close()


@pytest.fixture(scope='module')
def control(tmp_path_factory, book):
    """Every exit, placed by a trader nobody reconciled."""
    return {exit_: drive(tmp_path_factory.mktemp(f'control-{exit_.__name__}'), book, CONTROL, exit_)
            for exit_ in EXITS}


def _named(functions):
    return [pytest.param(function, id=function.__name__) for function in functions]


# ============================================================================== the tests

@pytest.mark.parametrize('exit_', _named(EXITS))
def test_in_the_control_state_each_exit_reaches_the_broker_as_stated(control, exit_):
    """The same table as the file the exits come from: an exit that stopped
    going out, or went out as something else, fails here before any state is
    compared."""
    record = control[exit_]
    assert at_the_broker._summary(record['frames']) == [
        entry if entry[0] == 'cancel' else entry[:2] + (float(entry[2]),) + entry[3:] for entry in SENT[exit_]]
    assert all(frame['order']['account'] == 'DU_FAKE' for kind, frame in record['frames'] if kind == 'place')
    assert record['market_data'] == ASKED_OF_MARKET_DATA.get(exit_, [])
    assert record['loop_errors'] == [] and record['seen'] == []


@pytest.mark.parametrize('exit_', _named(EXITS))
@pytest.mark.parametrize('state', _named(TOUCHED))
def test_reconciled_or_read_in_any_way_each_exit_reaches_the_broker_as_in_the_control_state(
        tmp_path, book, control, state, exit_):
    """The frames whole - contract, action, quantity, type, prices, time in
    force, account, owner and intent, parent, transmit - the cancels in their
    place, the replies, and what was asked of market data. (``drive`` itself
    fails when the reconcile or the read sent anything or changed a row.)"""
    record = drive(tmp_path, book, state, exit_)
    assert record['seen'], 'the state did nothing: nothing was reconciled or read'
    for what in ('frames', 'replies', 'market_data', 'loop_errors'):
        assert record[what] == control[exit_][what], f'{what} differ from the control state'


# ---------------------------------------------------------------------------- the states are what they say

def test_every_read_is_failed_for_three_exits_or_more():
    turns = [the_read_that_fails_for(exit_) for exit_ in EXITS]
    assert set(turns) == set(READS) and min(turns.count(read) for read in READS) >= 3


def _kinds(report):
    return sorted((finding['kind'], finding['symbol'], finding['proposal_id']) for finding in report['findings'])


def test_the_reconcile_beside_an_exit_is_a_report_of_this_book(tmp_path, book):
    """The control for the comparison above: the reports the exits were placed
    between are reports - complete, of this database and these positions -
    and the one after the exit is the one before it (the gateway lists no
    open orders, so a placed exit changes nothing reconcile reads)."""
    record = drive(tmp_path, book, reconciled_before_and_after, at_the_broker.plain_close)
    before, after = record['seen']
    assert before == after
    assert (before['incomplete'], before['unreadable']) == (False, {})
    assert (before['checked_proposals'], before['checked_positions']) == (4, 5)
    assert _kinds(before) == sorted([
        ('executed_outcome_known', 'AAPL', 1),          # partially filled, by its own journal rows
        ('executed_no_broker_record', 'BHP', 3),        # NOT settled from order 9002 of ninety days ago
        ('approved_no_broker_record', 'AAPL', 4), ('approved_no_broker_record', 'NVDA', 5),
        ('unprotected_position', 'AAPL', None), ('unprotected_by_design', 'BHP', None),
        ('unprotected_position', 'EUR', None), ('unprotected_position', 'ES', None),
        ('unprotected_position', 'AAPL', None)])        # the stock and the call on it


def test_the_reconcile_whose_reads_all_failed_says_so_and_the_exit_goes_out_all_the_same(tmp_path, book, control):
    """The state the unit newly REPORTS, and an exit in it: nothing is read,
    the report is incomplete five times over (with no proposal read there is
    no order to ask the journal about), and the close is the control's."""
    exit_ = at_the_broker.close_beside_the_callers_own_stop
    record = drive(tmp_path, book, reconciled_while_every_read_failed, exit_)
    for report in record['seen']:
        assert report['incomplete'] is True and list(report['unreadable']) == list(READS[:5])
        assert [finding['kind'] for finding in report['findings']] == ['input_unreadable'] * 5
    assert record['frames'] == control[exit_]['frames'] and record['replies'] == control[exit_]['replies']
    assert at_the_broker._summary(record['frames']) == [
        ('place', 'SELL', 100.0, 'STP', at_the_broker.AAPL.conId, ''), ('cancel', 1),
        ('place', 'SELL', 100.0, 'MKT', at_the_broker.AAPL.conId, 'proposal')]


@pytest.mark.parametrize('read', READS)
def test_the_reconcile_with_one_read_failed_names_that_read(tmp_path, book, read):
    exit_ = next(exit_ for exit_ in EXITS if the_read_that_fails_for(exit_) == read)
    record = drive(tmp_path, book, reconciled_while_one_read_failed, exit_)
    assert [list(report['unreadable']) for report in record['seen']] == [[read], [read]]


def test_a_reconcile_is_in_flight_during_every_placement_call(tmp_path, book):
    """Two placement calls (the stop, then the close beside it), a reconcile
    beside each - complete, and identical to one made with nothing going on."""
    for name in ('busy', 'quiet'):
        (tmp_path / name).mkdir()
    record = drive(tmp_path / 'busy', book, reconciling_during_every_placement,
                   at_the_broker.close_beside_the_callers_own_stop)
    quiet = drive(tmp_path / 'quiet', book, reconciled_before_and_after, at_the_broker.plain_close)
    assert len(record['seen']) == 2
    assert all(report == quiet['seen'][0] for report in record['seen'])


def test_the_outcomes_read_beside_an_exit_are_the_ones_the_unit_changed(tmp_path, book):
    """The control for the SDK state: the readings really went through
    ``fill_outcome`` and the per-proposal bound, on the two cases of BUG-45."""
    record = drive(tmp_path, book, outcomes_read_through_the_sdk, at_the_broker.cover_of_the_short)
    before, after = record['seen']
    assert before == after
    assert before['listing'] == {1: 'partially_filled', 2: 'filled', 3: 'unknown'}
    fill = before['fills'][1]
    assert (fill['filled_quantity'], fill['avg_fill_price']) == (60.0, None)       # was 4.0
    assert (before['fills'][2]['filled_quantity'], before['fills'][2]['avg_fill_price']) == (40.0, 45.0)
    assert before['fills'][3]['orders'][9002]['state'] == 'no_events'              # not the old order's fill


# ============================================================================ a strategy's close, end to end
#
# The nineteen exits above enter at the trader's doors. This is the whole path
# a strategy's exit takes before it gets there - the real AutoExecutor, the
# real ``MMR.propose`` / ``approve``, the real handler and the durable-intent
# Trader, with a real journal (the stack of tests/test_executor_close_identity.py)
# - because ``trader/sdk.py`` is one of the files the unit edited. A holding of
# four is opened and filled; then the strategy says SELL.

@pytest.fixture
def control_stack(tmp_path_factory, monkeypatch):
    """A second stack of the same kind, for the control: a fixture is built
    once per test, and the comparison needs two traders that never met."""
    build = contextlib.contextmanager(native.__wrapped__)
    with build(tmp_path_factory.mktemp('control-stack'), monkeypatch) as ctx:
        yield ctx


def nothing_reconciled_or_read(ctx):
    return []


def _reconciled(ctx, failing=()):
    """The trader's own reconcile over its own database. The review harness's
    client has no open-orders and no executions reader (reconcile is the only
    thing that asks for them): they are supplied, and answer or fail as asked."""
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(ctx.server.client, 'get_open_orders', AsyncMock(return_value=[]), raising=False)
        patch.setattr(ctx.server.client, 'get_executions', AsyncMock(return_value=[]), raising=False)
        with _failing(SimpleNamespace(trader=ctx.server), failing):
            return [asyncio.run(ctx.server.reconcile_with_broker())]


def reconciled(ctx):
    return _reconciled(ctx)


def reconciled_while_every_read_fails(ctx):
    return _reconciled(ctx, failing=READS)


def outcomes_read(ctx):
    """By an SDK of its own over the same database - the executor's SDK stays
    the one the stack gave it: the listing, and each proposal's detail."""
    return [_outcomes(SimpleNamespace(trader=ctx.server))]


BESIDE_A_STRATEGY_CLOSE = [reconciled, reconciled_while_every_read_fails, outcomes_read]


def _as_sent(trade):
    """Every field of the order and of its contract. The intent id in the
    owner reference is a fresh uuid per run: its place is kept, its digits
    are not."""
    order = dataclasses.asdict(trade.order)
    owner, _separator, intent = order['orderRef'].partition('|mmr:')
    assert re.fullmatch(r'auto-[0-9a-f]{32}', intent), order['orderRef']
    order['orderRef'] = f'{owner}|mmr:auto-<uuid>'
    return {'order': order, 'contract': dataclasses.asdict(trade.contract)}


def _proposal_rows(ctx):
    return ProposalStore(ctx.server.duckdb_path).db.execute('SELECT * FROM trade_proposals ORDER BY ALL', fetch='all')


def strategy_close(ctx, state):
    """Open and fill a holding of four, enter the state, let the strategy say
    SELL; return what reached the broker and what the state saw."""
    _native_holding_of_four(ctx)
    rows = _proposal_rows(ctx)
    seen = state(ctx)
    assert len(ctx.server.placed) == 1, 'an order was placed by the reconcile or the read'
    assert ctx.server.client.ib.cancelOrder.call_count == 0, 'a cancel was sent by the reconcile or the read'
    assert _proposal_rows(ctx) == rows, 'a proposal was changed by the reconcile or the read'

    sells = _native_sell(ctx)

    closing, = ctx.manager.intents.all(strategy=NATIVE_OWNER, conid=HELD.conId, kind='CLOSE')
    return {'sent': [_as_sent(trade) for trade in sells], 'placed': len(ctx.server.placed),
            'cancels': ctx.server.client.ib.cancelOrder.call_count,
            'proposal': ctx.proposals.get(closing['payload']['proposal_id']).status,
            'intent': closing['status'], 'seen': seen}


def test_a_strategys_close_alone_reaches_the_broker_as_stated(native):  # noqa: F811
    record = strategy_close(native, nothing_reconciled_or_read)
    sent, = record['sent']
    assert (sent['contract']['conId'], sent['order']['action'], float(sent['order']['totalQuantity']),
            sent['order']['orderType'], sent['order']['orderRef'], sent['order']['account']) == (
        HELD.conId, 'SELL', 4.0, 'MKT', f'{NATIVE_OWNER}|mmr:auto-<uuid>', 'DU_REVIEW_FAKE')
    assert (record['placed'], record['cancels'], record['proposal'], record['seen']) == (2, 0, 'EXECUTED', [])


@pytest.mark.parametrize('state', _named(BESIDE_A_STRATEGY_CLOSE))
def test_a_strategys_close_reaches_the_broker_the_same_beside_a_reconcile_or_an_outcome_read(
        native, control_stack, state):  # noqa: F811
    """Two stacks that never met: in one the trader is reconciled, or every
    proposal's outcome is read, between the entry's fill and the SELL signal;
    in the other nothing is. The close is the same order in every field, and
    the intent and its proposal end the same."""
    record = strategy_close(native, state)
    control = strategy_close(control_stack, nothing_reconciled_or_read)
    assert record['seen'] and control['seen'] == []
    for what in ('sent', 'placed', 'cancels', 'proposal', 'intent'):
        assert record[what] == control[what], what


def test_the_reconciles_beside_a_strategys_close_are_what_they_say(native):  # noqa: F811
    """The control for the comparison: the healthy reconcile is a complete
    report that settles the filled entry from the journal, the failed one
    names its reads, and the outcome read derived the entry's fill."""
    _native_holding_of_four(native)
    healthy, = reconciled(native)
    assert (healthy['incomplete'], healthy['checked_proposals']) == (False, 1)
    assert [(finding['kind'], finding['proposal_id']) for finding in healthy['findings']
            if finding['proposal_id']] == [('executed_outcome_known', 1)]
    failed, = reconciled_while_every_read_fails(native)
    assert failed['incomplete'] is True and list(failed['unreadable']) == list(READS[:5])
    outcomes, = outcomes_read(native)
    assert outcomes['listing'] == {1: 'filled'}
    assert (outcomes['fills'][1]['filled_quantity'], outcomes['fills'][1]['avg_fill_price']) == (4.0, 10.0)
