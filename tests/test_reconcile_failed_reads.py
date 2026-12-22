"""Each of reconcile's six reads failing, through the real Trader (BUG-47, BUG-94).

``Trader.reconcile_with_broker`` makes six reads: IB's open orders, IB's
executions, the positions, the proposals, the position groups and the order
journal. Until 2026-12-14 each of them, failing, left an EMPTY input behind a
WARNING, and the report read like one built from a broker and a database that
hold nothing. tests/test_reconcile_unread_inputs.py holds the pure function to
what it may say over every subset of unread inputs; this file is the wrapper's
half, on a book in which every read matters:

    long 100 AUDIT with a sell stop working       short 40 SHRT, a sleeve member
    #1 EXECUTED AUDIT, order 77 - IB lists nothing, the order journal knows it filled
    #2 APPROVED BUY OPEN - its order is WORKING (the approve that timed out)
    #3 APPROVED SELL SHRT - a matching fill exists
    #4 APPROVED BUY BHP - nothing anywhere
    #5 EXECUTED BHP, order 88 - nothing anywhere

Stated here:

  * the complete report for that book, finding by finding (the control);
  * each read failing, alone: the report names it (``incomplete``,
    ``unreadable``, one finding), keeps every finding whose rows it did read,
    and says "not verified" where the complete report - or the report before
    the repair - concluded from what it had not looked at;
  * a read that fails HALF WAY hands over nothing: rows read before the
    failure are not a read;
  * all six failing: still a report, and it says so six times;
  * what the log says, and that no line at ERROR is new;
  * the function still places nothing, cancels nothing and changes no proposal;
  * ``mmr reconcile`` never prints "No divergence" for an incomplete report.
"""
import argparse
import asyncio
import datetime as dt
import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock

import duckdb
import msgpack
import pytest
from ib_async import Position

from order_lock_harness import FOREIGN, LONG, SHORT, UNHELD, close_trader, storage_trader
from trader import mmr_cli
from trader.data.event_store import EventStore, EventType, TradingEvent
from trader.data.position_groups import PositionGroupStore
from trader.data.proposal_store import ProposalStore
from trader.messaging.clientserver import pack, unpack
from trader.trading import proposal_outcome
from trader.trading.proposal import TradeProposal
from trader.trading.reconciliation import INPUTS, reconcile

BOOK = {LONG: 100, SHORT: -40, UNHELD: 0, FOREIGN: 0}
SIX_KEYS = ['diverged', 'checked_proposals', 'checked_positions', 'ib_open_orders', 'ib_executions', 'findings']


def _locked(*args, **kwargs):
    raise duckdb.IOException('IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held')


def _order(order_id, contract, action, order_type, status='Submitted'):
    return SimpleNamespace(order=SimpleNamespace(orderId=order_id, action=action, orderType=order_type),
                           contract=SimpleNamespace(conId=contract.conId, symbol=contract.symbol),
                           orderStatus=SimpleNamespace(status=status))


def _fill(order_id, contract, side, shares, price):
    return SimpleNamespace(execution=SimpleNamespace(orderId=order_id, side=side, shares=shares, price=price),
                           contract=SimpleNamespace(conId=contract.conId, symbol=contract.symbol))


STOP = _order(31, LONG, 'SELL', 'STP', 'PreSubmitted')
WORKING_BUY = _order(41, UNHELD, 'BUY', 'LMT')
SHORT_SALE = _fill(52, SHORT, 'SLD', 40.0, 12.5)


@pytest.fixture
def trader(tmp_path):
    trader = storage_trader(tmp_path, BOOK)
    trader.client.get_open_orders = AsyncMock(return_value=[STOP, WORKING_BUY])
    trader.client.get_executions = AsyncMock(return_value=[SHORT_SALE])
    proposals = ProposalStore(trader.duckdb_path)

    def proposed(symbol, action, quantity, contract, order_ids=None):
        proposal_id = proposals.add(TradeProposal(symbol, action, quantity=quantity,
                                                  metadata={'con_id': contract.conId}))
        assert proposals.try_transition(proposal_id, 'PENDING', 'APPROVED')
        if order_ids is not None:
            assert proposals.try_transition(proposal_id, 'APPROVED', 'EXECUTED', order_ids=order_ids)
        return proposal_id

    filled = proposed('AUDIT', 'BUY', 100, LONG, [77])
    trader.event_store.append(TradingEvent(
        EventType.ORDER_FILLED, dt.datetime.now(), 'proposal', conid=LONG.conId, symbol='AUDIT', action='BUY',
        quantity=100.0, price=10.0, order_id=77, metadata={'remaining': 0.0, 'cumulative_filled': 100.0}))
    working = proposed('OPEN', 'BUY', 40, UNHELD)
    sold = proposed('SHRT', 'SELL', 40, SHORT)
    stuck = proposed('BHP', 'BUY', 10, FOREIGN)
    lost = proposed('BHP', 'BUY', 10, FOREIGN, [88])
    assert (filled, working, sold, stuck, lost) == (1, 2, 3, 4, 5)
    groups = PositionGroupStore(trader.duckdb_path)
    groups.create_group('sleeve_paper')
    groups.add_member('sleeve_paper', 'SHRT')
    yield trader
    close_trader(trader)


def _findings(report):
    """(kind, severity, symbol, proposal id), in a fixed order."""
    return sorted(((f['kind'], f['severity'], f['symbol'], f['proposal_id']) for f in report['findings']),
                  key=lambda row: (row[3] or 0, row[2], row[0]))


def _one(report, kind, proposal_id=None, symbol=None):
    finding, = [f for f in report['findings'] if f['kind'] == kind
                and (proposal_id is None or f['proposal_id'] == proposal_id)
                and (symbol is None or f['symbol'] == symbol)]
    return finding


# The complete report, and the rows of it each read is behind.
FILLED = ('executed_outcome_known', 'info', 'AUDIT', 1)
WORKING = ('approved_order_working', 'critical', 'OPEN', 2)
SOLD = ('approved_likely_filled', 'critical', 'SHRT', 3)
STUCK = ('approved_no_broker_record', 'warning', 'BHP', 4)
LOST = ('executed_no_broker_record', 'warning', 'BHP', 5)
SLEEVE = ('unprotected_by_design', 'info', 'SHRT', None)
COMPLETE = [SLEEVE, FILLED, WORKING, SOLD, STUCK, LOST]
UNREAD = ('input_unreadable', 'warning', '', None)


def _break(monkeypatch, trader, read):
    """Make one read fail as it fails in service; return the reason the report must carry."""
    if read == 'open_orders':
        trader.client.get_open_orders = AsyncMock(side_effect=asyncio.TimeoutError())
        return 'TimeoutError (no reply within the request deadline)'
    if read == 'executions':
        trader.client.get_executions = AsyncMock(side_effect=ConnectionError('socket down'))
        return 'ConnectionError: socket down'
    if read == 'positions':
        def unreadable():
            raise RuntimeError('positions unavailable')
        trader.get_positions = unreadable
        return 'RuntimeError: positions unavailable'
    lock = 'IOException: IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held'
    if read == 'proposals':
        monkeypatch.setattr(ProposalStore, 'query', _locked)
    elif read == 'position_groups':
        monkeypatch.setattr(PositionGroupStore, 'list_groups', _locked)
    else:
        assert read == 'order_journal'
        monkeypatch.setattr(EventStore, 'query_by_order_ids', _locked)
    return lock


# read that failed -> (findings, checked proposals, checked positions, IB open orders, IB executions)
INCOMPLETE = {
    'open_orders': ([UNREAD, ('protection_unverified', 'warning', 'AUDIT', None),
                     ('protection_unverified', 'info', 'SHRT', None), FILLED,
                     ('approved_unverified', 'warning', 'OPEN', 2), SOLD,
                     ('approved_unverified', 'warning', 'BHP', 4),
                     ('executed_unverified', 'warning', 'BHP', 5)], 5, 2, 0, 1),
    'executions': ([UNREAD, SLEEVE, FILLED, WORKING, ('approved_unverified', 'warning', 'SHRT', 3),
                    ('approved_unverified', 'warning', 'BHP', 4),
                    ('executed_unverified', 'warning', 'BHP', 5)], 5, 2, 2, 0),
    'positions': ([UNREAD, FILLED, WORKING, SOLD, STUCK, LOST], 5, 0, 2, 1),
    'proposals': ([UNREAD, SLEEVE], 0, 2, 2, 1),
    'position_groups': ([UNREAD, ('unprotected_position', 'warning', 'SHRT', None), FILLED, WORKING, SOLD,
                         STUCK, LOST], 5, 2, 2, 1),
    'order_journal': ([UNREAD, SLEEVE, ('executed_unverified', 'warning', 'AUDIT', 1), WORKING, SOLD, STUCK,
                       ('executed_unverified', 'warning', 'BHP', 5)], 5, 2, 2, 1),
}


def _sorted(findings):
    return sorted(findings, key=lambda row: (row[3] or 0, row[2], row[0]))


# --------------------------------------------------------------------------- the control

@pytest.mark.asyncio
async def test_the_complete_report_for_this_book(trader):
    report = await trader.reconcile_with_broker()
    assert _findings(report) == _sorted(COMPLETE)
    assert (report['checked_proposals'], report['checked_positions'],
            report['ib_open_orders'], report['ib_executions']) == (5, 2, 2, 1)
    assert (report['incomplete'], report['unreadable'], report['diverged']) == (False, {}, True)
    assert list(report) == SIX_KEYS + ['incomplete', 'unreadable']
    assert 'safe to re-evaluate' in _one(report, 'approved_no_broker_record')['detail']
    assert _one(report, 'executed_outcome_known')['detail'] == (
        'IB no longer reports order(s) [77]; the order journal records the outcome: filled')


def test_the_table_below_has_a_row_for_each_of_the_six_reads():
    assert tuple(INCOMPLETE) == INPUTS


# --------------------------------------------------------------------------- each read failing, alone

@pytest.mark.asyncio
@pytest.mark.parametrize('read', INPUTS)
async def test_a_read_that_fails_is_named_and_nothing_is_concluded_from_what_it_would_have_shown(
        trader, monkeypatch, read):
    reason = _break(monkeypatch, trader, read)
    report = await trader.reconcile_with_broker()

    findings, proposals, positions, open_orders, executions = INCOMPLETE[read]
    assert _findings(report) == _sorted(findings)
    assert (report['checked_proposals'], report['checked_positions'],
            report['ib_open_orders'], report['ib_executions']) == (proposals, positions, open_orders, executions)
    assert report['incomplete'] is True and report['diverged'] is True
    assert report['unreadable'] == {read: reason}
    about_the_read = _one(report, 'input_unreadable')
    assert f'could not be read ({reason}): ' in about_the_read['detail']
    assert report['findings'][0] == about_the_read, 'said first'
    # "safe to re-evaluate" is said of proposal #4 alone, and only by a report that read both broker lists
    safe = [finding['proposal_id'] for finding in report['findings'] if 'safe to re-evaluate' in finding['detail']]
    assert safe == ([4] if read in ('positions', 'position_groups', 'order_journal') else [])


@pytest.mark.asyncio
async def test_the_order_that_is_working_is_not_called_safe_to_re_evaluate(trader, monkeypatch):
    """BUG-47 as registered: proposal #2's BUY is working at IB and the read
    that would show it timed out."""
    control = await trader.reconcile_with_broker()
    assert _one(control, 'approved_order_working', 2)['severity'] == 'critical'

    _break(monkeypatch, trader, 'open_orders')
    report = await trader.reconcile_with_broker()
    finding = _one(report, 'approved_unverified', 2)
    assert finding['detail'] == (
        "proposal APPROVED; whether a matching BUY OPEN order exists at IB is not verified (IB's open orders "
        "could not be read) — its order may be WORKING: do NOT re-approve or re-propose until reconcile has "
        "read the broker")
    assert not [f for f in report['findings'] if f['kind'] == 'approved_no_broker_record']


@pytest.mark.asyncio
async def test_the_order_that_filled_is_not_called_safe_to_re_evaluate(trader, monkeypatch):
    _break(monkeypatch, trader, 'executions')
    report = await trader.reconcile_with_broker()
    assert 'its order may be FILLED: do NOT re-approve or re-propose' in _one(report, 'approved_unverified', 3)['detail']
    assert not [f for f in report['findings'] if f['kind'] == 'approved_no_broker_record']


@pytest.mark.asyncio
async def test_a_position_with_a_working_stop_is_not_verified_rather_than_passed_over(trader, monkeypatch):
    """Long 100 AUDIT HAS its stop. With the open orders unread nobody saw it:
    the old report said "no protective order"; a report that said nothing
    would read as "protected"."""
    _break(monkeypatch, trader, 'open_orders')
    report = await trader.reconcile_with_broker()
    assert _one(report, 'protection_unverified', symbol='AUDIT')['detail'] == (
        "position 100 AUDIT: whether a protective (SELL) stop/limit order is working at IB is not verified "
        "(IB's open orders could not be read)")
    assert not [f for f in report['findings'] if f['kind'].startswith('unprotected')]


@pytest.mark.asyncio
async def test_the_journal_s_outcome_stands_without_a_word_about_what_ib_lists(trader, monkeypatch):
    _break(monkeypatch, trader, 'open_orders')
    report = await trader.reconcile_with_broker()
    assert _one(report, 'executed_outcome_known', 1)['detail'] == (
        "whether IB still reports order(s) [77] is not verified (IB's open orders could not be read); "
        "the order journal records the outcome: filled")


# --------------------------------------------------------------------------- a read that fails half way

class _Unreadable:
    """A row whose order id is not a number: the read fails on it, after the rows before it."""
    order = SimpleNamespace(orderId='not a number', action='BUY', orderType='LMT')
    execution = SimpleNamespace(orderId='not a number', side='BOT', shares=1.0, price=1.0)
    contract = SimpleNamespace(conId=1, symbol='X')
    orderStatus = SimpleNamespace(status='Submitted')


@pytest.mark.asyncio
async def test_open_orders_read_before_the_failure_are_not_a_read(trader):
    trader.client.get_open_orders = AsyncMock(return_value=[STOP, WORKING_BUY, _Unreadable()])
    report = await trader.reconcile_with_broker()
    assert list(report['unreadable']) == ['open_orders'] and 'ValueError' in report['unreadable']['open_orders']
    assert report['ib_open_orders'] == 0
    assert _findings(report) == _sorted(INCOMPLETE['open_orders'][0])


@pytest.mark.asyncio
async def test_executions_read_before_the_failure_are_not_a_read(trader):
    trader.client.get_executions = AsyncMock(return_value=[SHORT_SALE, _Unreadable()])
    report = await trader.reconcile_with_broker()
    assert list(report['unreadable']) == ['executions'] and report['ib_executions'] == 0
    assert _findings(report) == _sorted(INCOMPLETE['executions'][0])


@pytest.mark.asyncio
async def test_positions_read_before_the_failure_are_not_a_read(trader):
    whole = trader.get_positions()
    trader.get_positions = lambda: whole + [Position(trader.ib_account, UNHELD, 'a size that is no number', 1.0)]
    report = await trader.reconcile_with_broker()
    assert list(report['unreadable']) == ['positions'] and report['checked_positions'] == 0
    assert _findings(report) == _sorted(INCOMPLETE['positions'][0])


@pytest.mark.asyncio
async def test_sleeve_members_read_before_the_failure_are_not_a_read(trader, monkeypatch):
    """Two sleeves; the first one's members are read, the second read fails."""
    PositionGroupStore(trader.duckdb_path).create_group('sleeve_zz')
    list_groups = PositionGroupStore.list_groups

    def interrupted_groups(self):
        for group in list_groups(self):
            if group.name == 'sleeve_zz':
                _locked()
            yield group

    monkeypatch.setattr(PositionGroupStore, 'list_groups', interrupted_groups)
    report = await trader.reconcile_with_broker()
    assert list(report['unreadable']) == ['position_groups']
    assert _findings(report) == _sorted(INCOMPLETE['position_groups'][0])


@pytest.mark.asyncio
async def test_outcomes_read_before_the_failure_are_not_a_read(trader, monkeypatch):
    """The journal knows how BOTH executed proposals ended (#5's order was
    cancelled unfilled). It is read for both; the second outcome cannot be
    derived. The first - whichever of the two it is - is not kept: a journal
    that answered for one proposal was not read."""
    trader.event_store.append(TradingEvent(
        EventType.ORDER_CANCELLED, dt.datetime.now(), 'proposal', conid=FOREIGN.conId, symbol='BHP',
        action='BUY', quantity=10.0, order_id=88, metadata={'remaining': 10.0, 'cumulative_filled': 0.0}))
    control = await trader.reconcile_with_broker()
    assert [_one(control, 'executed_outcome_known', proposal)['detail'].rsplit(': ', 1)[1]
            for proposal in (1, 5)] == ['filled', 'cancelled_unfilled']

    derive, calls = proposal_outcome.fill_outcome, []

    def fill_outcome(*args, **kwargs):
        calls.append(args)
        if len(calls) == 2:
            raise TypeError("can't compare offset-naive and offset-aware datetimes")
        return derive(*args, **kwargs)

    monkeypatch.setattr(proposal_outcome, 'fill_outcome', fill_outcome)
    report = await trader.reconcile_with_broker()
    assert len(calls) == 2
    assert report['unreadable'] == {
        'order_journal': "TypeError: can't compare offset-naive and offset-aware datetimes"}
    assert _findings(report) == _sorted(INCOMPLETE['order_journal'][0])
    assert not [f for f in report['findings'] if f['kind'] == 'executed_outcome_known']


@pytest.mark.asyncio
async def test_the_executed_proposals_alone_are_not_the_proposals(trader, monkeypatch):
    """The EXECUTED rows are read, the APPROVED read fails: no proposal is checked."""
    query = ProposalStore.query

    def half(self, status=None, limit=50):
        if status == 'APPROVED':
            _locked()
        return query(self, status=status, limit=limit)

    monkeypatch.setattr(ProposalStore, 'query', half)
    report = await trader.reconcile_with_broker()
    assert list(report['unreadable']) == ['proposals'] and report['checked_proposals'] == 0
    assert _findings(report) == _sorted(INCOMPLETE['proposals'][0])


# --------------------------------------------------------------------------- several, and all

@pytest.mark.asyncio
async def test_with_neither_broker_list_read_no_proposal_is_settled_from_what_is_missing(trader, monkeypatch):
    reasons = {read: _break(monkeypatch, trader, read) for read in ('open_orders', 'executions')}
    report = await trader.reconcile_with_broker()
    assert report['unreadable'] == reasons
    assert _findings(report) == _sorted([
        UNREAD, UNREAD, ('protection_unverified', 'warning', 'AUDIT', None),
        ('protection_unverified', 'info', 'SHRT', None), FILLED,
        ('approved_unverified', 'warning', 'OPEN', 2), ('approved_unverified', 'warning', 'SHRT', 3),
        ('approved_unverified', 'warning', 'BHP', 4), ('executed_unverified', 'warning', 'BHP', 5)])
    assert 'its order may be WORKING or FILLED' in _one(report, 'approved_unverified', 4)['detail']


@pytest.mark.asyncio
async def test_all_six_reads_failing_is_still_a_report_and_says_so_six_times(trader, monkeypatch):
    reasons = {read: _break(monkeypatch, trader, read) for read in INPUTS}
    del reasons['order_journal']        # with no proposal read there is no order to look up: it is not asked
    report = await trader.reconcile_with_broker()
    assert report['unreadable'] == reasons and list(report['unreadable']) == list(INPUTS[:5])
    assert _findings(report) == [UNREAD] * 5
    assert (report['incomplete'], report['diverged'], report['checked_proposals'],
            report['checked_positions']) == (True, True, 0, 0)


@pytest.mark.asyncio
async def test_a_read_that_is_not_needed_is_not_reported_as_failed(tmp_path, monkeypatch):
    """No EXECUTED proposal: the order journal is not asked, so a journal that
    could not have answered is not an unread input of THIS report."""
    trader = storage_trader(tmp_path, {LONG: 0})
    try:
        trader.client.get_open_orders = AsyncMock(return_value=[])
        trader.client.get_executions = AsyncMock(return_value=[])
        monkeypatch.setattr(EventStore, 'query_by_order_ids', _locked)
        report = await trader.reconcile_with_broker()
        assert (report['incomplete'], report['unreadable'], report['findings']) == (False, {}, [])
    finally:
        close_trader(trader)


# --------------------------------------------------------------------------- the log

def _reconcile_lines(caplog, level):
    return [record.getMessage() for record in caplog.records
            if record.levelno == level and record.getMessage().startswith('reconcile')]


@pytest.mark.asyncio
@pytest.mark.parametrize('read', INPUTS)
async def test_the_failed_read_is_logged_once_as_it_always_was_and_once_as_a_finding(
        trader, monkeypatch, caplog, read):
    _break(monkeypatch, trader, read)
    with caplog.at_level(logging.DEBUG):
        report = await trader.reconcile_with_broker()
    warnings = _reconcile_lines(caplog, logging.WARNING)
    first = {'open_orders': 'reconcile: get_open_orders failed: ',
             'executions': 'reconcile: get_executions failed: socket down',
             'positions': 'reconcile: get_positions failed: positions unavailable',
             'proposals': 'reconcile: proposal query failed: IO Error',
             'position_groups': 'reconcile: position-group query failed: IO Error',
             'order_journal': 'reconcile: order-journal outcome lookup failed: IO Error'}[read]
    assert [line for line in warnings if line.startswith(first)] and warnings[0].startswith(first)
    said = f'reconcile [warning]  (proposal=None): {_one(report, "input_unreadable")["detail"]}'
    assert warnings.count(said) == 1
    assert not [line for line in _reconcile_lines(caplog, logging.INFO) if 'no divergence' in line]
    # nothing at ERROR that is not one of the report's critical findings, as before
    criticals = [f for f in report['findings'] if f['severity'] == 'critical']
    assert len(_reconcile_lines(caplog, logging.ERROR)) == len(criticals)
    assert all(line.startswith('reconcile [critical] ') for line in _reconcile_lines(caplog, logging.ERROR))
    assert not [record for record in caplog.records if record.levelno > logging.ERROR]


@pytest.mark.asyncio
@pytest.mark.parametrize('read', INPUTS[:3])
async def test_an_empty_book_whose_read_failed_is_not_logged_as_no_divergence(tmp_path, monkeypatch, caplog, read):
    """The addendum's worst case: nothing held, nothing proposed - or so it
    looked, because the read failed. `diverged: False, findings: []` and the
    INFO line "reconcile: no divergence"."""
    trader = storage_trader(tmp_path, {LONG: 0})
    try:
        trader.client.get_open_orders = AsyncMock(return_value=[])
        trader.client.get_executions = AsyncMock(return_value=[])
        with caplog.at_level(logging.INFO):
            healthy = await trader.reconcile_with_broker()
        assert (healthy['findings'], healthy['diverged'], healthy['incomplete']) == ([], False, False)
        assert [line for line in _reconcile_lines(caplog, logging.INFO)] == [
            'reconcile: no divergence (0 proposals, 0 positions, 0 open orders, 0 executions checked)']
        caplog.clear()

        _break(monkeypatch, trader, read)
        with caplog.at_level(logging.INFO):
            report = await trader.reconcile_with_broker()
        assert _findings(report) == [UNREAD] and report['diverged'] is True and report['incomplete'] is True
        assert _reconcile_lines(caplog, logging.INFO) == []
        assert not [record for record in caplog.records if record.levelno >= logging.ERROR]
    finally:
        close_trader(trader)


# --------------------------------------------------------------------------- report only

def _proposal_rows(trader):
    return ProposalStore(trader.duckdb_path).db.execute(
        'SELECT id, status, order_ids, metadata, rejection_reason, updated_at FROM trade_proposals ORDER BY id',
        fetch='all')


@pytest.mark.asyncio
@pytest.mark.parametrize('reads', [(), *[(read,) for read in INPUTS], INPUTS], ids=lambda reads: '+'.join(reads) or 'none')
async def test_whatever_it_could_not_read_reconcile_sends_nothing_and_changes_no_proposal(
        trader, monkeypatch, reads):
    before = _proposal_rows(trader)
    events = len(trader.event_store.query_by_order_ids([77, 88]))
    for read in reads:
        _break(monkeypatch, trader, read)

    await trader.reconcile_with_broker()

    monkeypatch.undo()
    assert trader.sent == [], 'an order reached the broker'
    assert trader.client.subscribe_place_order.await_count == 0
    assert trader.client.ib.cancelOrder.call_count == 0, 'a cancel reached the broker'
    assert _proposal_rows(trader) == before
    assert len(trader.event_store.query_by_order_ids([77, 88])) == events


# --------------------------------------------------------------------------- the wire

@pytest.mark.asyncio
@pytest.mark.parametrize('reads', [(), ('open_orders',), INPUTS], ids=lambda reads: '+'.join(reads) or 'none')
async def test_the_report_crosses_the_rpc_wire_as_plain_values(trader, monkeypatch, reads):
    """`mmr reconcile` gets the report over the RPC socket. The two new keys
    are a boolean and a mapping of text to text: packed by msgpack ALONE - no
    extension type, no dill fallback - the report comes back equal, and so it
    does through the RPC layer's own pack and unpack."""
    for read in reads:
        _break(monkeypatch, trader, read)
    report = await trader.reconcile_with_broker()
    assert type(report['incomplete']) is bool
    assert all(type(name) is str and type(reason) is str for name, reason in report['unreadable'].items())
    assert msgpack.unpackb(msgpack.packb(report), strict_map_key=False) == report
    assert unpack(pack(report)) == report


# --------------------------------------------------------------------------- `mmr reconcile`

def _printed(capsys, monkeypatch, report, *, as_json=False):
    capsys.readouterr()                 # what was logged to the console while the report was made
    monkeypatch.setattr(mmr_cli, '_json_mode', as_json)
    mmr_cli._handle_reconcile(SimpleNamespace(reconcile=lambda: report), argparse.Namespace())
    out = capsys.readouterr().out
    return json.loads(out) if as_json else ' '.join(out.split())


def test_mmr_reconcile_prints_no_divergence_for_a_complete_report_without_findings(capsys, monkeypatch):
    out = _printed(capsys, monkeypatch, reconcile([], [], [], []).to_dict())
    assert 'No divergence — internal state matches the broker.' in out


@pytest.mark.parametrize('read', INPUTS)
def test_mmr_reconcile_never_prints_no_divergence_for_an_incomplete_report(capsys, monkeypatch, read):
    """The report over an empty book whose read failed has exactly one
    finding, the read. Before the repair it had none and this printed "No
    divergence - internal state matches the broker"."""
    report = reconcile([], [], [], [], unreadable={read: 'TimeoutError: timed out'}).to_dict()
    finding, = report['findings']
    out = _printed(capsys, monkeypatch, report)
    assert 'No divergence' not in out and 'matches the broker' not in out
    assert f'WARNING : {finding["detail"]}' in out
    assert 'checked 0 proposals, 0 positions' in out


@pytest.mark.asyncio
async def test_mmr_reconcile_prints_the_real_incomplete_report_finding_by_finding(trader, monkeypatch, capsys):
    _break(monkeypatch, trader, 'open_orders')
    report = await trader.reconcile_with_broker()
    out = _printed(capsys, monkeypatch, report)
    assert 'No divergence' not in out
    assert "WARNING : IB's open orders could not be read (TimeoutError (no reply within the request deadline))" in out
    assert '#2 OPEN: proposal APPROVED; whether a matching BUY OPEN order exists at IB is not verified' in out
    assert 'safe to re-evaluate' not in out
    assert out.count('WARNING') == 5 and out.count('CRITICAL') == 1 and out.count('INFO') == 2

    document = _printed(capsys, monkeypatch, report, as_json=True)
    assert document['data']['incomplete'] is True
    assert document['data']['unreadable'] == {
        'open_orders': 'TimeoutError (no reply within the request deadline)'}
    assert document['data'] == report
