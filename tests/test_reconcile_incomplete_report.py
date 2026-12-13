"""A reconcile report that could not read everything (G94, BUG-94).

``Trader.reconcile_with_broker`` - run eight seconds after every start, and by
``mmr reconcile`` - compares recent proposals and current positions with what IB
reports. It reads three things from the trading database (the proposals, the
sleeve groups whose members hold without a stop by design, the order journal's
outcome for an order IB no longer lists) and the positions from the broker. Each
read is wrapped in its own ``try``: a failure becomes one WARNING line in the log
and the report is built from an EMPTY input. Until 2026-12-14 nothing in the
report said so (BUG-94).

What that does to the answer, with a book of a long, a short that belongs to a
sleeve, an executed proposal whose fill the journal knows and an approved one
that never went anywhere:

    proposals unreadable ... ``checked_proposals: 0`` - the stuck APPROVED proposal is not reported
    groups unreadable ...... the sleeve's short is reported as an unprotected position
    journal unreadable ..... the filled order was reported as "IB has no record - verify manually";
                             since the repair, as not verified
    positions unreadable ... ``checked_positions: 0`` - no position is checked for a stop at all

The same shape as the register's BUG-47, which is the open-orders read.

Plain tests: what a complete report says for this book; that a failed read does
not take the report down (it returns, with what it could read) and is at least
logged; that reconcile sleeps on the loop for nothing when nobody holds the
file. And BUG-94 itself, a strict xfail until the repair: the report says which
read it could not make (how it says it: tests/test_reconcile_failed_reads.py).
"""
import asyncio
import datetime as dt
import logging

import duckdb
import pytest

from order_lock_harness import LONG, SHORT, UNHELD, SleepRecorder, close_trader, storage_trader
from trader.data.event_store import EventStore, EventType, TradingEvent
from trader.data.position_groups import PositionGroupStore
from trader.data.proposal_store import ProposalStore
from trader.trading.proposal import TradeProposal

BOOK = {LONG: 100, SHORT: -40, UNHELD: 0}
HEALTHY_KEYS = {'diverged', 'checked_proposals', 'checked_positions', 'ib_open_orders', 'ib_executions', 'findings'}
FILLED_ORDER = 77


def _locked(*args, **kwargs):
    raise duckdb.IOException('IO Error: Could not set lock on file "mmr.duckdb": Conflicting lock is held')


@pytest.fixture
def trader(tmp_path):
    trader = storage_trader(tmp_path, BOOK)
    trader.client.get_open_orders = lambda: asyncio.sleep(0, result=[])
    trader.client.get_executions = lambda: asyncio.sleep(0, result=[])
    proposals = ProposalStore(trader.duckdb_path)
    # 1: executed and filled - IB no longer lists the order, the order journal does.
    executed = proposals.add(TradeProposal('AUDIT', 'BUY', quantity=100, metadata={'con_id': LONG.conId}))
    assert proposals.try_transition(executed, 'PENDING', 'APPROVED')
    assert proposals.try_transition(executed, 'APPROVED', 'EXECUTED', order_ids=[FILLED_ORDER])
    trader.event_store.append(TradingEvent(
        EventType.ORDER_FILLED, dt.datetime.now(), 'proposal', conid=LONG.conId, symbol='AUDIT', action='BUY',
        quantity=100.0, price=10.0, order_id=FILLED_ORDER, metadata={'remaining': 0.0, 'cumulative_filled': 100.0}))
    # 2: approved and never placed.
    stuck = proposals.add(TradeProposal('OPEN', 'BUY', quantity=40, metadata={'con_id': UNHELD.conId}))
    assert proposals.try_transition(stuck, 'PENDING', 'APPROVED')
    # the short belongs to a rebalance sleeve: no stop, by design.
    groups = PositionGroupStore(trader.duckdb_path)
    groups.create_group('sleeve_paper')
    groups.add_member('sleeve_paper', 'SHRT')
    trader.proposal_ids = (executed, stuck)
    yield trader
    close_trader(trader)


def _break(monkeypatch, trader, read):
    if read == 'the proposals':
        monkeypatch.setattr(ProposalStore, 'query', _locked)
    elif read == 'the sleeve groups':
        monkeypatch.setattr(PositionGroupStore, 'list_groups', _locked)
    elif read == 'the order journal':
        monkeypatch.setattr(EventStore, 'query_by_order_ids', _locked)
    else:
        def unreadable():
            raise ConnectionError('positions unavailable')
        trader.get_positions = unreadable


STORAGE_READS = ['the proposals', 'the sleeve groups', 'the order journal']
READS = STORAGE_READS + ['the positions']


def _findings(report):
    return sorted((f['kind'], f['severity'], f['symbol']) for f in report['findings'])


_STUCK = ('approved_no_broker_record', 'warning', 'OPEN')
_FILLED = ('executed_outcome_known', 'info', 'AUDIT')
_SLEEVE = ('unprotected_by_design', 'info', 'SHRT')
_NO_STOP = ('unprotected_position', 'warning', 'AUDIT')
_COMPLETE = [_STUCK, _FILLED, _SLEEVE, _NO_STOP]


# --------------------------------------------------------------------------- holds today

@pytest.mark.asyncio
async def test_a_complete_report_for_this_book(trader):
    report = await trader.reconcile_with_broker()
    assert HEALTHY_KEYS <= set(report)       # at least these: a fix of BUG-94 may add a field that is always there
    assert (report['checked_proposals'], report['checked_positions']) == (2, 2)
    assert _findings(report) == _COMPLETE
    assert report['diverged'] is True


@pytest.mark.asyncio
@pytest.mark.parametrize('read', READS)
async def test_a_read_that_fails_does_not_take_the_report_down(trader, monkeypatch, read):
    """It answers with what it could read. (That it did not SAY what it could
    not read was BUG-94, below.)"""
    _break(monkeypatch, trader, read)
    report = await trader.reconcile_with_broker()
    assert HEALTHY_KEYS <= set(report)
    if read in STORAGE_READS:
        # what came from the broker is untouched by a storage failure
        assert _NO_STOP in _findings(report)
        assert report['checked_positions'] == 2
    else:
        assert report['checked_proposals'] == 2


@pytest.mark.asyncio
@pytest.mark.parametrize('read', READS)
async def test_each_read_matters_to_the_answer(trader, monkeypatch, read):
    """Without any one of them the report for this book is a different report -
    a finding lost, or one that is wrong (the table in the module docstring).
    So a report that does not say which read failed cannot be told from one
    that had nothing to report."""
    _break(monkeypatch, trader, read)
    report = await trader.reconcile_with_broker()
    answer = (_findings(report), report['checked_proposals'], report['checked_positions'])
    assert answer != (_COMPLETE, 2, 2)


@pytest.mark.asyncio
@pytest.mark.parametrize('read', READS)
async def test_a_read_that_fails_is_at_least_logged(trader, monkeypatch, caplog, read):
    _break(monkeypatch, trader, read)
    with caplog.at_level(logging.WARNING):
        await trader.reconcile_with_broker()
    assert [r for r in caplog.records if r.levelno >= logging.WARNING and r.getMessage().startswith('reconcile:')
            and 'failed' in r.getMessage()]


@pytest.mark.asyncio
async def test_with_nobody_holding_the_file_nothing_sleeps_on_the_event_loop_during_reconcile(trader, monkeypatch):
    sleeps = SleepRecorder().install(monkeypatch)
    await trader.reconcile_with_broker()
    assert sleeps.on_watched_thread() == []


# --------------------------------------------------------------------------- BUG-94

def _beyond_the_six(report) -> dict:
    return {key: value for key, value in report.items() if key not in HEALTHY_KEYS}


def _says_a_read_failed(report, complete) -> bool:
    """Any way a report could say it, without choosing one: a field beyond the
    six a report has today, holding something the COMPLETE report for the same
    book does not hold there - a list of what was unreadable, a flag, whether
    or not the field exists when nothing failed - or a finding about the read."""
    words = ('unreadable', 'could not be read', 'not read', 'incomplete', 'unavailable', 'read failed')
    about_it = [f for f in report['findings']
                if any(word in f'{f["kind"]} {f["detail"]}'.lower().replace('_', ' ') for word in words)]
    return bool(about_it) or _beyond_the_six(report) != _beyond_the_six(complete)


@pytest.mark.asyncio
async def test_a_complete_report_does_not_say_that_a_read_failed(trader):
    """The control for the detector the xfail below uses: two complete reports
    of one book say the same beyond the six fields, and neither has a finding
    about a read."""
    complete = await trader.reconcile_with_broker()
    assert not _says_a_read_failed(complete, complete)
    assert not _says_a_read_failed(await trader.reconcile_with_broker(), complete)


@pytest.mark.asyncio
@pytest.mark.parametrize('read', READS)
async def test_a_report_that_could_not_read_something_says_so(trader, monkeypatch, read):
    """BUG-94: reconcile_with_broker reported as clean what it could not read -
    each failed read (the proposals, the sleeve groups, the order journal, the
    positions) was swallowed into a WARNING and the report was built from
    empty inputs, with the same six keys as a complete one."""
    complete = await trader.reconcile_with_broker()
    _break(monkeypatch, trader, read)
    report = await trader.reconcile_with_broker()
    assert _says_a_read_failed(report, complete), (
        f'nothing in the report says that {read} could not be read: {report}')
