"""The early-close shift of a holding's time exit when the catalogue has no row for its conId.

Fix unit D97, owner decision 46: "a holding's exit never depends on a row an
operator can delete". A `close_by_time` exit is moved earlier on a day the
venue closes early (``AutoExecutor._close_by_today``), and the venue was read
from the catalogue row of the conId (``_venue_calendar``). `portfolio` - the
only universe many held instruments are in - is emptied at every trader
start, and an operator can remove a row: with none, the exit kept its stored
time, with a WARNING - 15:45 on a 13:00 close.

The rule, and each line of it is a test below:

  * with a catalogue row everything is as it was, and the row is remembered;
  * with NO row, the venue is that of the broker's own record of the position
    (``_held_contract``): the row of exactly that conId in the trader's
    COMPLETE position read, a finite non-zero position, carrying the record's
    contract. It is not remembered: a failed lookup never was, and a calendar
    taken from the record must not outlive the row's return;
  * with no row and no such record - an incomplete read, no such row, a zero
    or unreadable size, a row without a contract, a contract of another
    conId, a read that raises, an SDK without the snapshot - the lookup fails
    as it did, and the exit keeps its unshifted time and its WARNING.

Nothing here sends, cancels or refuses an order. (The unit's other executor
half - the stop and the close of such a holding by the broker's record - is
NOT built: tests/test_exits_without_a_catalogue_row.py says why.)
"""
from __future__ import annotations

import datetime as dt
import logging
from types import SimpleNamespace

import pandas as pd
import pytest
from ib_async import Contract

from test_auto_executor import FakeSDK
from trader.data.market_session import order_calendar
from trader.strategy.auto_executor import AutoExecutionError, AutoExecutor

HELD = 4721                     # the conId the executor holds; in no universe unless a test stores a row
EARLY_CLOSE = pd.Timestamp('2026-11-27 12:50')      # the day after Thanksgiving: the NYSE closes at 13:00


def record(con_id=HELD, symbol='BHP', exchange='NYSE', currency='USD', sec_type='STK'):
    """A position record's contract as IB reports it: the listing venue in ``exchange``."""
    return Contract(conId=con_id, symbol=symbol, secType=sec_type, exchange=exchange, currency=currency)


class HeldSDK(FakeSDK):
    """The fake SDK of tests/test_auto_executor.py with the trader's snapshot: position rows
    that carry the record's contract, as ``Trader.execution_snapshot`` sends them."""

    def __init__(self):
        super().__init__()
        self.rows = [dict(conId=HELD, position=4.0, avgCost=60.0, contract=record())]
        self.positions_read_complete = True
        self.snapshot_raises = None

    def execution_snapshot(self, intent_id='', order_ids=None):
        if self.snapshot_raises is not None:
            raise self.snapshot_raises
        return dict(complete=True, orders=[], positions_complete=self.positions_read_complete,
                    positions=list(self.rows), retry_safe=False, intent_outcome=None)


@pytest.fixture
def held(tmp_path):
    sdk = HeldSDK()
    executor = AutoExecutor(duckdb_path=str(tmp_path / 'held.duckdb'), paper_trading=True, cooldown_seconds=0,
                            sdk_factory=lambda: sdk)
    executor._reconciled = True
    yield executor, sdk
    executor.intents.journal.close()


# ---------------------------------------------------------------------------
# The broker's own record of the position
# ---------------------------------------------------------------------------

def test_the_record_is_the_row_of_that_conid_not_the_first(held):
    executor, sdk = held
    sdk.rows.insert(0, dict(conId=4036812, position=100.0, avgCost=45.0,
                            contract=record(con_id=4036812, exchange='ASX', currency='AUD')))
    assert executor._held_contract(HELD) is sdk.rows[1]['contract']
    assert executor._held_contract(4036812) is sdk.rows[0]['contract']
    assert executor._held_contract(1111) is None


def no_record(sdk):
    sdk.rows = []


def another_instrument_only(sdk):
    sdk.rows = [dict(conId=4036812, position=100.0, avgCost=45.0,
                     contract=record(con_id=4036812, exchange='ASX', currency='AUD'))]


def incomplete_read(sdk):
    sdk.positions_read_complete = False


def listed_at_zero(sdk):
    sdk.rows[0]['position'] = 0.0


def size_unreadable(sdk):
    sdk.rows[0]['position'] = float('nan')


def no_contract_in_the_row(sdk):
    del sdk.rows[0]['contract']


def a_contract_of_another_conid(sdk):
    sdk.rows[0]['contract'] = record(con_id=4036812, exchange='ASX', currency='AUD')


def the_read_raises(sdk):
    sdk.snapshot_raises = TimeoutError('execution_snapshot: no reply')


def no_snapshot_call(sdk):
    sdk.execution_snapshot = None                 # an SDK adapter without the snapshot


NOT_A_RECORD = [no_record, another_instrument_only, incomplete_read, listed_at_zero, size_unreadable,
                no_contract_in_the_row, a_contract_of_another_conid, the_read_raises, no_snapshot_call]


@pytest.mark.parametrize('state', NOT_A_RECORD, ids=lambda state: state.__name__)
def test_with_no_row_and_no_such_record_the_lookup_fails_and_the_exit_keeps_its_time(held, state, caplog):
    executor, sdk = held
    state(sdk)
    assert executor._held_contract(HELD) is None
    with pytest.raises(AutoExecutionError, match=f'conId {HELD} not found in universe DB'):
        executor._venue_calendar(HELD)
    with caplog.at_level(logging.WARNING):
        assert executor._close_by_today(HELD, dt.time(15, 45), EARLY_CLOSE) == dt.time(15, 45)
    assert 'early-close calendar unavailable for conId 4721' in caplog.text


# ---------------------------------------------------------------------------
# The early-close shift
# ---------------------------------------------------------------------------

def test_a_time_exit_with_no_row_is_shifted_on_an_early_close_of_the_records_venue(held, caplog):
    executor, sdk = held
    with caplog.at_level(logging.WARNING):
        shifted = executor._close_by_today(HELD, dt.time(15, 45), EARLY_CLOSE)
        ordinary = executor._close_by_today(HELD, dt.time(15, 45), pd.Timestamp('2026-11-25 12:50'))
    assert (shifted, ordinary) == (dt.time(12, 45), dt.time(15, 45))
    assert 'early-close calendar unavailable' not in caplog.text


def test_the_venue_of_a_holding_with_no_row_is_the_held_records_and_is_not_remembered(held):
    executor, sdk = held
    assert executor._venue_calendar(HELD) == order_calendar('NYSE', '', 'STK') is not None
    assert HELD not in executor._volatile('_venue_calendars', dict)

    # the record goes: the refusal it always was
    sdk.rows = []
    executor._snapshot_cache = None
    with pytest.raises(AutoExecutionError, match=f'conId {HELD} not found in universe DB'):
        executor._venue_calendar(HELD)

    # the row is back, on another venue than the record named: the row answers, and is remembered
    sdk.rows = [dict(conId=HELD, position=4.0, avgCost=60.0, contract=record())]
    executor._snapshot_cache = None
    row = SimpleNamespace(symbol='BHP', exchange='ASX', primaryExchange='ASX', currency='AUD', secType='STK',
                          conId=HELD)
    sdk.resolve = lambda symbol, **kwargs: [row] if symbol in (HELD, 'BHP') else []
    assert executor._venue_calendar(HELD) == order_calendar('ASX', 'ASX', 'STK') != order_calendar('NYSE', '', 'STK')
    assert executor._volatile('_venue_calendars', dict)[HELD] == order_calendar('ASX', 'ASX', 'STK')


def test_with_a_catalogue_row_the_record_is_not_read(held):
    executor, sdk = held
    sdk.snapshot_raises = AssertionError('the position read must not be asked when the catalogue answers')
    assert executor._venue_calendar(1111) == order_calendar('LSE', 'LSE', 'STK')
    assert executor._volatile('_venue_calendars', dict)[1111] == order_calendar('LSE', 'LSE', 'STK')


def test_a_round_the_clock_instrument_has_no_calendar_from_the_record_either(held):
    executor, sdk = held
    sdk.rows = [dict(conId=HELD, position=20000.0, avgCost=1.07,
                     contract=record(symbol='EUR', exchange='IDEALPRO', sec_type='CASH'))]
    assert executor._venue_calendar(HELD) is None
    assert executor._close_by_today(HELD, dt.time(15, 45), EARLY_CLOSE) == dt.time(15, 45)
