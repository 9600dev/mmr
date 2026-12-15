"""An exchange-rate table that cannot be READ (BUG-402).

``Trader.convert_notional`` asks ``Trader.fx_rates_to_base`` for the account's
rates. It read four kinds of error out of that call as "no rate" (KeyError,
TypeError, ValueError, AttributeError) and let any other through. Two things
followed, measured on the tree before the repair with the account feed raising
a RuntimeError, and with the reader raising an OverflowError:

  * an EXIT still went out, but the audit writer - which values every order
    for the trail - raised with it: no ORDER_SUBMITTED row was written for the
    exit, the log said ``DURABILITY DEGRADED: exit audit unavailable`` and the
    journal was marked degraded, although the journal was fine;
  * an OPENING order was not sent, and the caller was told so by the raw
    exception: ``REJECTED: intent simple:<id>: int too large to convert to
    float``, or the exception itself out of the RPC handler when the order ran
    under no durable intent.

Now the conversion answers "no rate" whatever the reader raises, with one
WARNING that carries the exception. The exit's row is written, marked "not
evaluable". And an opening order is still not sent, for every instrument - a
currency pair included: the concentration check does not apply to a CASH
order, so "no rate" by itself would have PLACED a currency opening that the
raising reader stopped (the missing-rate case places one today; that is the
owner's question, decision 123). It is answered with a reason that names the
exchange rates.

The line between the two kinds of failure is where it was. The four kinds the
conversion always read as "no rate" still are, also when they come out of the
reader: the same orders go out and the same are refused, and the WARNING is
the only thing new for them (the control at the end of this file).

HARM: an exit with no audit record and openings held back on a journal that
is healthy; a currency opening placed blind on a rate table nobody could read.
"""

from __future__ import annotations

import logging
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
from ib_async import Forex

from gate_harness import PATHS, audit, place, shut_down, submissions
from test_account_rows_order_paths import _by_amount, _sent, _trader
from trader.trading.executioner import EXCHANGE_RATES_UNREADABLE, exchange_rates_unreadable

EURUSD = 12087792

# The words a caller files a reply by (rule R9). The new reason carries none.
FILING_WORDS = ('UNKNOWN:', 'DEFERRED:', 'PARTIAL:', 'unknown', 'timeout', 'timed out', 'connection', 'reject',
                'refus', 'risk gate', 'margin', 'leverage')


def eurusd() -> Forex:
    return Forex('EURUSD', conId=EURUSD)


# --------------------------------------------------------------------------
# The two ways the table cannot be read
# --------------------------------------------------------------------------

def _the_reader_raises(error: Exception):
    """``fx_rates_to_base`` itself raises: every other account read is healthy,
    so an opening order gets as far as its valuation."""
    def apply(trader) -> None:
        def reader():
            raise error
        trader.fx_rates_to_base = reader
    return apply


def _the_account_feed_raises(trader) -> None:
    """``ib.accountValues()`` raises, so the real reader does: NetLiquidation
    cannot be read either."""
    def feed():
        raise RuntimeError('the account feed is broken')
    trader.client.ib.accountValues = feed


# name -> (what is done to the trader, text of the exception the WARNING carries)
UNREADABLE = {
    'the-reader-raises-OverflowError': (_the_reader_raises(OverflowError('int too large to convert to float')),
                                        'OverflowError: int too large to convert to float'),
    'the-reader-raises-RuntimeError': (_the_reader_raises(RuntimeError('rows changed size during iteration')),
                                       'RuntimeError: rows changed size during iteration'),
    'the-account-feed-raises': (_the_account_feed_raises, 'RuntimeError: the account feed is broken'),
}
# The states in which a STOCK opening reaches its valuation (with the whole
# feed down the leverage check has already refused it, naming NetLiquidation).
READER_ONLY = [name for name in UNREADABLE if name.startswith('the-reader')]


def _warnings(caplog) -> list:
    return [record.getMessage() for record in caplog.records if record.levelno >= logging.WARNING]


def _harness(tmp_path, durable: bool):
    trader, books = _trader(durable_dir=tmp_path if durable else None)
    books.quote(eurusd(), bid=1.08, ask=1.10)
    return trader, books


# --------------------------------------------------------------------------
# The conversion
# --------------------------------------------------------------------------

@pytest.mark.parametrize('error', [
    OverflowError('int too large to convert to float'), RuntimeError('the account feed is broken'),
    ConnectionError('socket closed'), ZeroDivisionError('division by zero'), OSError('disk'),
    AssertionError('rows'), LookupError('row'), Exception('anything'),
    # the four it always read as "no rate"
    KeyError('USD'), TypeError("'NoneType' object is not iterable"), ValueError('row'), AttributeError('ib'),
], ids=lambda error: type(error).__name__)
def test_the_conversion_answers_no_rate_whatever_the_reader_raises_and_says_so_once(error, caplog):
    trader, _ = _trader()
    assert trader.convert_notional(1_000.0, 'USD') == pytest.approx(1_420.0), 'the rate is there to be read'
    _the_reader_raises(error)(trader)
    with caplog.at_level(logging.WARNING):
        answers = (trader.convert_notional(1_000.0, 'USD'), trader.convert_notional(1_000.0, 'USD', 'JPY'))
    shut_down(trader)
    assert answers == (None, None)
    lines = [line for line in _warnings(caplog) if 'exchange rates could not be read' in line]
    assert len(lines) == 2, 'one WARNING for each conversion that could not be made'
    assert all(f'{type(error).__name__}: {error}' in line for line in lines), lines


def test_a_conversion_that_needs_no_rate_does_not_ask_for_one(caplog):
    """Nothing to convert, a blank currency, a value that is no amount: the
    reader is not called, so a table that cannot be read is not reported."""
    trader, _ = _trader()
    _the_reader_raises(RuntimeError('never asked'))(trader)
    with caplog.at_level(logging.WARNING):
        answers = [trader.convert_notional(5.0, 'BASE'), trader.convert_notional(5.0, 'JPY', 'JPY'),
                   trader.convert_notional(5.0, ''), trader.convert_notional(float('nan'), 'USD'),
                   trader.convert_notional(-1.0, 'USD')]
    shut_down(trader)
    assert answers == [5.0, 5.0, None, None, None]
    assert _warnings(caplog) == []


def test_a_missing_rate_is_no_rate_without_a_word_as_before(caplog):
    """The ordinary case - the table was read and holds no row for the
    currency - is not a table that cannot be read: nothing is logged."""
    trader, _ = _trader()
    with caplog.at_level(logging.WARNING):
        answers = (trader.convert_notional(1_000.0, 'NOK'), trader.convert_notional(1_000.0, 'USD', 'NOK'))
    shut_down(trader)
    assert answers == (None, None)
    assert _warnings(caplog) == []


# --------------------------------------------------------------------------
# (1) An exit is placed, and its audit record is written
# --------------------------------------------------------------------------

EXITS = {
    'close': (audit, 100, 'SELL', 100, None),
    'partial-close-at-a-limit': (audit, 500, 'SELL', 200, 10.0),
    'cover-of-a-short': (audit, -300, 'BUY', 300, None),
    'currency-close-at-a-limit': (eurusd, 20_000, 'SELL', 20_000, 1.08),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('durable', [True, False], ids=['durable-intent', 'no-intent'])
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('name', list(EXITS))
@pytest.mark.parametrize('state', list(UNREADABLE))
async def test_an_exit_is_placed_and_its_record_says_it_could_not_be_valued(tmp_path, state, name, path, durable,
                                                                            caplog):
    apply, carried = UNREADABLE[state]
    instrument, held, action, quantity, limit = EXITS[name]
    trader, books = _harness(tmp_path, durable)
    books.hold(instrument(), held)
    apply(trader)
    with caplog.at_level(logging.WARNING):
        result = await place(trader, path, instrument(), action, quantity, limit=limit)
    shut_down(trader)

    assert result.is_success(), result.error
    assert _sent(trader) == [(int(instrument().conId), action, float(quantity), 'MKT' if limit is None else 'LMT',
                              limit, None, 'Submitted')]
    # The record exists (it was lost), and says what is true of it.
    row, = submissions(trader.event_store.events)
    assert row.metadata['exit_class'] is True
    assert (row.metadata['notional'], row.metadata['notional_evaluable']) == (0.0, False)
    # The journal is not blamed for a fault of the account feed.
    lines = _warnings(caplog)
    assert not any('DURABILITY DEGRADED' in line for line in lines), lines
    assert not getattr(trader, '_journal_degraded', '')
    # One WARNING carries what the reader raised.
    said = [line for line in lines if 'exchange rates could not be read' in line]
    assert len(said) == 1 and carried in said[0], lines


# --------------------------------------------------------------------------
# (2) A stock opening is refused with a reason
# --------------------------------------------------------------------------

def _is_the_stated_refusal(result, trader) -> None:
    assert not result.is_success()
    assert EXCHANGE_RATES_UNREADABLE in result.error, result.error
    assert _sent(trader) == [] and submissions(trader.event_store.events) == []


@pytest.mark.asyncio
@pytest.mark.parametrize('durable', [True, False], ids=['durable-intent', 'no-intent'])
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('action, limit', [('BUY', 10.0), ('BUY', None), ('SELL', 10.0), ('SELL', None)],
                         ids=['buy-limit', 'buy-market', 'short-limit', 'short-market'])
@pytest.mark.parametrize('state', READER_ONLY)
async def test_a_stock_opening_is_refused_naming_the_valuation_and_the_exchange_rates(tmp_path, state, action, limit,
                                                                                      path, durable, caplog):
    """Before: the reader's exception was the answer (``REJECTED: intent
    ...: int too large to convert to float`` under a durable intent, the
    exception out of the handler without one). Nothing was sent then and
    nothing is sent now."""
    apply, carried = UNREADABLE[state]
    trader, _ = _harness(tmp_path, durable)
    apply(trader)
    with caplog.at_level(logging.WARNING):
        result = await place(trader, path, audit(), action, 100, limit=limit)
    shut_down(trader)

    _is_the_stated_refusal(result, trader)
    assert 'exchange rates' in result.error and 'valued' in result.error
    # The reply says what is known and leaves the exception to the log.
    assert carried not in result.error and carried.split(': ', 1)[1] not in result.error
    said = [line for line in _warnings(caplog) if 'exchange rates' in line and 'not sent' in line]
    assert len(said) == 1 and carried in said[0] and 'AUDIT' in said[0], _warnings(caplog)
    assert not any('DURABILITY DEGRADED' in line for line in _warnings(caplog))


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_with_the_whole_feed_down_a_stock_opening_keeps_the_refusal_it_had(tmp_path, path):
    """Control: the leverage check reads NetLiquidation from the same feed and
    refuses first, in its own words, as before."""
    trader, _ = _harness(tmp_path, True)
    _the_account_feed_raises(trader)
    result = await place(trader, path, audit(), 'BUY', 100, limit=10.0)
    shut_down(trader)
    assert not result.is_success() and _sent(trader) == []
    assert 'NetLiquidation could not be read' in result.error, result.error
    assert EXCHANGE_RATES_UNREADABLE not in result.error


# --------------------------------------------------------------------------
# (3) A currency opening is refused too: "no rate" alone would place it
# --------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('durable', [True, False], ids=['durable-intent', 'no-intent'])
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('action, limit, quoted', [
    ('BUY', 1.10, True), ('SELL', 1.08, True), ('BUY', None, True), ('SELL', None, True),
    # with market data dark the direct path hands the gate no value at all;
    # the order was stopped only by the audit writer's own conversion
    ('SELL', 1.08, False), ('BUY', 1.10, False),
    # a market order with no price to hand anywhere: see the docstring
    ('SELL', None, False), ('BUY', None, False),
], ids=['buy-limit', 'sell-limit', 'buy-market', 'sell-market', 'sell-limit-no-quote', 'buy-limit-no-quote',
        'sell-market-no-quote', 'buy-market-no-quote'])
@pytest.mark.parametrize('state', list(UNREADABLE))
async def test_a_currency_opening_is_refused_with_the_reason_and_not_sent(tmp_path, state, action, limit, quoted,
                                                                          path, durable, caplog):
    """The approver tier is off (the harness default) and a CASH order is
    exempt from the concentration check and the margin preview: nothing but
    the unreadable table stands between this order and the broker. Before
    the repair the reader's exception stopped it. A repair that only turns
    the exception into "no rate" places it - as a rate row that is merely
    missing does today - and fails here.

    ONE corner was SENT before and is refused now: the two ``market-no-quote``
    cases on the DIRECT path. With no snapshot and no streaming ticker the
    gate was handed no value and the audit writer had no price, so neither
    asked for a conversion and the reader never got to raise. The rule is the
    table, not the accident of who asks: an opening is not sent on a rate
    table that cannot be read. (On the proposal path the same order was
    stopped by the exception, like the rest.)"""
    apply, carried = UNREADABLE[state]
    trader, books = _harness(tmp_path, durable)
    assert trader.approver_required_above_usd == 0
    if not quoted:
        books.no_quote(eurusd())
    apply(trader)
    with caplog.at_level(logging.WARNING):
        result = await place(trader, path, eurusd(), action, 20_000, limit=limit)
    shut_down(trader)

    _is_the_stated_refusal(result, trader)
    said = [line for line in _warnings(caplog) if 'exchange rates' in line and 'not sent' in line]
    assert len(said) == 1 and carried in said[0] and 'EUR' in said[0], _warnings(caplog)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_the_same_currency_opening_is_placed_when_the_table_can_be_read(tmp_path, path):
    """Control: the harness places this order; only the reader differs above."""
    trader, _ = _harness(tmp_path, True)
    result = await place(trader, path, eurusd(), 'BUY', 20_000, limit=1.10)
    shut_down(trader)
    assert result.is_success(), result.error
    assert _sent(trader) == [(EURUSD, 'BUY', 20_000.0, 'LMT', 1.10, None, 'Submitted')]


# --------------------------------------------------------------------------
# A position-crossing order: the reduction stands, the opening part is refused
# --------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('state', READER_ONLY)
async def test_the_reduction_of_a_position_crossing_order_is_placed_and_its_opening_part_refused(
        tmp_path, state, path):
    """SELL 150 against 100 held. Before: the 100 went out with no audit row
    and the reply was the reader's exception (``UNKNOWN: intent ...`` on the
    proposal path). Now the 100 go out with their row, and the reply says
    PARTIAL with the reason the 50 were not sent."""
    apply, _ = UNREADABLE[state]
    trader, books = _harness(tmp_path, True)
    books.hold(audit(), 100)
    apply(trader)
    result = await place(trader, path, audit(), 'SELL', 150)
    shut_down(trader)

    assert _sent(trader) == [(100, 'SELL', 100.0, 'MKT', None, None, 'Submitted')]
    row, = submissions(trader.event_store.events)
    assert row.metadata['exit_class'] is True and row.metadata['notional_evaluable'] is False
    assert 'PARTIAL' in result.error and EXCHANGE_RATES_UNREADABLE in result.error, result.error
    assert 'UNKNOWN' not in result.error


# --------------------------------------------------------------------------
# An order sized from an AMOUNT has no size, as with a rate that is missing
# --------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('held, action', [(500, 'SELL'), (-500, 'BUY'), (0, 'BUY')],
                         ids=['sell-of-a-long', 'cover-of-a-short', 'open'])
@pytest.mark.parametrize('state', list(UNREADABLE))
async def test_an_order_sized_from_an_amount_has_no_size_when_the_table_cannot_be_read(tmp_path, state, held,
                                                                                       action):
    """500 CAD of a USD stock is no number of shares without the USD rate,
    whichever way the order trades. Not sent before (the reader's exception
    was the answer) and not sent now: it gets the words a MISSING rate has
    always had (tests/test_account_rows_order_paths.py), a reduction stated
    as an amount included. A reduction stated as a QUANTITY needs no rate and
    is placed: the tests above."""
    apply, carried = UNREADABLE[state]
    trader, books = _harness(tmp_path, True)
    if held:
        books.hold(audit(), held)
    apply(trader)
    result = await _by_amount(trader, action, 500.0)
    shut_down(trader)
    assert not result.is_success()
    assert 'Cannot size base-currency amount: FX rate unavailable' in result.error, result.error
    assert carried.split(': ', 1)[1] not in result.error
    assert _sent(trader) == [] and submissions(trader.event_store.events) == []


# --------------------------------------------------------------------------
# The reason, and the question the two order paths ask
# --------------------------------------------------------------------------

def test_the_reason_names_the_exchange_rates_and_carries_no_word_a_reply_is_filed_by():
    assert 'exchange rates' in EXCHANGE_RATES_UNREADABLE and 'not sent' in EXCHANGE_RATES_UNREADABLE
    lowered = EXCHANGE_RATES_UNREADABLE.lower()
    assert [word for word in FILING_WORDS if word.lower() in lowered] == []


@pytest.mark.parametrize('error', [OverflowError('too large'), RuntimeError('feed'), ConnectionError('socket'),
                                   ZeroDivisionError('zero'), Exception('anything')],
                         ids=lambda error: type(error).__name__)
def test_a_reader_that_raises_is_a_table_that_cannot_be_read(error):
    def reader():
        raise error
    assert exchange_rates_unreadable(SimpleNamespace(fx_rates_to_base=reader)) is error


@pytest.mark.parametrize('error', [KeyError('USD'), TypeError('rows'), ValueError('row'), AttributeError('ib')],
                         ids=lambda error: type(error).__name__)
def test_the_four_kinds_the_conversion_always_read_as_no_rate_are_not_that(error):
    def reader():
        raise error
    assert exchange_rates_unreadable(SimpleNamespace(fx_rates_to_base=reader)) is None


def test_a_table_that_was_read_and_a_trader_with_no_reader_are_not_that():
    """A table with no rows is a table that was read. And the fakes other
    tests hand the chokepoint - a mock, an object with no reader at all -
    are asked nothing they cannot answer."""
    assert exchange_rates_unreadable(SimpleNamespace(fx_rates_to_base=lambda: {})) is None
    assert exchange_rates_unreadable(SimpleNamespace(fx_rates_to_base=lambda: {'USD': 1.42})) is None
    assert exchange_rates_unreadable(MagicMock()) is None
    assert exchange_rates_unreadable(SimpleNamespace()) is None


# --------------------------------------------------------------------------
# Control: the line between "no rate" and "cannot be read" is where it was
# --------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('error', [TypeError("'NoneType' object is not iterable"), AttributeError('ib'),
                                   ValueError('row'), KeyError('USD')], ids=lambda error: type(error).__name__)
async def test_a_reader_error_the_conversion_always_read_as_no_rate_changes_no_order(tmp_path, error, path, caplog):
    """TODAY'S BEHAVIOUR, kept: these four kinds were "no rate" before the
    repair and are after it, so a stock opening is refused by the
    concentration check in its own words, and a currency opening is PLACED,
    as with a rate row that is missing (whether a currency opening may go out
    with no rate is the owner's question: decision 123). The repair adds the
    WARNING and nothing else."""
    trader, _ = _harness(tmp_path, True)
    _the_reader_raises(error)(trader)
    with caplog.at_level(logging.WARNING):
        stock = await place(trader, path, audit(), 'BUY', 100, limit=10.0)
        currency = await place(trader, path, eurusd(), 'BUY', 20_000, limit=1.10)
    shut_down(trader)

    assert not stock.is_success()
    assert 'no price available to value the position' in stock.error, stock.error
    assert currency.is_success(), currency.error
    assert _sent(trader) == [(EURUSD, 'BUY', 20_000.0, 'LMT', 1.10, None, 'Submitted')]
    row, = submissions(trader.event_store.events)
    assert row.metadata['notional_evaluable'] is False
    assert any('exchange rates could not be read' in line and type(error).__name__ in line
               for line in _warnings(caplog))
