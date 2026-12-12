"""An exit that propose cannot see: what the broker receives today.

``MMR.propose`` judges the exit legs of an entry that OPENS exposure, and it
decides "opens" from a position read of its own. When that read does not show
the position - it fails, answers NaN, answers flat because it is behind the
broker, or lists only another instrument with the same symbol - the entry is
treated as an opening, by design: "refusing a proposal costs a re-propose,
storing a stop that fires on fill does not" (pinned for a stock and for a
LIMIT entry by ``tests/invariants/test_exit_geometry.py``).

For a MARKET entry in an option, a future, an option on a future or a
currency pair - and in a stock pinned by conId with no venue stated - that
judgement is made against the wrong price or against none: ``propose`` asks
``snapshot(symbol, exchange, currency)``, which resolves a STOCK (BUG-99,
pinned strict-xfail in ``tests/test_propose_quote_identity.py``). So such a
proposal is stored, and when it is approved the server - which reads the
broker itself - classifies it as the exit it is, drops its legs and places it.

Remediation unit U06 repaired the quote (the proposed instrument's own), and
the review of 2026-12-13 measured what that did to these orders, end to end
on 455 scenarios: 75 orders that are placed today were refused at propose,
and 84 more were placed only after a quote request that is not made today. A
refusal and a wait on a path an exit takes were not that unit's to add, so
the repair was reverted and went back to the owner; it is kept on the branch
``held/u06-with-bug99``. Sections 1 to 6 of this file are those scenarios, as
tests. Every case in them fails with that repair applied.

What they state is what reaches the BROKER, and only for orders that reduce a
position the broker holds: none of them is about an entry that opens, and for
an order that crosses the position only its reducing part is stated. It is
not a statement that storing a leg on the wrong side is right - for an entry
that really opens it is the defect. A change to ``propose`` that makes one of
these fail refuses or delays an order the server classifies as an exit and
today's code sends: that needs the owner's answer first, and the cases the
answer names are then rewritten with it.

Section 0 holds the harness to its own labels. With today's code every way
of hiding a position has the same outcome, so a read that hid it in another
way than its name says would pass every case below, and so would a quote
recorder that records nothing.

Prices are ``tests/non_stock_harness.py``'s: the stock 10.00, the option
0.50, the future 5.00, the option on the future 2.00, the pair 0.86 (no last
trade: its midpoint). A namesake - the stock beside the option - trades at
seven times its type's price (70.00).
"""
from __future__ import annotations

import math

import pytest

from non_stock_harness import INSTRUMENTS, one_calendar_day, retire_traders  # noqa: F401  (autouse fixtures)
from trader import sdk as sdk_module
from trader.trading.position_sizing import PositionSizingConfig
from trader.trading.proposal import ExecutionSpec
from unseen_position_harness import NAMINGS, POSITION_READS, Stage, naming_arguments, play

OWN = {'STK': 10.0, 'OPT': 0.50, 'FUT': 5.0, 'FOP': 2.0, 'CASH': 0.86}     # each instrument's own reference price
HELD = {'STK': 100, 'OPT': 3, 'FUT': 2, 'FOP': 2, 'CASH': 20_000}           # the position, before its sign
MORE = {'STK': 150, 'OPT': 5, 'FUT': 3, 'FOP': 3, 'CASH': 30_000}           # more than is held: crosses it

NOT_A_STOCK = ('OPT', 'FUT', 'FOP', 'CASH')
# No stock carries these three's symbol on their venue, so today's
# snapshot(symbol, venue, currency) resolves nothing for them: their legs are
# judged against no price and no quote is asked for. The option's are judged
# against its namesake's 70.00 - which a BUY's stop above 0.50 passes and a
# SELL's stop below 0.50 does not, so the option's CLOSE with such a stop is
# refused today (the defect itself, in the other direction) and is not here.
NO_STOCK_OF_THAT_NAME_ON_ITS_VENUE = ('FUT', 'FOP', 'CASH')


def _stop(price: float) -> dict:
    return dict(order_type='MARKET', exit_type='STOP_LOSS', stop_loss_price=round(price, 4))


def _order(kind: str, action: str, quantity: float, **changes) -> dict:
    """A market order in the instrument with no parent, as the broker received it."""
    order = dict(con_id=int(INSTRUMENTS[kind]().conId), action=action, quantity=float(quantity), order_type='MKT',
                 stop=None, parent=0, status='Submitted')
    order.update(changes)
    return order


def _cover(kind: str) -> dict:
    """BUY the whole short back, carrying a stop at four times the instrument's
    own price: above the market, where a long's stop fires the moment it exists."""
    return dict(kind=kind, held=-HELD[kind], action='BUY', quantity=HELD[kind], spec=_stop(OWN[kind] * 4.0))


def _close(kind: str) -> dict:
    """SELL the whole long, carrying a stop at half the instrument's own price:
    below the market, where a short's stop fires the moment it exists."""
    return dict(kind=kind, held=HELD[kind], action='SELL', quantity=HELD[kind], spec=_stop(OWN[kind] * 0.5))


def _unseen(directory, fires_on_fill: bool = True, **arguments) -> dict:
    """``play``, with the premises every case of sections 1 to 6 rests on
    checked rather than assumed:

    * the broker holds the position, on the other side of the order;
    * the SDK's own question - does this entry reduce a position? - is
      answered NO (otherwise the case is an exit propose CAN see, which is
      stored with and without the repair and states nothing here);
    * the stop is on the side of the instrument's OWN price that the leg
      check refuses for an opening entry (``fires_on_fill``) - or, for the one
      row that says so, on the side it accepts.
    """
    kind, held, action = arguments['kind'], arguments['held'], arguments['action']
    assert held and (held > 0) == (action == 'SELL')
    judged = ExecutionSpec.from_dict(dict(arguments['spec'])).validate(action=action, reference_price=OWN[kind])
    assert bool(judged) == fires_on_fill, judged

    report = play(directory, **arguments)
    assert (int(INSTRUMENTS[kind]().conId), float(held)) in report['book']
    assert report['propose_sees_a_reduction'] is False, 'this read was meant to hide the position from propose'
    return report


def _cases(table: dict) -> list:
    """Every row of ``table`` for each instrument it is stated for, named by
    symbol and pinned by conId."""
    return [pytest.param(name, kind, naming, id=f'{name}, {kind}, {naming}')
            for name, row in table.items() for kind in row[0] for naming in ('pinned', 'by symbol')]


# --------------------------------------------------------------------------
# 0. The harness is what its labels say
# --------------------------------------------------------------------------

def test_each_position_read_tells_the_sdk_what_its_name_says(tmp_path):
    """Short 3 options and long 500 of the stock that shares their symbol.
    Under every read the BROKER's book is that; what the SDK is told is what
    the read is called, and its question "does a BUY of the option reduce a
    position?" is answered yes under 'the book' alone."""
    stage = Stage(tmp_path, 'OPT', held=-3, namesake_held=500.0)
    option, stock = stage.con_id, int(stage.namesakes[0].conId)
    book = [(stock, 500.0), (option, -3.0)]
    assert stage.book() == book

    def told() -> list:
        return [(int(row.contract.conId), float(row.position)) for row in stage.desk.get_positions()]

    seen = {}
    for read in POSITION_READS:
        stage.desk.position_read = read
        if read == 'the book':
            assert sorted(told()) == book
        elif read == 'flat':
            assert told() == []
        elif read == 'only the namesake':
            assert told() == [(stock, 500.0)]
        elif read == 'not a number':
            assert sorted(con_id for con_id, _size in told()) == [stock, option]
            assert all(math.isnan(size) for _con_id, size in told())
        else:
            assert read == 'no answer'
            with pytest.raises(TimeoutError):
                stage.desk.get_positions()
        seen[read] = stage.sdk._entry_reduces_position(option, 'BUY')
        assert stage.book() == book, 'the server reads the broker, whatever the SDK is told'
    assert seen == {read: read == 'the book' for read in POSITION_READS}

    # ... and play() reports both: the same cover, seen and not seen.
    cover = dict(kind='OPT', held=-3, action='BUY', quantity=3)
    visible = play(tmp_path / 'visible', **cover)
    hidden = play(tmp_path / 'hidden', position_read='flat', **cover)
    assert visible['book'] == hidden['book'] == [(option, -3.0)]
    assert (visible['propose_sees_a_reduction'], hidden['propose_sees_a_reduction']) == (True, False)


def test_each_naming_hands_propose_what_its_name_says():
    future = INSTRUMENTS['FUT']()
    stated = dict(sec_type='FUT', exchange='CME', currency='USD')
    assert {naming: naming_arguments(future, naming) for naming in NAMINGS} == {
        'by symbol': dict(stated, metadata=None),
        'pinned': dict(stated, metadata={'con_id': 300}),
        'pinned as conId': dict(stated, metadata={'conId': 300}),
        'pinned, no venue': dict(sec_type='FUT', metadata={'con_id': 300}),
    }


def test_the_report_tells_a_quote_a_refusal_a_child_order_and_darkness(tmp_path):
    """What a report can say, through the one kind of order that needs a price
    twice: an OPENING buy of 10 shares of the stock with a stop. propose judges
    the stop against the stock's own quote, and the server values an opening
    order before it places it.

    A sound stop, with market data: the quote request is in the report, and
    the broker receives the entry and, as its child, the stop. The stop above
    the price: refused at propose, in those words; nothing reaches the broker.
    Dark: the request is made and not answered - so nothing judges the stop
    and the proposal is stored - and the server refuses to open what it cannot
    value."""
    opening = dict(kind='STK', held=0, action='BUY', quantity=10, naming='by symbol')
    stock = int(INSTRUMENTS['STK']().conId)

    lit = play(tmp_path / 'lit', spec=_stop(5.0), **opening)
    assert lit['stored'] and lit['refusal'] is None and stock in lit['quoted']
    assert lit['approved'], lit['error']
    entry, stop = lit['orders']
    assert entry == _order('STK', 'BUY', 10)
    assert stop == _order('STK', 'SELL', 10, order_type='STP', stop=5.0, parent=stop['parent']) and stop['parent'] != 0

    refused = play(tmp_path / 'refused', spec=_stop(40.0), **opening)
    assert refused['stored'] is False and 'stop_loss_price 40 is at or above the current price 10' in refused['refusal']
    assert refused['approved'] is None and refused['orders'] == []

    dark = play(tmp_path / 'dark', spec=_stop(5.0), dark=True, **opening)
    assert dark['stored'] and stock in dark['quoted']
    assert dark['approved'] is False and dark['orders'] == []

    stage = Stage(tmp_path / 'stage', 'FUT', held=-2)
    assert stage.desk.get_snapshot(stage.contract, False).last == OWN['FUT']
    stage.go_dark()
    with pytest.raises(RuntimeError, match='10197'):
        stage.desk.get_snapshot(stage.contract, False)
    assert stage.desk.quoted == [stage.con_id, stage.con_id], 'a request that fails was still a request'
    assert stage.trader.client.ib.tickers() == []


# --------------------------------------------------------------------------
# 1. The read that hides the position, in each of its forms
# --------------------------------------------------------------------------

# name -> (the instruments it is stated for, the exit, play() arguments beyond the exit)
_HIDDEN = {
    'a cover while the SDK is told the account is flat': (NOT_A_STOCK, _cover, dict(position_read='flat')),
    'a close while the SDK is told the account is flat': (
        NO_STOCK_OF_THAT_NAME_ON_ITS_VENUE, _close, dict(position_read='flat')),
    'a cover while the position read does not answer': (NOT_A_STOCK, _cover, dict(position_read='no answer')),
    'a close while the position read does not answer': (
        NO_STOCK_OF_THAT_NAME_ON_ITS_VENUE, _close, dict(position_read='no answer')),
    'a cover while the position read answers NaN': (NOT_A_STOCK, _cover, dict(position_read='not a number')),
    'a close while the read lists only the namesake': (
        NO_STOCK_OF_THAT_NAME_ON_ITS_VENUE, _close, dict(position_read='only the namesake')),
    'a cover while the namesake is held long and the read does not answer': (
        NOT_A_STOCK, _cover, dict(position_read='no answer', namesake_held=500.0)),
}


@pytest.mark.parametrize('name, kind, naming', _cases(_HIDDEN))
def test_an_exit_propose_cannot_see_is_stored_approved_and_placed_alone(tmp_path, name, kind, naming):
    """The broker holds the position and the order takes all of it back, with
    a stop on the side that would fire on fill if the order opened. The SDK's
    own position read does not show the position - a read that ANSWERS and is
    behind the broker ('flat', 'only the namesake', NaN) as much as one that
    fails.

    Today the proposal is stored, approval succeeds, and the broker holds
    exactly one order: the exit, with no stop beside it and nothing cancelled.
    (A plain stock named by its symbol is refused in this state, with and
    without the repair: its legs are judged against its own price, which is
    the rule the spec pins.)"""
    _kinds, exit_, how = _HIDDEN[name]
    arguments = exit_(kind)
    report = _unseen(tmp_path, naming=naming, **arguments, **how)

    assert report['stored'], f'an exit was refused at propose: {report["refusal"]}'
    assert report['approved'], report['error']
    assert report['orders'] == [_order(kind, arguments['action'], HELD[kind])]
    assert report['cancelled'] == []
    if 'namesake_held' in how:
        assert len(report['book']) == 2, 'the namesake is held beside it'


# --------------------------------------------------------------------------
# 2. ... however the proposal names its instrument
# --------------------------------------------------------------------------

_OTHER_PINS = [
    # The other spelling of the key, with type, venue and currency stated.
    *[(kind, 'pinned as conId') for kind in NOT_A_STOCK],
    # The pin is the whole identity. Here the STOCK is in the same state as
    # the others: its ticker alone names two listings (New York and London),
    # so today's snapshot(symbol) is ambiguous and nothing judges its legs.
    *[(kind, 'pinned, no venue') for kind in ('STK', *NOT_A_STOCK)],
]


@pytest.mark.parametrize('kind, naming', _OTHER_PINS, ids=[f'{kind}, {naming}' for kind, naming in _OTHER_PINS])
def test_a_cover_propose_cannot_see_is_placed_under_either_pin(tmp_path, kind, naming):
    """The same cover while the position read does not answer, pinned under
    the ``conId`` key and pinned with the conId as its only identity."""
    report = _unseen(tmp_path, naming=naming, position_read='no answer', **_cover(kind))

    assert report['stored'], f'an exit was refused at propose: {report["refusal"]}'
    assert report['approved'], report['error']
    assert report['orders'] == [_order(kind, 'BUY', HELD[kind])]
    assert report['cancelled'] == []


# --------------------------------------------------------------------------
# 3. Beside the operator's working stop
# --------------------------------------------------------------------------

@pytest.mark.parametrize('naming', ['pinned', 'by symbol'])
@pytest.mark.parametrize('kind', NOT_A_STOCK)
def test_the_operator_s_stop_is_cancelled_and_the_cover_placed(tmp_path, kind, naming):
    """A BUY stop for the whole short is working (the operator's own), and the
    operator proposes the cover while the SDK's position read does not answer.
    Today the server cancels that stop to make room and places the cover: the
    short is left with the one order that closes it. (With the repair the
    proposal was refused. Nothing was cancelled, so no protection was lost -
    and nothing covered the short either.)"""
    trigger = round(OWN[kind] * 1.2, 4)
    report = _unseen(tmp_path, naming=naming, position_read='no answer', working_stop=trigger, **_cover(kind))

    assert report['stored'], f'an exit was refused at propose: {report["refusal"]}'
    assert report['approved'], report['error']
    the_stop = _order(kind, 'BUY', HELD[kind], order_type='STP', stop=trigger, status='Cancelled')
    assert report['working'] == [the_stop] and report['cancelled'] == [the_stop]
    assert report['orders'] == [_order(kind, 'BUY', HELD[kind])]


# --------------------------------------------------------------------------
# 4. An order that crosses the position
# --------------------------------------------------------------------------

_CROSSING = {
    'a buy larger than the short while the position read does not answer': (
        NOT_A_STOCK, _cover, dict(position_read='no answer')),
    'a sell larger than the long while the SDK is told the account is flat': (
        NO_STOCK_OF_THAT_NAME_ON_ITS_VENUE, _close, dict(position_read='flat')),
}


@pytest.mark.parametrize('name, kind, naming', _cases(_CROSSING))
def test_the_part_that_reduces_is_placed_when_the_order_crosses_a_position_propose_cannot_see(
        tmp_path, name, kind, naming):
    """The order is larger than the position, so the server splits it: the
    part that takes the position to zero, then a remainder that opens the
    other way. Today the proposal is stored and the FIRST order the broker
    receives is the reduction - the whole position, at the market, with no
    parent.

    Only that is stated. What becomes of the remainder (today it is placed
    with the stop that fires on fill - BUG-44, the server's own leg check) is
    not this file's to hold, and neither is approve's verdict on the whole."""
    _kinds, exit_, how = _CROSSING[name]
    arguments = dict(exit_(kind), quantity=MORE[kind])
    assert arguments['quantity'] > abs(arguments['held'])
    report = _unseen(tmp_path, naming=naming, **arguments, **how)

    assert report['stored'], f'an order that reduces a position was refused at propose: {report["refusal"]}'
    assert report['orders'][:1] == [_order(kind, arguments['action'], HELD[kind])]
    assert report['cancelled'] == []


# --------------------------------------------------------------------------
# 5. A proposal propose sizes itself
# --------------------------------------------------------------------------

@pytest.fixture
def one_sizing_configuration(monkeypatch):
    """The sizer's inputs do not come from this machine's ~/.config/mmr."""
    config = PositionSizingConfig(base_position_usd=10_000.0, min_position_usd=1.0, max_position_usd=1_000_000.0,
                                  volatility_adjustment=False)
    monkeypatch.setattr(PositionSizingConfig, 'load', staticmethod(lambda path=None: config))
    monkeypatch.setattr(sdk_module, '_gate_daily_loss_limit', lambda: 2_000.0)


@pytest.mark.parametrize('naming', ['pinned', 'by symbol'])
@pytest.mark.parametrize('kind', NOT_A_STOCK)
def test_a_cover_propose_sizes_itself_reaches_the_broker_as_a_reduction(
        tmp_path, one_sizing_configuration, kind, naming):
    """No quantity and no amount: propose sizes the BUY, and approval turns the
    amount into a quantity at the instrument's price. The position read does
    not answer and the stop is above the instrument's own price.

    Today the proposal is stored and the first order at the broker is a BUY at
    the market, with no parent, for no more than the short: a reduction,
    whatever the sizer made of it (for the pair it is a part of the short; for
    the others the sized order is larger than the short and its remainder
    follows - not stated here, as above)."""
    report = _unseen(tmp_path, naming=naming, position_read='no answer', **dict(_cover(kind), quantity=None))

    assert report['stored'], f'an order that reduces a position was refused at propose: {report["refusal"]}'
    assert report['orders'], report['error']
    first = report['orders'][0]
    assert 0 < first['quantity'] <= HELD[kind]
    assert first == _order(kind, 'BUY', first['quantity'])
    assert report['cancelled'] == []


# --------------------------------------------------------------------------
# 6. No wait that is not there today
# --------------------------------------------------------------------------

_NO_QUOTE_TODAY = {
    # The stop is on the RIGHT side of the instrument's own price (half of it,
    # under a BUY): nothing the repair refused. It asked for the quote first.
    'a cover with its stop below the price, while the SDK is told the account is flat': dict(
        position_read='flat', stop_at=0.5, fires_on_fill=False),
    # Market data is dark for the SDK and for the server (10197) and the
    # position read does not answer: a quote request made now ends in an error
    # at best, and the cover does not need one.
    'a cover with its stop above the price, market data dark, the read does not answer': dict(
        position_read='no answer', stop_at=4.0, dark=True),
}


@pytest.mark.parametrize('naming', ['pinned', 'by symbol'])
@pytest.mark.parametrize('kind', NO_STOCK_OF_THAT_NAME_ON_ITS_VENUE)
@pytest.mark.parametrize('name', sorted(_NO_QUOTE_TODAY))
def test_propose_asks_for_no_quote_before_it_stores_an_exit_it_cannot_see(tmp_path, name, kind, naming):
    """For a future, an option on a future and a pair, proposing such a cover
    asks trader_service for no quote at all today, and the cover is placed
    alone. A quote request in front of it is a wait in front of an exit: the
    remediation plan's probe measured 4 to 15 s for a currency pair's quote.
    (The option asks for one quote today - its namesake stock's, the defect -
    so there the repair changed which, not whether.)"""
    how = dict(_NO_QUOTE_TODAY[name])
    arguments = dict(_cover(kind), spec=_stop(OWN[kind] * how.pop('stop_at')))
    report = _unseen(tmp_path, naming=naming, **arguments, **how)

    assert report['stored'], f'an exit was refused at propose: {report["refusal"]}'
    assert report['quoted'] == [], 'propose waited for a quote before it stored the cover'
    assert report['approved'], report['error']
    assert report['orders'] == [_order(kind, 'BUY', HELD[kind])]
    assert report['cancelled'] == []
