"""Exits in an option, a future and a pair, before and after their proposals are sized on their own quote (decision 41, unit D109).

``MMR.propose`` now sizes a proposal that states no size, in an instrument
that is not a stock, on that instrument's own quote and without bars
(``tests/test_propose_non_stock_sized_on_its_own_quote.py``). No order is
sent at propose; this file states what then reaches the BROKER, through the
real ``MMR.propose`` / ``approve``, the real ``TraderServiceApi`` and
``Trader`` and a fake broker (``tests/unseen_position_harness.py``), and was
run on the tree before the change (e587cf33) and on the tree with it.

  1. An exit that states its size - every executor close, every ``mmr close``,
     every proposal with a quantity or an amount - does not reach the sizing
     block: five exits, order by order. IDENTICAL on both trees.

  2. An exit proposed with NO size (``propose SYM SELL --sectype OPT`` against
     a held long). The sizer chooses an amount and approval turns it into
     contracts, as before; the amount now comes from the instrument's own
     quote. This is the difference the owner's answer accepts ("Its own
     quote"), and each row states both sides of it:
       * a quote request for the instrument itself stands where the namesake
         stock's stood (the option) or where none did (the future, the option
         on it and the pair, whose symbol no stock carries on their venue);
       * the size changes with the instrument's own spread: the option's and
         the future's are wide here, so half as many contracts are closed;
         the pair's is tight and its size is what it was;
       * whatever the sizer makes of it, the part that reduces the position is
         placed first and whole, as before; only the remainder of an order
         larger than the position - an opening - changes size.
     Nothing is refused, and nothing is cancelled that was not.

  3. An exit propose cannot SEE (its position read fails or is behind the
     broker), proposed with no size and carrying a stop on the wrong side of
     the instrument's own price. Its legs are judged as they always were -
     against the namesake stock's quote, or against none - and NOT against
     the sizing quote now in hand: judged against its own price the cover is
     refused at propose (the repair of BUG-99's other half, reverted for
     exactly this; ``tests/test_exits_propose_cannot_see.py`` section 5 holds
     the same orders).

Prices are ``tests/non_stock_harness.py``'s: the option 0.45 / 0.55, the
future 4.90 / 5.10, the option on the future 1.90 / 2.10, the pair
0.8599 / 0.8601; the stock that carries the option's symbol trades at 70.00.
"""
from __future__ import annotations

import pytest

from non_stock_harness import INSTRUMENTS, one_calendar_day, retire_traders  # noqa: F401  (autouse fixtures)
from trader import sdk as sdk_module
from trader.trading.position_sizing import PositionSizingConfig
from unseen_position_harness import play

NAMESAKE_STOCK = int(INSTRUMENTS['STK']().conId)       # carries the option's symbol


def _id(kind: str) -> int:
    return int(INSTRUMENTS[kind]().conId)


def _order(kind: str, action: str, quantity: float, **changes) -> dict:
    """A market order in the instrument with no parent, as the broker received it."""
    order = dict(con_id=_id(kind), action=action, quantity=float(quantity), order_type='MKT', stop=None, parent=0,
                 status='Submitted')
    order.update(changes)
    return order


@pytest.fixture(autouse=True)
def one_sizing_configuration(monkeypatch):
    """The sizer's inputs do not come from this machine's ~/.config/mmr."""
    config = PositionSizingConfig(base_position_usd=10_000.0, min_position_usd=1.0, max_position_usd=1_000_000.0,
                                  volatility_adjustment=False)
    monkeypatch.setattr(PositionSizingConfig, 'load', staticmethod(lambda path=None: config))
    monkeypatch.setattr(sdk_module, '_gate_daily_loss_limit', lambda: 2_000.0)


# --------------------------------------------------------------------------
# 1. Exits that state their size: identical before and after
# --------------------------------------------------------------------------

_THE_PAIR_S_STOP = _order('CASH', 'BUY', 20_000, order_type='STP', stop=0.9, status='Cancelled')

# name -> (play() arguments, the orders the broker receives, the working orders that are cancelled)
SIZED_EXITS = {
    'a plain close of the long option': (
        dict(kind='OPT', held=3, action='SELL', quantity=3), [_order('OPT', 'SELL', 3)], []),
    'a partial close of the long future': (
        dict(kind='FUT', held=2, action='SELL', quantity=1), [_order('FUT', 'SELL', 1)], []),
    'the cover of the short pair beside the operator\'s working stop': (
        dict(kind='CASH', held=-20_000, action='BUY', quantity=20_000, working_stop=0.9),
        [_order('CASH', 'BUY', 20_000)], [_THE_PAIR_S_STOP]),
    'a sell larger than the long option: its reduction, then the remainder': (
        dict(kind='OPT', held=3, action='SELL', quantity=5), [_order('OPT', 'SELL', 3), _order('OPT', 'SELL', 2)], []),
    'a buy larger than the short option on the future, named by symbol': (
        dict(kind='FOP', held=-2, action='BUY', quantity=3, naming='by symbol'),
        [_order('FOP', 'BUY', 2), _order('FOP', 'BUY', 1)], []),
}


@pytest.mark.parametrize('name', sorted(SIZED_EXITS))
def test_an_exit_that_states_its_size_reaches_the_broker_as_it_did(tmp_path, name):
    """The sizing block does not run for it: no quote is asked for (a
    reduction propose can see asks for none), and the orders and cancels are
    the ones the tree before the change produced."""
    arguments, orders, cancelled = SIZED_EXITS[name]
    report = play(tmp_path, **arguments)

    assert report['propose_sees_a_reduction'] is True
    assert report['stored'] and report['quoted'] == []
    assert report['approved'], report['error']
    assert report['orders'] == orders
    assert report['cancelled'] == cancelled


def test_a_strategys_close_is_never_sized_here_and_is_sent_as_it_was(tmp_path, monkeypatch):
    """A real ``AutoExecutor`` holds four shares with its stop working; the
    strategy signals SELL. Its close states its quantity: nothing is sized,
    the SDK is asked for no snapshot, and the broker receives what it
    received - the stop's cancel, then the close of four under the strategy's
    name."""
    from test_forex_quote_orders_at_the_broker import (
        CLOSE_OF_4, STRATEGY, TRADED, a_strategys_holding, rows, the_strategy_signals_sell)

    with a_strategys_holding(tmp_path, monkeypatch) as (world, executor, ts):
        sdk = executor._get_sdk()
        asked: list = []
        sdk.snapshot = lambda *args, **kwargs: asked.append((args, kwargs))

        the_strategy_signals_sell(world, executor, ts)

        assert asked == []
        assert rows(world.orders[2:]) == [CLOSE_OF_4]
        assert world.broker.cancels == [2]
        assert executor.state.open_position(STRATEGY, TRADED['con_id']) is not None      # nothing has filled
        closes = [row for row in sdk._prop_store.query() if row.action == 'SELL']
        assert len(closes) == 1 and closes[0].quantity == 4
        assert 'sizing_result' not in closes[0].metadata and 'auto_sized' not in closes[0].metadata


# --------------------------------------------------------------------------
# 2. Exits proposed with no size: the accepted difference, row by row
# --------------------------------------------------------------------------

# name -> (play() arguments,
#          BEFORE: the quotes asked for, the orders - measured on e587cf33 and not asserted here;
#          NOW:    the quotes asked for, the orders,
#          the working orders that are cancelled - the same before and now)
UNSIZED_EXITS = {
    'the close of a long of 500 options: a part of it': (
        dict(kind='OPT', held=500, action='SELL'),
        ([NAMESAKE_STOCK], [_order('OPT', 'SELL', 60)]),
        ([_id('OPT')], [_order('OPT', 'SELL', 30)]), []),
    'the close of a long of 500 options, named by symbol': (
        dict(kind='OPT', held=500, action='SELL', naming='by symbol'),
        ([NAMESAKE_STOCK], [_order('OPT', 'SELL', 60)]),
        ([_id('OPT')], [_order('OPT', 'SELL', 30)]), []),
    'the close of a long of 100 futures: a part of it': (
        dict(kind='FUT', held=100, action='SELL'),
        ([], [_order('FUT', 'SELL', 12)]),
        ([_id('FUT')], [_order('FUT', 'SELL', 6)]), []),
    'the close of a long of 3 options: all of it, then a remainder that opens': (
        dict(kind='OPT', held=3, action='SELL'),
        ([NAMESAKE_STOCK], [_order('OPT', 'SELL', 3), _order('OPT', 'SELL', 57)]),
        ([_id('OPT')], [_order('OPT', 'SELL', 3), _order('OPT', 'SELL', 27)]), []),
    'the cover of a short of 3 options: all of it, then a remainder that opens': (
        dict(kind='OPT', held=-3, action='BUY'),
        ([NAMESAKE_STOCK], [_order('OPT', 'BUY', 3), _order('OPT', 'BUY', 57)]),
        ([_id('OPT')], [_order('OPT', 'BUY', 3), _order('OPT', 'BUY', 27)]), []),
    'the close of a long of 2 futures: all of it, then a remainder that opens': (
        dict(kind='FUT', held=2, action='SELL'),
        ([], [_order('FUT', 'SELL', 2), _order('FUT', 'SELL', 10)]),
        ([_id('FUT')], [_order('FUT', 'SELL', 2), _order('FUT', 'SELL', 4)]), []),
    'the close of a long of 2 options on the future: all of it, then a remainder that opens': (
        dict(kind='FOP', held=2, action='SELL'),
        ([], [_order('FOP', 'SELL', 2), _order('FOP', 'SELL', 28)]),
        ([_id('FOP')], [_order('FOP', 'SELL', 2), _order('FOP', 'SELL', 13)]), []),
    'the cover of a short pair: a part of it, the same part': (
        dict(kind='CASH', held=-20_000, action='BUY'),
        ([], [_order('CASH', 'BUY', 2_790)]),
        ([_id('CASH')], [_order('CASH', 'BUY', 2_790)]), []),
    'the cover of a short pair beside the operator\'s working stop': (
        dict(kind='CASH', held=-20_000, action='BUY', working_stop=0.9),
        ([], [_order('CASH', 'BUY', 2_790)]),
        ([_id('CASH')], [_order('CASH', 'BUY', 2_790)]), [_THE_PAIR_S_STOP]),
    'the close of a long pair, named by symbol': (
        dict(kind='CASH', held=5_000, action='SELL', naming='by symbol'),
        ([], [_order('CASH', 'SELL', 2_790)]),
        ([_id('CASH')], [_order('CASH', 'SELL', 2_790)]), []),
}


@pytest.mark.parametrize('name', sorted(UNSIZED_EXITS))
def test_an_exit_proposed_with_no_size_is_sized_on_its_own_quote_and_placed(tmp_path, name):
    """Stored, approved and placed, on both trees. Now: one quote request, for
    the instrument itself, and the size its own spread gives."""
    arguments, _before, (quoted, orders), cancelled = UNSIZED_EXITS[name]
    report = play(tmp_path, **arguments)

    assert report['propose_sees_a_reduction'] is True
    assert report['stored'] and report['refusal'] is None
    assert report['quoted'] == quoted
    assert report['approved'], report['error']
    assert report['orders'] == orders
    assert report['cancelled'] == cancelled


@pytest.mark.parametrize('name', sorted(UNSIZED_EXITS))
def test_the_part_that_reduces_the_position_is_the_first_order_and_never_larger_than_it_was(tmp_path, name):
    """What the difference cannot be: the reduction is not refused, not
    delayed behind anything but its own quote, and where the sized order is
    larger than the position the reducing part is the WHOLE position, as it
    was. (Where the sized order is a part of the position, the part is the
    sizer's - the one thing the answer changes.)"""
    arguments, (_quoted_before, before), (_quoted, now), cancelled = UNSIZED_EXITS[name]
    held = abs(arguments['held'])

    assert now[0] == dict(before[0], quantity=now[0]['quantity']), 'the same order, but for its size'
    assert 0 < now[0]['quantity'] <= held
    if len(before) > 1:                                   # the sized order crossed the position
        assert now[0]['quantity'] == before[0]['quantity'] == held
    report = play(tmp_path, **arguments)
    assert report['orders'][0] == now[0] and report['cancelled'] == cancelled


def test_with_market_data_dark_the_unsized_close_is_stored_and_approval_answers_as_it_did(tmp_path):
    """Dark, the sizer runs without liquidity and the proposal is stored - as
    before. Approval cannot turn an amount into contracts without a price and
    says so, sending nothing - as before (state the size and the close goes
    out: section 1)."""
    report = play(tmp_path, kind='OPT', held=3, action='SELL', dark=True)

    assert report['stored'] and report['refusal'] is None
    assert report['approved'] is False and '10197' in report['error']
    assert report['orders'] == [] and report['cancelled'] == []


# --------------------------------------------------------------------------
# 3. An unsized exit propose cannot see: its legs are judged as they were
# --------------------------------------------------------------------------

def _stop(price: float) -> dict:
    return dict(order_type='MARKET', exit_type='STOP_LOSS', stop_loss_price=price)


# name -> (play() arguments, the quotes asked for now, the first order at the broker)
UNSEEN = {
    # Stop 2.00 on an option at 0.50: above its own price, where a BUY's stop
    # fires on fill; below the namesake stock's 70.00, which is what judges it.
    'the cover of a short option whose position read does not answer': (
        dict(kind='OPT', held=-3, action='BUY', position_read='no answer', spec=_stop(2.0)),
        [_id('OPT'), NAMESAKE_STOCK], _order('OPT', 'BUY', 3)),
    # No stock carries the future's or the pair's symbol on their venue:
    # nothing judges the stop, before and now.
    'the cover of a short future while the SDK is told the account is flat': (
        dict(kind='FUT', held=-2, action='BUY', naming='by symbol', position_read='flat', spec=_stop(20.0)),
        [_id('FUT')], _order('FUT', 'BUY', 2)),
    'the cover of a short pair whose position read does not answer': (
        dict(kind='CASH', held=-20_000, action='BUY', position_read='no answer', spec=_stop(3.44)),
        [_id('CASH')], _order('CASH', 'BUY', 2_790)),
}


@pytest.mark.parametrize('name', sorted(UNSEEN))
def test_an_unsized_exit_propose_cannot_see_is_not_judged_against_its_sizing_quote(tmp_path, name):
    """Stored and placed, the reduction first - as before. The sizing quote
    (the instrument's own, asked for first) is not what judges the stop: for
    the option the namesake stock's quote is asked for after it, as it was
    asked for before; for the others no second request is made."""
    arguments, quoted, first = UNSEEN[name]
    report = play(tmp_path, **arguments)

    assert report['propose_sees_a_reduction'] is False, 'this read was meant to hide the position from propose'
    assert report['stored'], f'an exit was refused at propose: {report["refusal"]}'
    assert report['quoted'] == quoted
    assert report['orders'], report['error']
    assert report['orders'][0] == first
    assert report['cancelled'] == []
