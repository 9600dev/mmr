"""An exit proposed with NO size in an option or a future is sized and SENT under the sizing configuration the repository ships.

Pins of today's behaviour, for the owner's decision on what sizes such a
proposal (decision needed: 41, the state its unit D109 calls b; BUG-99's
sizing half).

``MMR.propose`` with neither a quantity nor an amount lets the position sizer
choose the amount. For an option, a future or a pair the sizer is fed the
quote of the STOCK that carries the symbol (or no quote, when no stock does),
never the instrument's own. Decision 41 answers "Its own quote", and the
question behind it says "The size of an auto-sized option, future or pair
proposal then changes". Built exactly so (commit b13d7d75, reverted), the
change did more than change a size under ``config_defaults/
position_sizing.yaml``: every row below but the pair's was stored with NO
size (``sizing_blocked``, ``below_minimum_after_constraints``), approval
answered "No valid quantity or amount specified", and nothing reached the
broker - no order, and no cancel of the operator's stop.

Why. The shipped base is 2% of net liquidation times the confidence scale
(0.3 at the default confidence 0): 600 on this file's 100,000 account, above
the minimum of 500. The sizer then applies the spread penalty to the quote it
is given: above 0.5% the amount shrinks, from 1% on it is halved - and an
option quoted 0.45 / 0.55 or a future quoted 4.90 / 5.10 is far above 1% -
and an amount that ends under the minimum is zero. Fed the stock's tight
quote, or none, the amount is left alone: that is today, and these tests.
With the shipped numbers the own-quote sizing zeroes every such proposal on
an account under about 167,000 at confidence 0.

So a rebuild of decision 41 fails this file, and what it then needs is the
owner's sentence for an exit that is sent today not being sent - not an edit
here. Two of the rows are exits ``propose`` cannot see as exits (its position
read does not answer, or is behind the broker): no rule at propose that sets
"proposals that reduce a holding" aside reaches them.

The stack is ``tests/unseen_position_harness.py``'s: the real ``MMR.propose``
/ ``approve``, the real ``TraderServiceApi`` and ``Trader`` and a fake
broker. Prices are ``tests/non_stock_harness.py``'s; the stock that carries
the option's symbol trades at 70.00 on a tight quote.
"""
from __future__ import annotations

from pathlib import Path

import pytest

from non_stock_harness import ACCOUNT_VALUE, INSTRUMENTS, one_calendar_day, retire_traders  # noqa: F401  (autouse fixtures)
from trader import sdk as sdk_module
from trader.trading.position_sizing import PositionSizingConfig
from unseen_position_harness import play

SHIPPED = Path(__file__).resolve().parent.parent / 'config_defaults' / 'position_sizing.yaml'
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
def the_shipped_sizing_configuration(monkeypatch):
    """``config_defaults/position_sizing.yaml`` itself, not this machine's ~/.config/mmr."""
    config = PositionSizingConfig.load(str(SHIPPED))
    monkeypatch.setattr(PositionSizingConfig, 'load', staticmethod(lambda path=None: config))
    monkeypatch.setattr(sdk_module, '_gate_daily_loss_limit', lambda: 2_000.0)


def test_the_shipped_numbers_are_the_ones_this_file_reasons_with():
    """If the template moves, the rows below are about another configuration:
    measure them again before changing them."""
    config = PositionSizingConfig.load(str(SHIPPED))

    assert ACCOUNT_VALUE == 100_000
    assert (config.base_position_pct, config.min_confidence_scale, config.min_position_usd) == (0.02, 0.3, 500.0)
    assert (config.spread_penalty_threshold, config.spread_penalty_factor) == (0.005, 0.5)


# name -> (play() arguments, what propose sees, the quotes asked for,
#          the orders the broker receives, the working orders that are cancelled)
# Every row was measured on e587cf33. With the proposal sized on its own quote
# (7099ae6a) each of them sent NOTHING and cancelled nothing.
SENT_TODAY = {
    'a plain close: SELL against 500 long options': (
        dict(kind='OPT', held=500, action='SELL'), True, [NAMESAKE_STOCK],
        [_order('OPT', 'SELL', 12)], []),
    'a partial close: SELL against 100 long futures': (
        dict(kind='FUT', held=100, action='SELL'), True, [],
        [_order('FUT', 'SELL', 2)], []),
    'an exit beside the operator\'s working stop: SELL against 500 long options': (
        dict(kind='OPT', held=500, action='SELL', working_stop=0.2), True, [NAMESAKE_STOCK],
        [_order('OPT', 'SELL', 12)],
        [_order('OPT', 'SELL', 500, order_type='STP', stop=0.2, status='Cancelled')]),
    'the reduction half of a crossing order: SELL against 2 long options on the future': (
        dict(kind='FOP', held=2, action='SELL'), True, [],
        [_order('FOP', 'SELL', 2), _order('FOP', 'SELL', 4)], []),
    'a cover propose cannot see: BUY against 3 short options, the position read does not answer': (
        dict(kind='OPT', held=-3, action='BUY', position_read='no answer'), False, [NAMESAKE_STOCK],
        [_order('OPT', 'BUY', 3), _order('OPT', 'BUY', 9)], []),
    'a cover propose cannot see: BUY against 2 short futures, the SDK is told the account is flat': (
        dict(kind='FUT', held=-2, action='BUY', naming='by symbol', position_read='flat'), False, [],
        [_order('FUT', 'BUY', 2)], []),
}


@pytest.mark.parametrize('name', sorted(SENT_TODAY))
def test_an_exit_proposed_with_no_size_is_sized_and_sent(tmp_path, name):
    """Stored with a size, approved, and at the broker: the part that reduces
    the position first, and the whole position where the sized order is
    larger than it."""
    arguments, seen, quoted, orders, cancelled = SENT_TODAY[name]
    report = play(tmp_path, **arguments)

    assert report['propose_sees_a_reduction'] is seen
    assert report['stored'] and report['refusal'] is None
    assert report['quoted'] == quoted, 'the quote that sized it: the namesake stock\'s, or none'
    assert report['approved'], report['error']
    assert report['orders'] == orders
    assert report['cancelled'] == cancelled
    assert 0 < orders[0]['quantity'] <= abs(arguments['held'])
    if len(orders) > 1:
        assert orders[0]['quantity'] == abs(arguments['held']), 'a crossing order closes the whole position first'


def test_the_cover_of_a_short_option_beside_the_operators_stop_goes_out_whole(tmp_path):
    """BUY with no size against 3 short options whose stop is working: the
    stop is cancelled and BUY 3 - the whole position - is at the broker.

    Only the reduction is asserted. The sized order is larger than the
    position, and its remainder (an opening) meets the risk gate's order-rate
    check, where this harness's event-store double compares a naive timestamp
    with an aware one once the stop's submission is on record; what the
    approval answers about the remainder is that double's, not the system's.
    """
    report = play(tmp_path, kind='OPT', held=-3, action='BUY', working_stop=2.0)

    assert report['propose_sees_a_reduction'] is True
    assert report['stored'] and report['refusal'] is None
    assert report['quoted'] == [NAMESAKE_STOCK]
    assert report['orders'] and report['orders'][0] == _order('OPT', 'BUY', 3)
    assert report['cancelled'] == [_order('OPT', 'BUY', 3, order_type='STP', stop=2.0, status='Cancelled')]


def test_the_pair_is_sent_too_and_its_own_tight_quote_would_not_change_it(tmp_path):
    """The one row the own-quote sizing left alone (0.8599 / 0.8601 is under
    the penalty's threshold): the cover of a short pair beside the operator's
    stop, BUY 558 of 20,000 after the stop's cancel, on both trees."""
    report = play(tmp_path, kind='CASH', held=-20_000, action='BUY', working_stop=0.9)

    assert report['approved'], report['error']
    assert report['orders'] == [_order('CASH', 'BUY', 558)]
    assert report['cancelled'] == [_order('CASH', 'BUY', 20_000, order_type='STP', stop=0.9, status='Cancelled')]
