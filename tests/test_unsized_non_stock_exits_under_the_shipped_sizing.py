"""An exit proposed with NO size in an option or a future, under the sizing configuration the repository ships.

The exits differential of unit D109b: what reaches the broker for such an
exit on the tree before the unit (775ca930, and e587cf33 before it) and now.

``MMR.propose`` with neither a quantity nor an amount lets the position sizer
choose the amount. For an option, a future or a pair the sizer was fed the
quote of the STOCK that carries the symbol (or no quote, when no stock does),
never the instrument's own. Decision 41 answered "Its own quote". Built for
every such proposal (commit b13d7d75, withdrawn), that did more than change a
size under ``config_defaults/position_sizing.yaml``: every row below but the
pair's was stored with NO size (``sizing_blocked``,
``below_minimum_after_constraints``), approval answered "No valid quantity or
amount specified", and nothing reached the broker.

Why. The shipped base is 2% of net liquidation times the confidence scale
(0.3 at the default confidence 0): 600 on this file's 100,000 account, above
the minimum of 500. The sizer then applies the spread penalty to the quote it
is given: above 0.5% the amount shrinks, from 1% on it is halved - and an
option quoted 0.45 / 0.55 or a future quoted 4.90 / 5.10 is far above 1% -
and an amount that ends under the minimum is zero. Fed the stock's tight
quote, or none, the amount is left alone. With the shipped numbers the
own-quote sizing zeroes every such proposal on an account under about 167,000
at confidence 0.

The owner's answer of 2026-12-15 ("Exits keep today's size"): "Own quote for
openings (no size: stored unsized, nothing sent). A proposal MMR can see
reduces a holding falls back to today's size. An exit MMR cannot see as one
is not sent; the reply says to state a quantity or use close. Cost: two
sizing rules." So:

  * ``SENT_AS_BEFORE`` - the position read shows the holding: the same quote
    asked for, the same orders, the same cancels as on the base tree, row by
    row (every row was measured there);
  * ``NOT_SENT_NOW`` - the exit is one ``propose`` cannot see (its position
    read does not answer, is behind the broker, holds no number, or lists
    only the namesake): sized on its own quote like the opening it reads as,
    stored unsized, and approval sends NOTHING and cancels nothing - where
    the base tree sent the orders in the row's last column. The reply says to
    state a quantity or to use ``mmr close``. This is the one difference, and
    the sentence that accepts it is "An exit MMR cannot see as one is not
    sent; the reply says to state a quantity or use close";
  * an exit that states a quantity - every executor close, ``close``,
    ``protect`` - never reaches the sizer: identical, seen or not.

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
from unseen_position_harness import Stage, _as_received, naming_arguments, play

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


# --------------------------------------------------------------------------
# The position read shows the holding: exactly what the base tree sent
# --------------------------------------------------------------------------

# name -> (play() arguments, the quotes asked for, the orders the broker
#          receives, the working orders that are cancelled)
# Every row was measured on the base tree (775ca930; the first four on
# e587cf33 as well). Sized on its own quote, each of them sent NOTHING.
SENT_AS_BEFORE = {
    'a plain close: SELL against 500 long options': (
        dict(kind='OPT', held=500, action='SELL'), [NAMESAKE_STOCK],
        [_order('OPT', 'SELL', 12)], []),
    'a partial close: SELL against 100 long futures': (
        dict(kind='FUT', held=100, action='SELL'), [],
        [_order('FUT', 'SELL', 2)], []),
    'a partial close named by its symbol: SELL against 100 long futures': (
        dict(kind='FUT', held=100, action='SELL', naming='by symbol'), [],
        [_order('FUT', 'SELL', 2)], []),
    'an exit beside the operator\'s working stop: SELL against 500 long options': (
        dict(kind='OPT', held=500, action='SELL', working_stop=0.2), [NAMESAKE_STOCK],
        [_order('OPT', 'SELL', 12)],
        [_order('OPT', 'SELL', 500, order_type='STP', stop=0.2, status='Cancelled')]),
    'the reduction half of a crossing order: SELL against 2 long options on the future': (
        dict(kind='FOP', held=2, action='SELL'), [],
        [_order('FOP', 'SELL', 2), _order('FOP', 'SELL', 4)], []),
    'a cover: BUY against 2 short futures': (
        dict(kind='FUT', held=-2, action='BUY'), [],
        [_order('FUT', 'BUY', 2)], []),
    'a close with a stop leg that is dropped: SELL against 500 long options': (
        dict(kind='OPT', held=500, action='SELL',
             spec=dict(order_type='MARKET', exit_type='STOP_LOSS', stop_loss_price=5.0)), [NAMESAKE_STOCK],
        [_order('OPT', 'SELL', 12)], []),
}


@pytest.mark.parametrize('name', sorted(SENT_AS_BEFORE))
def test_an_exit_the_position_read_shows_is_sized_and_sent_as_before(tmp_path, name):
    """Stored with a size, approved, and at the broker: the part that reduces
    the position first, and the whole position where the sized order is
    larger than it."""
    arguments, quoted, orders, cancelled = SENT_AS_BEFORE[name]
    report = play(tmp_path, **arguments)

    assert report['propose_sees_a_reduction'] is True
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


@pytest.mark.parametrize('position_read, quoted', [('the book', []), ('no answer', [_id('CASH')])])
def test_the_pair_is_sent_seen_or_not_and_its_own_tight_quote_does_not_change_it(tmp_path, position_read, quoted):
    """The cover of a short pair beside the operator's stop, BUY 558 of
    20,000 after the stop's cancel, on both trees: seen, it is sized as it
    was (no quote); not seen, on its own quote - and 0.8599 / 0.8601 is under
    the penalty's threshold, so the size is the same."""
    report = play(tmp_path, kind='CASH', held=-20_000, action='BUY', working_stop=0.9, position_read=position_read)

    assert report['quoted'] == quoted
    assert report['approved'], report['error']
    assert report['orders'] == [_order('CASH', 'BUY', 558)]
    assert report['cancelled'] == [_order('CASH', 'BUY', 20_000, order_type='STP', stop=0.9, status='Cancelled')]


# --------------------------------------------------------------------------
# An exit propose cannot see as one: not sent, and the reply says what to state
# --------------------------------------------------------------------------

# name -> (play() arguments, the base tree's orders, the base tree's cancels)
# On the base tree each row was stored with a size, approved, and the last
# two columns were at the broker. Now: its own quote is the only one asked
# for at propose, and nothing is sent and nothing cancelled.
NOT_SENT_NOW = {
    'a cover: BUY against 3 short options, the position read does not answer': (
        dict(kind='OPT', held=-3, action='BUY', position_read='no answer'),
        [_order('OPT', 'BUY', 3), _order('OPT', 'BUY', 9)], []),
    'a cover: BUY against 2 short futures, the SDK is told the account is flat': (
        dict(kind='FUT', held=-2, action='BUY', naming='by symbol', position_read='flat'),
        [_order('FUT', 'BUY', 2)], []),
    'a plain close: SELL against 500 long options, every size read is not a number': (
        dict(kind='OPT', held=500, action='SELL', position_read='not a number'),
        [_order('OPT', 'SELL', 12)], []),
    'a plain close: SELL against 500 long options, the read lists only the namesake': (
        dict(kind='OPT', held=500, action='SELL', position_read='only the namesake'),
        [_order('OPT', 'SELL', 12)], []),
    'a partial close: SELL against 100 long futures, the SDK is told the account is flat': (
        dict(kind='FUT', held=100, action='SELL', position_read='flat'),
        [_order('FUT', 'SELL', 2)], []),
    'the reduction half of a crossing order: SELL against 2 long options on the future, no answer': (
        dict(kind='FOP', held=2, action='SELL', position_read='no answer'),
        [_order('FOP', 'SELL', 2), _order('FOP', 'SELL', 4)], []),
    'an exit beside the operator\'s working stop: SELL against 500 long options, no answer': (
        dict(kind='OPT', held=500, action='SELL', working_stop=0.2, position_read='no answer'),
        [_order('OPT', 'SELL', 12)],
        [_order('OPT', 'SELL', 500, order_type='STP', stop=0.2, status='Cancelled')]),
}


@pytest.mark.parametrize('name', sorted(NOT_SENT_NOW))
def test_an_exit_propose_cannot_see_is_not_sent_and_the_reply_says_what_to_state(tmp_path, name):
    """ "An exit MMR cannot see as one is not sent; the reply says to state a
    quantity or use close." The proposal is stored (PENDING, unsized), the
    approval fails without sending, and a working stop stays working."""
    arguments, _sent_on_the_base_tree, _cancelled_on_the_base_tree = NOT_SENT_NOW[name]
    report = play(tmp_path, **arguments)

    assert report['propose_sees_a_reduction'] is False
    assert report['stored'] and report['refusal'] is None
    assert report['quoted'] == [_id(arguments['kind'])], 'sized on its own quote, like the opening it reads as'
    assert report['approved'] is False
    assert report['error'].startswith('No valid quantity or amount specified: ')
    assert 'State a quantity or an amount' in report['error']
    assert 'state a quantity or use `mmr close`' in report['error']
    assert report['orders'] == [] and report['cancelled'] == []
    assert [order['status'] for order in report['working']] == ['Submitted'] * (1 if 'working_stop' in arguments else 0)


@pytest.mark.parametrize('kind', ['OPT', 'FUT'])
def test_an_opening_with_no_size_is_stored_unsized_and_not_sent_either(tmp_path, kind):
    """ "Own quote for openings (no size: stored unsized, nothing sent)": BUY
    with no size on a flat account. (The base tree sent BUY 12 options and
    BUY 2 futures, sized on the stock's quote or on none.)"""
    report = play(tmp_path, kind=kind, held=0, action='BUY')

    assert report['stored'] and report['quoted'] == [_id(kind)]
    assert report['approved'] is False and 'State a quantity or an amount' in report['error']
    assert report['orders'] == []


# --------------------------------------------------------------------------
# An exit that states its quantity never meets the sizer
# --------------------------------------------------------------------------

@pytest.mark.parametrize('kind, held, position_read, quoted', [
    ('OPT', 500, 'the book', []),
    ('OPT', 500, 'no answer', [NAMESAKE_STOCK]),       # the proposal's record, asked as before
    ('FUT', -2, 'flat', []),
    ('CASH', 20_000, 'the book', []),
])
def test_a_strategy_s_close_goes_out_whole_whatever_propose_can_see(tmp_path, kind, held, position_read, quoted):
    """The AutoExecutor's close as it proposes it - the attributed quantity,
    the strategy's name, its pin: the whole holding is at the broker, with
    the requests of the base tree, when the position read answers and when
    it does not."""
    stage = Stage(tmp_path, kind, held)
    stage.desk.position_read = position_read
    arguments = naming_arguments(stage.contract, 'pinned')
    arguments['metadata'] = {'auto_executed': True, 'strategy': 'orb_audit', 'conid': stage.con_id,
                             'con_id': stage.con_id, 'client_intent_id': 'orb_audit:close:1'}
    action = 'SELL' if held > 0 else 'BUY'

    proposal_id, _leverage, _snapshot = stage.sdk.propose(
        stage.contract.symbol, action, quantity=abs(held), confidence=1.0, source='strategy:orb_audit', **arguments)
    reply = stage.sdk.approve(proposal_id)

    assert reply.is_success(), reply.error
    assert stage.desk.quoted == quoted
    assert [_as_received(trade) for trade in stage.trader.placed] == [_order(kind, action, abs(held))]
    assert 'sizing_result' not in stage.sdk._prop_store.get(proposal_id).metadata


@pytest.mark.parametrize('position_read', ['the book', 'no answer'])
def test_a_partial_close_that_states_its_quantity_is_sent_as_stated(tmp_path, position_read):
    """SELL 200 of 500 long options beside the operator's stop."""
    report = play(tmp_path, kind='OPT', held=500, action='SELL', quantity=200, working_stop=0.2,
                  position_read=position_read)

    assert report['approved'], report['error']
    assert report['orders'] == [_order('OPT', 'SELL', 200)]
