"""A proposal that reduces a held position asks for no quote (decision 16a, unit D45).

``MMR.propose`` takes a market snapshot to record the quote a proposal was
written against. It took one for EVERY proposal, so a close - an operator's,
and each one a strategy's executor makes - waited for market data before it
could be approved: up to the snapshot path's partial wait when the venue is
dark, for a record nothing on the order path reads. The owner's answer: "an
opening proposal stores its own instrument's quote ... and a reducing one asks
for none".

What is stated here is the second half, and that the first is untouched:

  1. an entry the SDK can see as a reduction (a SELL against a long, a BUY
     against a short, by the SDK's own position read) makes no quote request
     and stores no snapshot;
  2. every other entry - flat, the same side, a read that fails or is behind
     the broker - asks exactly as before, so an exit the SDK cannot see is in
     front of no request that was not there (``tests/
     test_exits_propose_cannot_see.py`` holds that side);
  3. a snapshot taken earlier in the same call (sizing, the leg check) is the
     one stored, with no second request;
  4. what reaches the BROKER for an exit is what reached it before: five
     exits and their neighbours through the real stack, order by order. The
     tests of section 4 that state orders pass on the tree before this change
     as well; the ones that state "no quote" are the difference.

Which INSTRUMENT an opening proposal's quote is asked for (the first half of
the answer) is not changed by this file's unit and is not stated here: it is
still BUG-99's strict xfail in ``tests/test_propose_quote_identity.py``.

Harness: ``tests/unseen_position_harness.py`` - the real ``MMR`` (``propose``
and ``approve``) over the real ``TraderServiceApi`` and ``Trader`` and a fake
broker; ``Desk.quoted`` is every quote the SDK asked trader_service for. The
strategy's close runs a real ``AutoExecutor`` over
``tests/catalogue_order_world.py``'s stack.
"""
from __future__ import annotations

import pytest

from non_stock_harness import INSTRUMENTS, one_calendar_day, retire_traders  # noqa: F401  (autouse fixtures)
from trader import sdk as sdk_module
from trader.trading.position_sizing import PositionSizingConfig
from trader.trading.proposal import ExecutionSpec
from unseen_position_harness import Stage, naming_arguments, play

HELD = {'STK': 100, 'OPT': 3, 'FUT': 2, 'FOP': 2, 'CASH': 20_000}           # the position, before its sign
STOCK = int(INSTRUMENTS['STK']().conId)


def _proposed(stage: Stage, action: str, quantity, read: str = 'the book', naming: str = 'pinned',
              spec: dict | None = None) -> dict:
    """One ``propose`` over ``stage`` while the SDK is told ``read`` about the
    book: the quotes it asked for, and what it returned and stored."""
    stage.desk.position_read = read
    asked_before = len(stage.desk.quoted)
    proposal_id, leverage, snapshot = stage.sdk.propose(
        stage.contract.symbol, action, quantity=quantity,
        execution=ExecutionSpec.from_dict(dict(spec)) if spec else None,
        **naming_arguments(stage.contract, naming))
    row = stage.sdk._prop_store.get(proposal_id)
    return dict(quoted=stage.desk.quoted[asked_before:], returned=snapshot, stored=row.metadata.get('snapshot'),
                leverage=leverage, leverage_stored=row.metadata.get('leverage_estimate'), status=row.status,
                metadata=row.metadata)


# --------------------------------------------------------------------------
# 1. An entry that reduces a held position
# --------------------------------------------------------------------------

@pytest.mark.parametrize('naming', ['pinned', 'by symbol'])
@pytest.mark.parametrize('side', ['a SELL against a long', 'a BUY against a short'])
@pytest.mark.parametrize('kind', sorted(INSTRUMENTS))
def test_a_proposal_that_reduces_a_held_position_asks_for_no_quote_and_stores_none(tmp_path, kind, side, naming):
    """Every security type, both sides, named by symbol and pinned by conId:
    the whole position is proposed back, and trader_service is asked for no
    quote at all. (Before: one request - for the stock and for the option, the
    option's being its namesake stock's.)"""
    held, action = (HELD[kind], 'SELL') if side == 'a SELL against a long' else (-HELD[kind], 'BUY')
    stage = Stage(tmp_path, kind, held=held)
    assert stage.sdk._entry_reduces_position(stage.con_id, action) is True

    seen = _proposed(stage, action, HELD[kind], naming=naming)

    assert seen['quoted'] == [], 'a reducing proposal waited for a quote'
    assert seen['returned'] is None and seen['stored'] is None
    assert seen['status'] == 'PENDING' and seen['metadata']['con_id'] == stage.con_id


@pytest.mark.parametrize('quantity', [40, 150], ids=['a part of the position', 'more than the position'])
def test_the_size_of_the_reduction_does_not_matter(tmp_path, quantity):
    """The question is the SDK's own - is the position on the other side of
    the action? - so a partial close and an order larger than the position
    (whose remainder the server gates as an opening when it is approved) ask
    for none either."""
    stage = Stage(tmp_path, 'STK', held=100)
    seen = _proposed(stage, 'SELL', quantity, naming='by symbol')
    assert seen['quoted'] == [] and seen['stored'] is None and seen['returned'] is None


def test_a_reduction_with_exit_legs_asks_for_no_quote_either(tmp_path):
    """Its legs are not judged (the server drops them), so nothing earlier in
    the call took a snapshot, and the record takes none."""
    stage = Stage(tmp_path, 'STK', held=100)
    seen = _proposed(stage, 'SELL', 100, naming='by symbol',
                     spec=dict(order_type='MARKET', exit_type='STOP_LOSS', stop_loss_price=5.0))
    assert seen['quoted'] == [] and seen['stored'] is None


def test_no_quote_is_asked_for_when_market_data_is_dark(tmp_path):
    """The case the request cost most in: every quote request fails or waits
    out its deadline, and the close needed none."""
    stage = Stage(tmp_path, 'STK', held=100)
    stage.go_dark()
    seen = _proposed(stage, 'SELL', 100, naming='by symbol')
    assert seen['quoted'] == [] and seen['status'] == 'PENDING'


# --------------------------------------------------------------------------
# 2. Every other entry asks as before
# --------------------------------------------------------------------------

# name -> (the broker's position, the action, what the SDK is told about the book)
_NOT_SEEN_AS_A_REDUCTION = {
    'an opening buy on a flat account': (0, 'BUY', 'the book'),
    'an opening sell on a flat account': (0, 'SELL', 'the book'),
    'a buy that adds to a long': (100, 'BUY', 'the book'),
    'a sell that adds to a short': (-100, 'SELL', 'the book'),
    'a close while the position read does not answer': (100, 'SELL', 'no answer'),
    'a close while the position read answers NaN': (100, 'SELL', 'not a number'),
    'a close while the SDK is told the account is flat': (100, 'SELL', 'flat'),
    'a close while the read lists only the namesake': (100, 'SELL', 'only the namesake'),
}


@pytest.mark.parametrize('naming', ['pinned', 'by symbol'])
@pytest.mark.parametrize('name', sorted(_NOT_SEEN_AS_A_REDUCTION))
def test_a_stock_proposal_that_is_not_seen_as_a_reduction_asks_for_its_quote_once_and_stores_it(
        tmp_path, name, naming):
    """Flat, the same side, and every read that hides the position: one
    request, for the stock, and its quote is the one returned and stored - as
    before. Skipping the request for these would drop the record of an
    opening; asking twice would put a second wait in front of it."""
    held, action, read = _NOT_SEEN_AS_A_REDUCTION[name]
    stage = Stage(tmp_path, 'STK', held=held)
    seen = _proposed(stage, action, 10, read=read, naming=naming)

    assert seen['quoted'] == [STOCK]
    assert seen['returned'] is not None and seen['returned']['last'] == 10.0
    assert seen['stored'] == seen['returned']


# --------------------------------------------------------------------------
# 3. A snapshot taken earlier in the call is the one stored
# --------------------------------------------------------------------------

@pytest.fixture
def one_sizing_configuration(monkeypatch):
    """The sizer's inputs do not come from this machine's ~/.config/mmr."""
    config = PositionSizingConfig(base_position_usd=10_000.0, min_position_usd=1.0, max_position_usd=1_000_000.0,
                                  volatility_adjustment=False)
    monkeypatch.setattr(PositionSizingConfig, 'load', staticmethod(lambda path=None: config))
    monkeypatch.setattr(sdk_module, '_gate_daily_loss_limit', lambda: 2_000.0)


def test_an_opening_propose_sizes_itself_stores_the_sizing_quote_and_asks_once(tmp_path, one_sizing_configuration):
    """No quantity and no amount: the sizer's snapshot is the proposal's
    snapshot. One request, not two - and not none."""
    stage = Stage(tmp_path, 'STK', held=0)
    seen = _proposed(stage, 'BUY', None, naming='by symbol')

    assert seen['metadata'].get('auto_sized') is True
    assert seen['quoted'] == [STOCK]
    assert seen['stored'] is not None and seen['stored']['last'] == 10.0 and seen['returned'] == seen['stored']


def test_an_opening_market_entry_with_legs_stores_the_quote_its_legs_were_judged_against(tmp_path):
    stage = Stage(tmp_path, 'STK', held=0)
    seen = _proposed(stage, 'BUY', 10, naming='by symbol',
                     spec=dict(order_type='MARKET', exit_type='STOP_LOSS', stop_loss_price=5.0))
    assert seen['quoted'] == [STOCK]
    assert seen['stored'] is not None and seen['stored']['last'] == 10.0


# --------------------------------------------------------------------------
# The leverage estimate
# --------------------------------------------------------------------------

def test_the_leverage_estimate_of_a_priced_reduction_is_what_it_was(tmp_path):
    """The estimate reads the account's values and prices the order at its
    limit: it never needed the quote, and is stored as before (a LIMIT close
    of 100 at 9.50 in a 100,000 account with nothing else held). True on the
    tree before the change as well."""
    stage = Stage(tmp_path, 'STK', held=100)
    seen = _proposed(stage, 'SELL', 100, naming='by symbol', spec=dict(order_type='LIMIT', limit_price=9.5))

    assert seen['leverage'] == {'current_leverage': 0.0, 'estimated_leverage': 0.01, 'net_liquidation': 100000.0,
                                'buying_power': 100000.0, 'uses_margin': False, 'currency': 'USD'}
    assert seen['leverage_stored'] == seen['leverage']


@pytest.mark.parametrize('last, ask, priced', [(float('nan'), 10.0, True), (-1.0, 10.0, True), (None, 10.0, True), (float('nan'), -1.0, False), (None, None, False)])
def test_an_opening_that_has_an_ask_and_no_trade_has_an_estimate(tmp_path, monkeypatch, last, ask, priced):
    """IB's words for no price are NaN and -1, and both are true: before the first trade of a day the
    estimate was made with NaN and dropped, with an ask beside it (2026-12-24)."""
    stage = Stage(tmp_path, 'STK', held=0)
    monkeypatch.setattr(type(stage.sdk), 'snapshot', lambda *_, **__: {'last': last, 'ask': ask, 'bid': 9.9, 'time': ''})
    seen = _proposed(stage, 'BUY', 100, naming='by symbol')
    assert (seen['leverage'] or {}).get('estimated_leverage') == (0.01 if priced else None)


def test_a_market_reduction_stated_in_shares_has_no_price_and_stores_no_estimate(tmp_path):
    """The one consequence for the record: a MARKET entry has no price of its
    own, and with no quote the estimate has nothing to value it at. It was the
    estimate of an OPENING of that size (the order's value added to the gross
    position) - for an order that takes the position off."""
    stage = Stage(tmp_path, 'STK', held=100)
    seen = _proposed(stage, 'SELL', 100, naming='by symbol')
    assert seen['leverage'] is None and seen['leverage_stored'] is None
    assert seen['status'] == 'PENDING'


# --------------------------------------------------------------------------
# 4. What reaches the broker: five exits and their neighbours
# --------------------------------------------------------------------------

def _order(kind: str, action: str, quantity: float, **changes) -> dict:
    order = dict(con_id=int(INSTRUMENTS[kind]().conId), action=action, quantity=float(quantity), order_type='MKT',
                 stop=None, parent=0, status='Submitted')
    order.update(changes)
    return order


_SELL_100 = dict(kind='STK', held=100, action='SELL', quantity=100, naming='by symbol')
_THE_STOP = _order('STK', 'SELL', 100, order_type='STP', stop=8.0, status='Cancelled')

# name -> (play() arguments, the orders the broker receives, the working orders that are cancelled)
EXITS = {
    'a plain close': (_SELL_100, [_order('STK', 'SELL', 100)], []),
    'a plain close, pinned by conId': (dict(_SELL_100, naming='pinned'), [_order('STK', 'SELL', 100)], []),
    'a partial close': (dict(_SELL_100, quantity=40), [_order('STK', 'SELL', 40)], []),
    'a close beside the operator\'s working stop': (
        dict(_SELL_100, working_stop=8.0), [_order('STK', 'SELL', 100)], [_THE_STOP]),
    'a sell larger than the long: its reduction, then the remainder': (
        dict(_SELL_100, quantity=150), [_order('STK', 'SELL', 100), _order('STK', 'SELL', 50)], []),
    'a limit close': (dict(_SELL_100, spec=dict(order_type='LIMIT', limit_price=9.5)),
                      [_order('STK', 'SELL', 100, order_type='LMT')], []),
    'a close that carries a stop leg': (
        dict(_SELL_100, spec=dict(order_type='MARKET', exit_type='STOP_LOSS', stop_loss_price=5.0)),
        [_order('STK', 'SELL', 100)], []),
    'a close while market data is dark': (dict(_SELL_100, dark=True), [_order('STK', 'SELL', 100)], []),
    'the cover of a short option': (dict(kind='OPT', held=-3, action='BUY', quantity=3, naming='pinned'),
                                    [_order('OPT', 'BUY', 3)], []),
    'the cover of a short option, by symbol': (
        dict(kind='OPT', held=-3, action='BUY', quantity=3, naming='by symbol'), [_order('OPT', 'BUY', 3)], []),
    'the cover of a short future': (dict(kind='FUT', held=-2, action='BUY', quantity=2, naming='pinned'),
                                    [_order('FUT', 'BUY', 2)], []),
    'the cover of a short pair': (dict(kind='CASH', held=-20_000, action='BUY', quantity=20_000, naming='pinned'),
                                  [_order('CASH', 'BUY', 20_000)], []),
}


@pytest.mark.parametrize('name', sorted(EXITS))
def test_an_exit_propose_can_see_reaches_the_broker_as_it_did(tmp_path, name):
    """Proposed, approved, placed: the same orders in the same order, the same
    cancels and nothing else - on the tree before the change and on this one."""
    arguments, orders, cancelled = EXITS[name]
    report = play(tmp_path, **arguments)

    assert report['propose_sees_a_reduction'] is True
    assert report['stored'] and report['refusal'] is None
    assert report['approved'], report['error']
    assert report['orders'] == orders
    assert report['cancelled'] == cancelled
    assert report['working'] == cancelled, 'the only working order beforehand is the one the close displaces'


@pytest.mark.parametrize('name', sorted(EXITS))
def test_and_propose_asked_for_no_quote_in_front_of_it(tmp_path, name):
    arguments, _orders, _cancelled = EXITS[name]
    report = play(tmp_path, **arguments)
    assert report['stored'] and report['quoted'] == [], 'propose waited for a quote before an exit'


# --------------------------------------------------------------------------
# 5. A strategy's close
# --------------------------------------------------------------------------

def test_a_strategys_close_is_proposed_with_no_snapshot_request_and_sent_as_before(tmp_path, monkeypatch):
    """A real ``AutoExecutor`` holds four shares with its stop working; the
    strategy signals SELL. Its close proposal asks the SDK for no snapshot
    (before: one, in front of every close), and the broker receives what it
    received: the stop's cancel, then the close of four under the strategy's
    name."""
    from test_forex_quote_orders_at_the_broker import (
        CLOSE_OF_4, STRATEGY, TRADED, a_strategys_holding, rows, the_strategy_signals_sell)

    with a_strategys_holding(tmp_path, monkeypatch) as (world, executor, ts):
        sdk = executor._get_sdk()
        asked: list = []
        sdk.snapshot = lambda *args, **kwargs: asked.append((args, kwargs))

        the_strategy_signals_sell(world, executor, ts)

        assert asked == [], 'the executor\'s close waited for a snapshot'
        assert rows(world.orders[2:]) == [CLOSE_OF_4]
        assert world.broker.cancels == [2]
        assert executor.state.open_position(STRATEGY, TRADED['con_id']) is not None      # nothing has filled
        closes = [row for row in sdk._prop_store.query() if row.action == 'SELL']
        assert len(closes) == 1 and 'snapshot' not in closes[0].metadata
