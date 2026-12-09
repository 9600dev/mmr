"""What an entry and its protective legs ARE when they reach the broker.

``place_expressive_order`` is the path every ``approve`` and every AutoExecutor
order takes. It turns one request into one, two or three broker orders, and
four facts about those orders carry all the safety of "a protected entry":

  * SEQUENCING. The entry and every leg but the last are staged
    (``transmit=False``); exactly the last order transmits, and a plain entry
    transmits itself. Invert one flag and either the entry is live before its
    stop exists, or the whole group sits at the gateway for ever while the
    reply says success.
  * SIDE, SIZE, PARENT, OWNER. Every leg is on the other side, for the same
    quantity, attached to the entry, under the entry's owner name.
  * PRICES. The take-profit carries the target, the stop carries the stop, a
    trailing percent goes to ``trailingPercent`` and a trailing amount to
    ``auxPrice``. Swap two of them and the bracket exits on arrival.
  * A CLOSING entry has no legs at all: the opposite-side child of an order
    that closes a position would open a new one.

Until 2026-12-10 not one test read ``transmit`` on a placed order, or a leg's
price: every flag inverted alone, the two bracket prices swapped, a doubled
stop price and a trailing amount written into the percent field each passed
the whole suite (register gap G09; S01 mutants M90-M93, S04 'transmit' /
'prices' / 'trail_amount_as_percent').

The stack is the real one (``tests/staged_broker.py``): the RPC entry, the
Trader, the gate, the chokepoint, the durable intent journal. Only the far
side of the IB adapter is a fake, and it keeps IB's staging rule, so "what is
at the exchange" is a fact about the broker and not about the reply.
"""
import asyncio
import tempfile

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from staged_broker import ACCOUNT, audit, audit_call, staged_stack

OWNER = 'orb_audit'            # a strategy name: its own owner class, and the ledger name of every fill
QUANTITY = 37                  # deliberately not 1, 10 or 100
ENTRY = 'entry'                # stands for "the entry's order id" in the tables below

# (order type, side, quantity, limit, stop/aux, trailing percent, parent, transmit, tif)
# Read each row as "this is what the broker was sent, in this order".
BUY_SPECS = {
    'bracket': (
        {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'BRACKET',
         'take_profit_price': 12.5, 'stop_loss_price': 8.25},
        [('LMT', 'BUY', QUANTITY, 10.0, None, None, None, False, 'DAY'),
         ('LMT', 'SELL', QUANTITY, 12.5, None, None, ENTRY, False, 'GTC'),
         ('STP', 'SELL', QUANTITY, None, 8.25, None, ENTRY, True, 'GTC')]),
    'market-bracket': (
        {'order_type': 'MARKET', 'exit_type': 'BRACKET', 'take_profit_price': 12.5, 'stop_loss_price': 8.25},
        [('MKT', 'BUY', QUANTITY, None, None, None, None, False, 'DAY'),
         ('LMT', 'SELL', QUANTITY, 12.5, None, None, ENTRY, False, 'GTC'),
         ('STP', 'SELL', QUANTITY, None, 8.25, None, ENTRY, True, 'GTC')]),
    'stop-loss': (
        {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 8.25},
        [('LMT', 'BUY', QUANTITY, 10.0, None, None, None, False, 'DAY'),
         ('STP', 'SELL', QUANTITY, None, 8.25, None, ENTRY, True, 'GTC')]),
    'market-stop-loss': (
        {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': 8.25, 'tif': 'IOC'},
        [('MKT', 'BUY', QUANTITY, None, None, None, None, False, 'IOC'),
         ('STP', 'SELL', QUANTITY, None, 8.25, None, ENTRY, True, 'GTC')]),
    'trailing-percent': (
        {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': 5.5},
        [('LMT', 'BUY', QUANTITY, 10.0, None, None, None, False, 'DAY'),
         ('TRAIL', 'SELL', QUANTITY, None, None, 5.5, ENTRY, True, 'GTC')]),
    'trailing-amount': (
        {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'TRAILING_STOP', 'trailing_stop_amount': 0.75,
         'tif': 'GTC'},
        [('LMT', 'BUY', QUANTITY, 10.0, None, None, None, False, 'GTC'),
         ('TRAIL', 'SELL', QUANTITY, None, 0.75, None, ENTRY, True, 'GTC')]),
    'plain-limit': (
        {'order_type': 'LIMIT', 'limit_price': 10.0},
        [('LMT', 'BUY', QUANTITY, 10.0, None, None, None, True, 'DAY')]),
    'plain-market': (
        {'order_type': 'MARKET'},
        [('MKT', 'BUY', QUANTITY, None, None, None, None, True, 'DAY')]),
}

# A SELL that OPENS a short: the legs are BUYs and the prices mirror.
SELL_SPECS = {
    'bracket': (
        {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'BRACKET',
         'take_profit_price': 7.5, 'stop_loss_price': 11.75},
        [('LMT', 'SELL', QUANTITY, 10.0, None, None, None, False, 'DAY'),
         ('LMT', 'BUY', QUANTITY, 7.5, None, None, ENTRY, False, 'GTC'),
         ('STP', 'BUY', QUANTITY, None, 11.75, None, ENTRY, True, 'GTC')]),
    'stop-loss': (
        {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 11.75},
        [('LMT', 'SELL', QUANTITY, 10.0, None, None, None, False, 'DAY'),
         ('STP', 'BUY', QUANTITY, None, 11.75, None, ENTRY, True, 'GTC')]),
    'trailing-percent': (
        {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': 5.5},
        [('LMT', 'SELL', QUANTITY, 10.0, None, None, None, False, 'DAY'),
         ('TRAIL', 'BUY', QUANTITY, None, None, 5.5, ENTRY, True, 'GTC')]),
    'plain-market': (
        {'order_type': 'MARKET'},
        [('MKT', 'SELL', QUANTITY, None, None, None, None, True, 'DAY')]),
}

_CASES = ([('BUY', name, spec, legs) for name, (spec, legs) in BUY_SPECS.items()]
          + [('SELL', name, spec, legs) for name, (spec, legs) in SELL_SPECS.items()])


def _as_sent(broker):
    """The broker's record in the shape of the tables above."""
    entry_id = broker.sent[0].order_id if broker.sent else None
    return [(s.order_type, s.action, s.quantity, s.limit_price, s.aux_price, s.trailing_percent,
             ENTRY if s.parent_id == entry_id and s.parent_id else (s.parent_id or None),
             s.transmit, s.tif) for s in broker.sent]


@pytest.mark.asyncio
@pytest.mark.parametrize('action, name, spec, legs', _CASES, ids=[f'{a}-{n}' for a, n, _s, _l in _CASES])
async def test_the_broker_is_sent_exactly_these_orders_in_this_order(tmp_path, action, name, spec, legs):
    stack = staged_stack(tmp_path, gate=True)
    try:
        result = await stack.api.place_expressive_order(
            audit(), action, QUANTITY, dict(spec), algo_name=OWNER, client_intent_id='legs')
        assert result.is_success(), result.error
        assert _as_sent(stack.broker) == legs

        sent = stack.broker.sent
        # one owner, one account, one instrument, one durable intent for every order of the group
        assert {s.owner for s in sent} == {OWNER}
        assert {s.account for s in sent} == {ACCOUNT}
        assert {s.con_id for s in sent} == {audit().conId}
        assert {s.intent for s in sent} == {'legs'}
        assert {s.outside_rth for s in sent} == {True} and {s.oca_group for s in sent} == {''}
        # the group went to the exchange together: nothing is left staged, nothing is missing
        assert [s.order_id for s in stack.broker.working()] == [s.order_id for s in sent]
        assert stack.broker.staged() == []
        # and the reply and the journal name the same broker orders
        assert [t.order.orderId for t in result.obj] == [s.order_id for s in sent]
        row = stack.journal('legs')
        assert row['status'] == 'SUBMITTED'
        assert [o['orderId'] for o in row['orders']] == [s.order_id for s in sent]
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_an_option_entry_gets_its_legs_on_the_option(tmp_path):
    """Another instrument, with a multiplier: the legs belong to the contract that was
    ordered, not to the first instrument the stack knows."""
    stack = staged_stack(tmp_path, held=100, gate=True)      # 100 shares of the underlying are held
    try:
        result = await stack.api.place_expressive_order(
            audit_call(), 'BUY', 3, {'order_type': 'LIMIT', 'limit_price': 2.0, 'exit_type': 'STOP_LOSS',
                                     'stop_loss_price': 1.5}, algo_name=OWNER, client_intent_id='option')
        assert result.is_success(), result.error
        assert _as_sent(stack.broker) == [
            ('LMT', 'BUY', 3, 2.0, None, None, None, False, 'DAY'),
            ('STP', 'SELL', 3, None, 1.5, None, ENTRY, True, 'GTC')]
        assert {s.con_id for s in stack.broker.sent} == {audit_call().conId}
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('name', ['bracket', 'market-bracket', 'stop-loss', 'trailing-percent', 'trailing-amount'])
async def test_the_entry_is_never_at_the_exchange_without_every_protective_leg(tmp_path, name):
    """Not "when the call returned" but AT EVERY INSTANT: the broker's book is recorded after
    each send. An entry that is live one send before its stop exists is unprotected for as
    long as the next send takes - or for ever, if that send fails."""
    spec, legs = BUY_SPECS[name]
    stack = staged_stack(tmp_path, gate=True)
    try:
        result = await stack.api.place_expressive_order(audit(), 'BUY', QUANTITY, dict(spec), algo_name=OWNER)
        assert result.is_success(), result.error
        entry_id = stack.broker.sent[0].order_id
        leg_ids = {s.order_id for s in stack.broker.sent[1:]}
        assert len(leg_ids) == len(legs) - 1
        for event, order_id, at_exchange, _staged in stack.broker.timeline:
            if entry_id in at_exchange:
                assert leg_ids <= at_exchange, (
                    f'after {event} of order {order_id} the entry was at the exchange with only '
                    f'{sorted(at_exchange & leg_ids)} of its legs {sorted(leg_ids)}')
        assert stack.broker.timeline[-1][2] == {entry_id} | leg_ids
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# For ALL (side spelling, quantity, owner, spec): the structure of the group
# ---------------------------------------------------------------------------

_SETTINGS = settings(max_examples=60, deadline=None,
                     suppress_health_check=[HealthCheck.too_slow, HealthCheck.function_scoped_fixture])

_OWNERS = st.sampled_from(['proposal', 'global', 'orb_audit', 'vwap_other'])
_SPELLINGS = st.sampled_from(['BUY', 'SELL', 'buy', 'sell', ' Buy ', 'Sell\n'])
_TIFS = st.sampled_from(['DAY', 'GTC', 'IOC'])
_CENTS = st.integers(min_value=1, max_value=400).map(lambda cents: cents / 100.0)


@st.composite
def _opening_request(draw):
    """(side spelling, quantity, owner, spec, expected number of legs) for an entry whose
    legs sit on the right side of it - what the server accepts for an OPEN."""
    spelling = draw(_SPELLINGS)
    long_entry = spelling.strip().upper() == 'BUY'
    quantity = draw(st.one_of(st.integers(min_value=1, max_value=400),
                              st.sampled_from([0.5, 12.25, 99.75])))
    owner = draw(_OWNERS)
    limit = round(8.0 + draw(_CENTS), 2)                         # 8.01 .. 12.00
    kind = draw(st.sampled_from(['NONE', 'BRACKET', 'STOP_LOSS', 'TRAIL_PCT', 'TRAIL_AMT']))
    market = draw(st.booleans()) and not kind.startswith('TRAIL')   # IB: no trailing child on a MARKET parent
    spec = {'order_type': 'MARKET'} if market else {'order_type': 'LIMIT', 'limit_price': limit}
    spec['tif'] = draw(_TIFS)
    spec['outside_rth'] = draw(st.booleans())
    below = round(limit - draw(_CENTS), 2)                       # strictly below the entry, > 4.00
    above = round(limit + draw(_CENTS), 2)                       # strictly above the entry
    if kind == 'BRACKET':
        spec.update(exit_type='BRACKET', stop_loss_price=below if long_entry else above,
                    take_profit_price=above if long_entry else below)
    elif kind == 'STOP_LOSS':
        spec.update(exit_type='STOP_LOSS', stop_loss_price=below if long_entry else above)
    elif kind == 'TRAIL_PCT':
        spec.update(exit_type='TRAILING_STOP', trailing_stop_percent=draw(_CENTS))
    elif kind == 'TRAIL_AMT':
        spec.update(exit_type='TRAILING_STOP', trailing_stop_amount=draw(_CENTS))
    return spelling, quantity, owner, spec, {'NONE': 0, 'BRACKET': 2}.get(kind, 1)


async def _place(directory, held, action, quantity, spec, owner):
    stack = staged_stack(directory, held=held, gate=True)
    try:
        result = await stack.api.place_expressive_order(audit(), action, quantity, dict(spec), algo_name=owner)
        return result, stack.broker
    finally:
        stack.close()


@_SETTINGS
@given(request=_opening_request())
def test_every_leg_is_the_other_side_same_size_attached_and_only_the_last_order_transmits(request):
    spelling, quantity, owner, spec, leg_count = request
    side = spelling.strip().upper()
    other_side = 'SELL' if side == 'BUY' else 'BUY'
    with tempfile.TemporaryDirectory() as directory:
        from pathlib import Path
        result, broker = asyncio.run(_place(Path(directory), 0, spelling, quantity, spec, owner))
    assert result.is_success(), result.error
    entry, legs = broker.sent[0], broker.sent[1:]

    # one entry, as asked
    assert (entry.action, entry.quantity, entry.parent_id) == (side, float(quantity), 0)
    assert entry.order_type == ('MKT' if spec['order_type'] == 'MARKET' else 'LMT')
    assert entry.limit_price == spec.get('limit_price')
    assert (entry.tif, entry.outside_rth) == (spec['tif'], spec['outside_rth'])

    # every protective leg: other side, same size, attached to the entry, same owner and account,
    # good till cancelled whatever the entry's time in force
    assert len(legs) == leg_count
    for leg in legs:
        assert (leg.action, leg.quantity, leg.parent_id) == (other_side, float(quantity), entry.order_id)
        assert (leg.owner, leg.account, leg.con_id) == (entry.owner, entry.account, entry.con_id) \
            == (owner, ACCOUNT, audit().conId)
        assert (leg.tif, leg.outside_rth) == ('GTC', spec['outside_rth'])

    # at the spec's prices, each in the field the broker reads it from
    by_type = {leg.order_type: leg for leg in legs}
    if spec.get('exit_type') == 'BRACKET':
        assert set(by_type) == {'LMT', 'STP'}
        assert (by_type['LMT'].limit_price, by_type['LMT'].aux_price) == (spec['take_profit_price'], None)
        assert (by_type['STP'].aux_price, by_type['STP'].limit_price) == (spec['stop_loss_price'], None)
    elif spec.get('exit_type') == 'STOP_LOSS':
        assert set(by_type) == {'STP'}
        assert (by_type['STP'].aux_price, by_type['STP'].limit_price) == (spec['stop_loss_price'], None)
    elif spec.get('exit_type') == 'TRAILING_STOP':
        assert set(by_type) == {'TRAIL'}
        assert (by_type['TRAIL'].trailing_percent, by_type['TRAIL'].aux_price) == (
            spec.get('trailing_stop_percent'), spec.get('trailing_stop_amount'))

    # exactly one order - the last - transmits, so the whole group reaches the exchange at once
    assert [s.transmit for s in broker.sent] == [False] * leg_count + [True]
    assert [s.order_id for s in broker.working()] == [s.order_id for s in broker.sent]
    assert broker.staged() == []


@pytest.mark.asyncio
@pytest.mark.parametrize('action', ['HODL', '', 'BUYSELL', 'B'])
async def test_a_side_that_is_not_buy_or_sell_sends_nothing(tmp_path, action):
    """The legs are "the other side" of the entry, so the entry's side has to be exact.
    (A lowercase 'buy' once made every protective leg a BUY as well.)"""
    stack = staged_stack(tmp_path, gate=True)
    try:
        result = await stack.api.place_expressive_order(
            audit(), action, QUANTITY, dict(BUY_SPECS['bracket'][0]), algo_name=OWNER, client_intent_id='side')
        assert not result.is_success() and 'BUY or SELL' in str(result.error)
        assert stack.broker.sent == []
        assert stack.journal('side')['status'] == 'REJECTED' and result.not_submitted is True
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# A closing entry has no legs
# ---------------------------------------------------------------------------

_LEGGED = [BUY_SPECS[name][0] for name in ('bracket', 'market-bracket', 'stop-loss', 'market-stop-loss',
                                           'trailing-percent', 'trailing-amount')]


@pytest.mark.asyncio
@pytest.mark.parametrize('held, action', [(100, 'SELL'), (-100, 'BUY')], ids=['close-a-long', 'cover-a-short'])
@pytest.mark.parametrize('spec', _LEGGED, ids=lambda spec: f"{spec['order_type']}-{spec['exit_type']}")
async def test_a_closing_entry_is_one_order_with_no_legs(tmp_path, held, action, spec):
    """The legs were written for a BUY entry. On a SELL that closes a long they are on the
    wrong side of the entry AND would open a new position - and the close must still go out."""
    stack = staged_stack(tmp_path, held=held, gate=True)
    try:
        result = await stack.api.place_expressive_order(
            audit(), action, 60, dict(spec), algo_name=OWNER, client_intent_id='close')
        assert result.is_success(), result.error
        (only,) = stack.broker.sent
        assert (only.action, only.quantity, only.parent_id, only.transmit) == (action, 60.0, 0, True)
        assert only.order_type == ('MKT' if spec['order_type'] == 'MARKET' else 'LMT')
        assert only.limit_price == spec.get('limit_price')
        assert stack.broker.working() == [only] and stack.broker.staged() == []
        assert len(result.obj) == 1
    finally:
        stack.close()


@_SETTINGS
@given(request=_opening_request(), held=st.integers(min_value=1, max_value=5000),
       fraction=st.integers(min_value=1, max_value=100))
def test_for_all_closing_entries_exactly_one_order_goes_out(request, held, fraction):
    """Whatever legs the spec asks for, an entry that reduces the live position is ONE
    transmitting order for the requested size on the closing side."""
    spelling, _quantity, owner, spec, _legs = request
    side = spelling.strip().upper()
    signed = held if side == 'SELL' else -held                      # the position this side closes
    quantity = max(1, held * fraction // 100)                       # 1 .. held
    with tempfile.TemporaryDirectory() as directory:
        from pathlib import Path
        result, broker = asyncio.run(_place(Path(directory), signed, spelling, quantity, spec, owner))
    assert result.is_success(), result.error
    (only,) = broker.sent
    assert (only.action, only.quantity, only.parent_id, only.transmit) == (side, float(quantity), 0, True)
    assert broker.working() == [only]


# ---------------------------------------------------------------------------
# Time in force of the entry and of its legs
# ---------------------------------------------------------------------------

GTD_DATE = '20261218 16:00:00 US/Eastern'


@pytest.mark.asyncio
async def test_a_gtd_entry_carries_its_good_till_date(tmp_path):
    stack = staged_stack(tmp_path, gate=True)
    try:
        result = await stack.api.place_expressive_order(
            audit(), 'BUY', QUANTITY, {'order_type': 'LIMIT', 'limit_price': 10.0, 'tif': 'GTD',
                                       'good_till_date': GTD_DATE}, algo_name=OWNER)
        assert result.is_success(), result.error
        (entry,) = stack.broker.sent
        assert (entry.tif, entry.good_till_date) == ('GTD', GTD_DATE)
    finally:
        stack.close()


@pytest.mark.asyncio
async def test_owner_decision_unsure_01_today_the_legs_of_a_gtd_entry_expire_with_it(tmp_path):
    """RECORDED FOR THE OWNER, not endorsed (register UNSURE-01, decision 12).

    Protective legs are good-till-cancelled so that a filled position keeps its stop from
    the next session on (2026-11-05). The one exception is a GTD entry: its legs inherit
    ``GTD`` AND the entry's date, so the stop of a position filled on the 17th is gone at
    16:00 on the 18th. That is what the code does today (commit 6b88351 made it so
    deliberately; the comment three lines above it says the opposite), and it had no test
    either way. Whichever way the owner decides, this test is the place to change.
    """
    stack = staged_stack(tmp_path, gate=True)
    try:
        result = await stack.api.place_expressive_order(
            audit(), 'BUY', QUANTITY, {'order_type': 'LIMIT', 'limit_price': 10.0, 'tif': 'GTD',
                                       'good_till_date': GTD_DATE, 'exit_type': 'BRACKET',
                                       'take_profit_price': 12.5, 'stop_loss_price': 8.25}, algo_name=OWNER)
        assert result.is_success(), result.error
        assert [(s.tif, s.good_till_date) for s in stack.broker.sent] == [('GTD', GTD_DATE)] * 3
    finally:
        stack.close()
