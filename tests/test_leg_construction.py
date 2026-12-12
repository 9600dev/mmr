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
    # The short's trailing AMOUNT: a price distance, in auxPrice. (Until this row only a random
    # draw of the property below sent one for a SELL entry; written to the percent field for
    # shorts alone, it passed every example.)
    'trailing-amount': (
        {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'TRAILING_STOP', 'trailing_stop_amount': 0.75},
        [('LMT', 'SELL', QUANTITY, 10.0, None, None, None, False, 'DAY'),
         ('TRAIL', 'BUY', QUANTITY, None, 0.75, None, ENTRY, True, 'GTC')]),
    'plain-market': (
        {'order_type': 'MARKET'},
        [('MKT', 'SELL', QUANTITY, None, None, None, None, True, 'DAY')]),
}

_CASES = ([('BUY', name, spec, legs) for name, (spec, legs) in BUY_SPECS.items()]
          + [('SELL', name, spec, legs) for name, (spec, legs) in SELL_SPECS.items()])


def _rows(sent):
    """A group of orders as sent, in the shape of the tables above (ENTRY = the first of them)."""
    entry_id = sent[0].order_id if sent else None
    return [(s.order_type, s.action, s.quantity, s.limit_price, s.aux_price, s.trailing_percent,
             ENTRY if s.parent_id == entry_id and s.parent_id else (s.parent_id or None),
             s.transmit, s.tif) for s in sent]


def _as_sent(broker):
    """The broker's record in the shape of the tables above."""
    return _rows(broker.sent)


@pytest.mark.asyncio
@pytest.mark.parametrize('action, name, spec, legs', _CASES, ids=[f'{a}-{n}' for a, n, _s, _l in _CASES])
async def test_the_broker_is_sent_exactly_these_orders_in_this_order(tmp_path, action, name, spec, legs):
    # AUDIT is flat, so the entry opens. The OTHER instrument holds a position this side would
    # CLOSE: read for the wrong instrument, the entry would be taken for an exit and lose its legs.
    stack = staged_stack(tmp_path, gate=True, other_held=-50 if action == 'BUY' else 50)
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
# Every time in force the spec accepts but GTD (which needs a date; its legs are an owner
# decision, recorded at the end of this file). FOK and OPG were missing until the review of
# 2026-12-12: the legs of such an entry could go out FOK / OPG themselves, and the entry as a
# DAY order, with every test green.
NOT_GTD = ['DAY', 'GTC', 'IOC', 'FOK', 'OPG']
_TIFS = st.sampled_from(NOT_GTD)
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
    # The legs sit on the right side of the entry: of its limit, or - for a MARKET entry - of
    # every price the instrument is quoted at (9.98 / 10.00 / 10.02). The request is then one
    # the server accepts whether or not it judges a MARKET entry against the market (it does
    # not today: BUG-44), so this property does not start failing the day it does.
    low, high = (9.98, 10.02) if market else (limit, limit)
    below = round(low - draw(_CENTS), 2)                         # strictly below the entry, > 4.00
    above = round(high + draw(_CENTS), 2)                        # strictly above the entry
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
    # The other instrument always holds what would make the opposite classification true: a
    # position this side closes when AUDIT is flat, the mirror of AUDIT's when it is held.
    closes = 50 if action.strip().upper() == 'SELL' else -50
    stack = staged_stack(directory, held=held, other_held=-held if held else closes, gate=True)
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
    # ... as asked: a close that was to fill at once or not at all does not rest in the book
    assert (only.tif, only.outside_rth) == (spec['tif'], spec['outside_rth'])


# ---------------------------------------------------------------------------
# An order that crosses the position: the reduction alone, then the remainder with its legs
# ---------------------------------------------------------------------------

HELD = 100                                   # against which QUANTITY more is asked for
# (position, side, the spec and its group as the tables above have them: for QUANTITY shares)
_FLIPS = ([(HELD, 'SELL', name, spec, legs) for name, (spec, legs) in SELL_SPECS.items()]
          + [(-HELD, 'BUY', name, spec, legs) for name, (spec, legs) in BUY_SPECS.items()])


@pytest.mark.asyncio
@pytest.mark.parametrize('held, action, name, spec, legs', _FLIPS, ids=[f'{a}-{n}' for _h, a, n, _s, _l in _FLIPS])
async def test_a_position_crossing_order_is_the_reduction_alone_and_then_the_remainder_with_its_legs(
        tmp_path, held, action, name, spec, legs):
    """SELL 137 with 100 held is two things: 100 that close the long and 37 that open a short.
    The reduction goes first, as ONE transmitting order with no legs (an opposite-side child
    of an order that closes a position would open a new one). The remainder is the protected
    entry the spec describes, for ITS size: legs for 37, attached to the opening entry - not
    for 137, not attached to the reduction, and not missing. (The tests of the split that
    existed all carry ``exit_type='NONE'``: none sent a position-crossing order with legs.)"""
    stack = staged_stack(tmp_path, held=held, gate=True)
    broker = stack.broker
    try:
        result = await stack.api.place_expressive_order(
            audit(), action, HELD + QUANTITY, dict(spec), algo_name=OWNER, client_intent_id='flip')
        assert result.is_success(), result.error
        reduction, opening = broker.sent[0], broker.sent[1:]
        entry = legs[0]
        assert _rows([reduction]) == [(entry[0], action, HELD, entry[3], None, None, None, True, entry[8])]
        assert _rows(opening) == legs

        assert {s.owner for s in broker.sent} == {OWNER} and {s.account for s in broker.sent} == {ACCOUNT}
        assert {s.con_id for s in broker.sent} == {audit().conId} and {s.intent for s in broker.sent} == {'flip'}
        # the reduction was at the exchange before anything of the remainder was sent; the
        # opening entry was never there without every one of its legs
        opening_entry, opening_legs = opening[0].order_id, {s.order_id for s in opening[1:]}
        assert broker.timeline[0] == ('sent', reduction.order_id, {reduction.order_id}, frozenset())
        for event, order_id, at_exchange, _staged in broker.timeline:
            if opening_entry in at_exchange:
                assert opening_legs <= at_exchange, f'after {event} of order {order_id}'
        assert [s.order_id for s in broker.working()] == [s.order_id for s in broker.sent] and broker.staged() == []
        # the reply and the journal say which orders are which half
        outcome = result.execution_outcome
        assert outcome['reduction'] == {'status': 'SUBMITTED', 'quantity': float(HELD), 'order_ids': [reduction.order_id]}
        assert outcome['opening'] == {'status': 'SUBMITTED', 'quantity': float(QUANTITY),
                                      'order_ids': [s.order_id for s in opening]}
        assert [t.order.orderId for t in result.obj] == [s.order_id for s in broker.sent]
        row = stack.journal('flip')
        assert row['status'] == 'SUBMITTED' and [o['orderId'] for o in row['orders']] == [s.order_id for s in broker.sent]
    finally:
        stack.close()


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


_LEGGED_LIMIT = ['bracket', 'stop-loss', 'trailing-percent', 'trailing-amount']     # every copy of the leg builder


@pytest.mark.asyncio
@pytest.mark.parametrize('name', _LEGGED_LIMIT)
async def test_owner_decision_unsure_01_today_the_legs_of_a_gtd_entry_expire_with_it(tmp_path, name):
    """RECORDED FOR THE OWNER, not endorsed (register UNSURE-01, decision 12).

    Protective legs are good-till-cancelled so that a filled position keeps its stop from
    the next session on (2026-11-05). The one exception is a GTD entry: its legs inherit
    ``GTD`` AND the entry's date, so the stop of a position filled on the 17th is gone at
    16:00 on the 18th. That is what the code does today (commit 6b88351 made it so
    deliberately; the comment three lines above it says the opposite), and it had no test
    either way. Whichever way the owner decides, this test is the place to change.
    """
    spec, legs = BUY_SPECS[name]
    stack = staged_stack(tmp_path, gate=True)
    try:
        result = await stack.api.place_expressive_order(
            audit(), 'BUY', QUANTITY, dict(spec, tif='GTD', good_till_date=GTD_DATE), algo_name=OWNER)
        assert result.is_success(), result.error
        assert [(s.tif, s.good_till_date) for s in stack.broker.sent] == [('GTD', GTD_DATE)] * len(legs)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('tif', NOT_GTD)
@pytest.mark.parametrize('name', _LEGGED_LIMIT)
async def test_only_a_gtd_order_carries_a_good_till_date(tmp_path, name, tif):
    """A spec can hold a date beside any time in force (one edited from GTD to DAY keeps it).
    It means something on a GTD order and nowhere else: the entry goes out without it, and
    so do its legs, which are good-till-cancelled. Until 2026-12-10 the legs of an entry
    that was not GTD could carry the spec's date with every test green."""
    spec, legs = BUY_SPECS[name]
    stack = staged_stack(tmp_path, gate=True)
    try:
        result = await stack.api.place_expressive_order(
            audit(), 'BUY', QUANTITY, dict(spec, tif=tif, good_till_date=GTD_DATE), algo_name=OWNER)
        assert result.is_success(), result.error
        assert [(s.tif, s.good_till_date) for s in stack.broker.sent] == [(tif, '')] + [('GTC', '')] * (len(legs) - 1)
    finally:
        stack.close()


# ---- the entry's time in force is the ENTRY's: every table row under every one of them -------
#
# `tif` says how long the ENTRY may wait: FOK fills whole at once or not at all, IOC takes
# what is there and cancels the rest, OPG trades in the opening auction. Two things follow
# for every order the spec turns into, and until the review of 2026-12-12 FOK and OPG were
# drawn by no test and sent by no example:
#   * the entry (and each half of an order that crosses the position, and a close) goes out
#     with THAT time in force. A fill-or-kill entry sent as a DAY order rests in the book and
#     can fill hours later, in parts - the opposite of what was asked;
#   * a protective leg never inherits it. A stop that is itself fill-or-kill, or good for
#     the opening auction only, cannot rest beside the position it is for - the 2026-11-05
#     defect (a DAY stop expiring at the close) with a shorter fuse.
# The tables at the top give each group under the one time in force its row carries (DAY
# for most); here every row - both sides, LIMIT and MARKET, every copy of the leg builder,
# the plain entries - goes out again under each of the five, and what the broker is sent
# differs in the entry's time in force alone.

@pytest.mark.asyncio
@pytest.mark.parametrize('tif', NOT_GTD)
@pytest.mark.parametrize('action, name, spec, legs', _CASES, ids=[f'{a}-{n}' for a, n, _s, _l in _CASES])
async def test_the_entry_goes_out_with_the_time_in_force_asked_for_and_every_leg_good_till_cancelled(
        tmp_path, action, name, spec, legs, tif):
    stack = staged_stack(tmp_path, gate=True, other_held=-50 if action == 'BUY' else 50)
    try:
        result = await stack.api.place_expressive_order(
            audit(), action, QUANTITY, dict(spec, tif=tif), algo_name=OWNER)
        assert result.is_success(), result.error
        entry, *protective = legs
        assert _as_sent(stack.broker) == [entry[:8] + (tif,)] + protective
        assert all(leg[8] == 'GTC' for leg in protective)                # what the tables say of every leg
        assert {s.good_till_date for s in stack.broker.sent} == {''}
        assert [s.order_id for s in stack.broker.working()] == [s.order_id for s in stack.broker.sent]
    finally:
        stack.close()


_CLOSES = [
    # (id, the spec of the close: one that carries legs - they are dropped - and a plain one)
    ('limit-with-a-stop-loss-in-the-spec',
     {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 8.25}, 'LMT'),
    ('plain-market', {'order_type': 'MARKET'}, 'MKT'),
]


@pytest.mark.asyncio
@pytest.mark.parametrize('tif', NOT_GTD + ['GTD'])
@pytest.mark.parametrize('held, action', [(100, 'SELL'), (-100, 'BUY')], ids=['close-a-long', 'cover-a-short'])
@pytest.mark.parametrize('spec, order_type', [case[1:] for case in _CLOSES], ids=[case[0] for case in _CLOSES])
async def test_a_closing_entry_goes_out_with_the_time_in_force_asked_for(tmp_path, held, action, spec, order_type, tif):
    """An exit is sent as it was asked for. A close that was to fill at once or be cancelled
    (FOK, IOC) and went out as a DAY order is still working after its caller has stopped
    expecting it; one that was to rest (GTC, or until a date) and went out DAY is gone at the
    close with the position still there. The spec holds a date beside every time in force:
    it goes out on the GTD close and on no other. (No test read the time in force of an order
    that only closes: the examples above this section check its side, size and legs.)"""
    stack = staged_stack(tmp_path, held=held, other_held=-held, gate=True)
    try:
        result = await stack.api.place_expressive_order(
            audit(), action, 60, dict(spec, tif=tif, good_till_date=GTD_DATE), algo_name=OWNER)
        assert result.is_success(), result.error
        (only,) = stack.broker.sent
        assert (only.order_type, only.action, only.quantity, only.parent_id, only.transmit) == (
            order_type, action, 60.0, 0, True)
        assert (only.tif, only.good_till_date) == (tif, GTD_DATE if tif == 'GTD' else '')
        assert stack.broker.working() == [only]
    finally:
        stack.close()


_CROSSINGS = [(HELD, 'SELL', name, *SELL_SPECS[name]) for name in ('bracket', 'trailing-amount', 'plain-market')] \
    + [(-HELD, 'BUY', name, *BUY_SPECS[name]) for name in ('market-bracket', 'stop-loss', 'trailing-percent')]


@pytest.mark.asyncio
@pytest.mark.parametrize('tif', ['IOC', 'FOK', 'OPG'])
@pytest.mark.parametrize('held, action, name, spec, legs', _CROSSINGS,
                         ids=[f'{a}-{n}' for _h, a, n, _s, _l in _CROSSINGS])
async def test_both_halves_of_a_position_crossing_order_keep_its_time_in_force_and_no_leg_does(
        tmp_path, held, action, name, spec, legs, tif):
    """SELL 137 FOK with 100 held: the 100 that close and the 37 that open both go out FOK;
    the legs of the 37 are good till cancelled."""
    stack = staged_stack(tmp_path, held=held, gate=True)
    try:
        result = await stack.api.place_expressive_order(
            audit(), action, HELD + QUANTITY, dict(spec, tif=tif), algo_name=OWNER)
        assert result.is_success(), result.error
        reduction, opening = stack.broker.sent[0], stack.broker.sent[1:]
        entry, *protective = legs
        assert _rows([reduction]) == [(entry[0], action, HELD, entry[3], None, None, None, True, tif)]
        assert _rows(opening) == [entry[:8] + (tif,)] + protective
        assert all(leg[8] == 'GTC' for leg in protective)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('name', _LEGGED_LIMIT)
async def test_a_regular_hours_only_entry_has_regular_hours_only_legs(tmp_path, name):
    """The legs carry the entry's regular-hours restriction: a take-profit that may fill in
    the extended session is not what an order restricted to the regular one asked for. One
    example per copy of the leg builder (the property above draws the flag at random, and
    was the only test that read it on a leg)."""
    spec, legs = BUY_SPECS[name]
    stack = staged_stack(tmp_path, gate=True)
    try:
        result = await stack.api.place_expressive_order(
            audit(), 'BUY', QUANTITY, dict(spec, outside_rth=False), algo_name=OWNER)
        assert result.is_success(), result.error
        assert [s.outside_rth for s in stack.broker.sent] == [False] * len(legs)
    finally:
        stack.close()
