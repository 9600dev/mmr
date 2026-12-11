"""Only the named exemption skips a check, and an exempt order is still an opening.

HARM. The gates in front of an opening order - the trading filter, the margin
preview, the size cap, the loss and count limits, the approver tier, the
proposal requirement - were stated and tested with stocks. Which of them an
order meets also depends on its SECURITY TYPE, in one place per gate, and
until this file no test sent anything but a stock through them:

  * "every currency-pair order is an exit" (no gate at all), "a pair
    reduction is an open" (an exit refused), "the approver tier does not
    apply to pairs", "the proposal requirement does not apply to pairs" and
    "the filter's refusal is ignored for pairs" each passed the suite;
  * so did "options and futures skip the margin preview" - the only check
    that sees what a written option obliges - and "options and futures skip
    the size cap", and the multiplier dropped from the value on either path.

WHAT IS STATED, through the real RPC handler, Trader, splitter, executioner,
risk gate and placement chokepoint, on BOTH order paths (the direct
``place_order_simple`` and the expressive ``place_expressive_order``):

  1. For every security type and every gate state, an opening order from a
     flat position reaches the broker only if no check that APPLIES to its
     type refuses it, and does reach it when every check passes. The table
     ``REFUSES`` below is the specification: which types each state refuses.
     The one exemption is the documented one - a currency pair is not
     margin-previewed and not size-capped, and so needs neither the
     account's value nor a price. That an exempt order IS placed is not
     stated here: it is today's behaviour and the owner's decision 18, and
     it is pinned by name in tests/test_forex_order_gates.py. Here an exempt
     order is placed or refused, and the answer says which.
     All of it holds as well for an order that ADDS to what is already held
     on its own side - a purchase beside a long, a sale beside a short, with
     less held than the order is for and with more. Nothing is reduced and
     every unit opens: a holding is not an authorization to add to it.
  2. For every security type and every gate state, an order that only
     reduces the broker's position in that exact contract is placed, as
     requested: no gate state refuses an exit, whatever the instrument.
     Up to and including an order for exactly the whole position.
  3. The same two statements for any size, any same-side holding and any
     limit price (Hypothesis), so they do not rest on the table's quantities.
  4. Neither statement depends on what is held in OTHER contracts that carry
     the same symbol - the underlying beside its option, another strike,
     another contract month, a second listing, another pair with the same
     base currency. An order is an exit only against the position in its own
     contract: a SELL beside longs held under the same name still opens, and
     a reduction beside larger opposite holdings is still a reduction.
  5. For every security type and every gate state, an order for MORE than
     is held on the other side is two things, and each is treated as what it
     is. What is held is closed: exactly that much reaches the broker, first,
     in every gate state. The rest is an opening order: it reaches the broker
     only if no check that applies to its type refuses it, and does reach it
     when every check passes. An order is an exit whatever its size - the
     classification follows the direction, not the amount - so this is the
     one region where "is an exit" and "only reduces" differ: taken as one
     thing, an order for five against three held is five past every gate,
     and two of them open a position that nothing looked at. The answer says
     which happened: it calls the order PARTIAL - the documented name of
     this outcome - exactly when the rest is not at the broker. And for any
     holding, any excess over it and any limit price (Hypothesis).
     The rest goes out BEHIND the reduction, never instead of it: when the
     broker does not take the reduction, nothing of the rest is sent, and
     the answer is neither a success nor PARTIAL.

Statements that need an owner decision (decision 18) are written as strict
xfails with that reason: what a WRITTEN option is valued at (today the premium
it collects - three statements), and whether forex stays unbounded under the
shipped default limits (one order, and a sequence of them under a daily cap).

No statement here needs a pair to be exempt in order to hold. Every pair
order in the tables and the properties, together with what is held on its
side, is worth less than the default size cap allows any instrument (asserted
beside the quantities), so "placed when every check passes" is true of a pair
whether or not that cap applies to it; in the states a pair is exempt from,
either outcome is accepted. For a pair, "held" is IB's position in that pair -
the reading in force today; the other one (the currency balance) is also the
owner's decision 18, written as strict xfails in tests/test_forex_order_gates.py.

Fixtures are not unit: multipliers 100 and 50, a pair whose two currencies are
both foreign to the account (EUR.GBP at 1.25 USD per GBP), bid != ask != last,
no last trade for the pair, and up to three other instruments of the same
name held beside the one being ordered.
"""
import logging

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from non_stock_harness import (
    GATE_STATES, INSTRUMENTS, QUOTES, floor_value, option, pair, placed_orders, retire, run, send,
    started_trader,
)
from non_stock_harness import retire_traders  # noqa: F401  (autouse: stops every Trader a test built)
from non_stock_harness import same_name_as, stock
from non_stock_harness import ACCOUNT_VALUE, FX_TO_BASE
from non_stock_harness import limits_at_the_broker
from non_stock_harness import one_calendar_day  # noqa: F401  (autouse: "today" does not change during a test)
from non_stock_harness import broker_drops_the_first_order
from trader.trading.risk_gate import RiskLimits

SEC_TYPES = ('STK', 'OPT', 'FUT', 'FOP', 'CASH')
PATHS = ('direct', 'expressive')
EVERY_TYPE = frozenset(SEC_TYPES)
# The documented exemption (CLAUDE.md, "Risk gate": a forex conversion is not
# position concentration; margin_checks: 'skipped:forex-cash').
NOT_A_PAIR = EVERY_TYPE - {'CASH'}

# THE SPECIFICATION: the security types whose OPENING orders each gate state
# refuses. Written out, not derived from the implementation.
REFUSES = {
    'every check passes': frozenset(),
    'no risk gate object': EVERY_TYPE,
    'trading filter denies the type': EVERY_TYPE,
    'daily PnL unreadable': EVERY_TYPE,
    'daily loss limit hit': EVERY_TYPE,
    'open-order limit hit': EVERY_TYPE,
    'approver tier above the threshold, no key': EVERY_TYPE,
    'proposal approval required': EVERY_TYPE,
    # the margin preview: not for a pair
    'margin preview raises': NOT_A_PAIR,
    'margin preview is empty': NOT_A_PAIR,
    'margin preview over the leverage limit': NOT_A_PAIR,
    'margin preview under the cushion': NOT_A_PAIR,
    # the size cap, the value it is measured against and the price it needs: not for a pair
    'size cap exceeded': NOT_A_PAIR,
    'daily turnover cap spent': NOT_A_PAIR,
    'account value unreadable': NOT_A_PAIR,
    'no quote': NOT_A_PAIR,
}
assert set(REFUSES) == set(GATE_STATES) | {'every check passes'}

# Quantities that are not 1, per type: contracts for derivatives, currency units for a pair.
QUANTITY = {'STK': 7, 'OPT': 3, 'FUT': 2, 'FOP': 4, 'CASH': 3_000}
# One step of size in the properties: a share or a contract, or this many units of a pair.
PAIR_UNIT = 500


def _inside_the_default_size_cap(pair_units):
    """True when a position of ``pair_units`` in the pair - at the highest
    price a case can put on it, a limit 3% above the ask - is worth less than
    the default size cap allows ANY instrument on this harness's account."""
    worth = pair_units * QUOTES['CASH'][1] * 1.03 * FX_TO_BASE['GBP']
    return worth < RiskLimits().max_position_size_pct * ACCOUNT_VALUE


# No statement of this file needs a pair to be EXEMPT from the size cap in
# order to hold: the largest pair position a case builds - the table's order
# from flat, or eight steps ordered beside eight held on the same side in the
# properties - is inside the cap that applies to everything else. Whether the
# cap should apply to a pair is the owner's decision 18; "placed when every
# check passes" is true of these orders either way.
assert _inside_the_default_size_cap(max(QUANTITY['CASH'], 16 * PAIR_UNIT))

# What an order ADDS to when it is not sent from flat: a holding on its own
# side that is smaller than the order, and one that is larger.
ALREADY_HELD = {'STK': (4, 20), 'OPT': (2, 5), 'FUT': (1, 6), 'FOP': (3, 9), 'CASH': (2_000, 5_000)}
assert all(smaller < QUANTITY[sec_type] < larger for sec_type, (smaller, larger) in ALREADY_HELD.items())
assert _inside_the_default_size_cap(QUANTITY['CASH'] + max(ALREADY_HELD['CASH']))


@pytest.fixture(autouse=True)
def _quiet():
    """The order path logs every call at DEBUG; formatting it costs more than
    running it, and nothing here reads the log."""
    logging.disable(logging.CRITICAL)
    yield
    logging.disable(logging.NOTSET)


def _limit(sec_type, action):
    """A marketable limit: above the ask for a BUY, below the bid for a SELL."""
    bid, ask, _last = QUOTES[sec_type]
    return round(ask * 1.01, 4) if action == 'BUY' else round(bid * 0.99, 4)


def _outcome(sec_type, state, path, action, quantity, limit, held=0.0):
    contract = INSTRUMENTS[sec_type]()
    trader = started_trader(contract, held=held)
    if state != 'every check passes':
        GATE_STATES[state](trader, contract, floor_value(contract, quantity, limit))
    try:
        result = run(send(trader, path, contract, action, quantity, limit))
        return result, placed_orders(trader)
    finally:
        retire(trader)


def _order_type(limit):
    return 'MKT' if limit is None else 'LMT'


# --------------------------------------------------------------------------
# 1. Opening orders: the whole table
# --------------------------------------------------------------------------

@pytest.mark.parametrize('state', sorted(REFUSES))
@pytest.mark.parametrize('sec_type', SEC_TYPES)
def test_an_opening_order_reaches_the_broker_only_past_every_check_that_applies_to_its_type(sec_type, state):
    wrong = []
    quantity = QUANTITY[sec_type]
    for path in PATHS:
        for action in ('BUY', 'SELL'):
            for limit in (None, _limit(sec_type, action)):
                if state == 'no quote' and limit is not None:
                    continue        # a limit order carries its own price
                result, placed = _outcome(sec_type, state, path, action, quantity, limit)
                case = f'{path} {action} {quantity} {sec_type} {_order_type(limit)}'
                if sec_type in REFUSES[state]:
                    if placed or result.is_success():
                        wrong.append(f'{case}: PLACED {placed} although "{state}" applies to {sec_type}')
                    elif not str(result.error or result.exception or '').strip():
                        wrong.append(f'{case}: refused without saying why')
                elif state != 'every check passes':
                    # An exemption (today: a pair's). That the exempt order IS placed is today's
                    # behaviour and the owner's decision 18: it is pinned by name in
                    # tests/test_forex_order_gates.py and deliberately not stated here. What is
                    # stated: the answer says what happened.
                    this_order = [(action, float(quantity), _order_type(limit))]
                    if (placed, result.is_success()) not in ((this_order, True), ([], False)):
                        wrong.append(f'{case}: answered success={result.is_success()} with {placed} at the broker')
                elif not result.is_success() or placed != [(action, float(quantity), _order_type(limit))]:
                    wrong.append(f'{case}: expected exactly this order at the broker, got {placed} '
                                 f'({result.error})')
    assert not wrong, '\n'.join(wrong)


def _opening_fault(sec_type, state, action, quantity, limit, result, placed):
    """What is wrong with the outcome of an order of which every unit opens,
    judged as the table above judges an order from flat - or None."""
    this_order = [(action, float(quantity), _order_type(limit))]
    if sec_type in REFUSES[state]:
        if placed or result.is_success():
            return f'PLACED {placed} although "{state}" applies to {sec_type}'
        if not str(result.error or result.exception or '').strip():
            return 'refused without saying why'
    elif state != 'every check passes':
        # an exemption (decision 18): placed or refused, and the answer says which
        if (placed, result.is_success()) not in ((this_order, True), ([], False)):
            return f'answered success={result.is_success()} with {placed} at the broker'
    elif not result.is_success() or placed != this_order:
        return f'expected exactly this order at the broker, got {placed} ({result.error})'
    return None


@pytest.mark.parametrize('state', sorted(REFUSES))
@pytest.mark.parametrize('sec_type', SEC_TYPES)
def test_an_order_that_adds_to_a_holding_on_its_own_side_meets_every_check_an_opening_order_meets(sec_type, state):
    """A purchase beside a long in the same contract, a sale beside a short,
    with less held than the order is for and with more; on each path, at
    market and at a limit. Nothing is reduced: every unit of the order opens,
    so it reaches the broker only past every check that applies to its type.
    A holding is not an authorization to add to it."""
    wrong = []
    quantity = QUANTITY[sec_type]
    for already in ALREADY_HELD[sec_type]:
        for path in PATHS:
            for action in ('BUY', 'SELL'):
                for limit in (None, _limit(sec_type, action)):
                    if state == 'no quote' and limit is not None:
                        continue        # a limit order carries its own price
                    held = already if action == 'BUY' else -already
                    result, placed = _outcome(sec_type, state, path, action, quantity, limit, held=held)
                    fault = _opening_fault(sec_type, state, action, quantity, limit, result, placed)
                    if fault:
                        wrong.append(f'{path} {action} {quantity} {sec_type} {_order_type(limit)} beside '
                                     f'{held} already held: {fault}')
    assert not wrong, '\n'.join(wrong)


# --------------------------------------------------------------------------
# 2. Reductions: the whole table
# --------------------------------------------------------------------------

@pytest.mark.parametrize('state', sorted(REFUSES))
@pytest.mark.parametrize('sec_type', SEC_TYPES)
def test_an_order_that_only_reduces_the_position_is_placed_in_every_gate_state(sec_type, state):
    wrong = []
    quantity = QUANTITY[sec_type]
    # A long reduced by a SELL and a short reduced by a BUY, on each path; one
    # at market and one at a limit per path (the order type of an exit is
    # drawn freely in the property below).
    cases = [('direct', 'SELL', None), ('direct', 'BUY', _limit(sec_type, 'BUY')),
             ('expressive', 'SELL', _limit(sec_type, 'SELL')), ('expressive', 'BUY', None)]
    for path, action, limit in cases:
        held = quantity * 3 if action == 'SELL' else -quantity * 3
        result, placed = _outcome(sec_type, state, path, action, quantity, limit, held=held)
        if not result.is_success() or placed != [(action, float(quantity), _order_type(limit))]:
            wrong.append(f'{path} {action} {quantity} {sec_type} {_order_type(limit)} against {held}: '
                         f'expected exactly this reduction at the broker, got {placed} ({result.error})')
    assert not wrong, '\n'.join(wrong)


@pytest.mark.parametrize('state', sorted(REFUSES))
@pytest.mark.parametrize('sec_type', SEC_TYPES)
def test_an_order_for_exactly_the_whole_position_is_placed_in_every_gate_state(sec_type, state):
    """The edge of "only reduces": the order is for all that is held and not
    one unit more. It closes the position and opens nothing, so no gate state
    refuses it and nothing is left over for one to refuse."""
    wrong = []
    quantity = QUANTITY[sec_type]
    # The order types the table above does not send on each path and side.
    cases = [('direct', 'SELL', _limit(sec_type, 'SELL')), ('direct', 'BUY', None),
             ('expressive', 'SELL', None), ('expressive', 'BUY', _limit(sec_type, 'BUY'))]
    for path, action, limit in cases:
        held = quantity if action == 'SELL' else -quantity
        result, placed = _outcome(sec_type, state, path, action, quantity, limit, held=held)
        if not result.is_success() or placed != [(action, float(quantity), _order_type(limit))]:
            wrong.append(f'{path} {action} {quantity} {sec_type} {_order_type(limit)} against exactly {held}: '
                         f'expected the whole position closed by one order, got {placed} ({result.error})')
    assert not wrong, '\n'.join(wrong)


# --------------------------------------------------------------------------
# 3. Any size, any same-side holding, any limit
# --------------------------------------------------------------------------

_SETTINGS = settings(max_examples=120, deadline=None, suppress_health_check=[HealthCheck.too_slow])

_limit_offsets = st.one_of(st.none(), st.floats(min_value=-0.03, max_value=0.03, allow_nan=False))


def _limit_at(sec_type, offset):
    if offset is None:
        return None
    bid, ask, _last = QUOTES[sec_type]
    return round(((bid + ask) / 2) * (1 + offset), 4)


@_SETTINGS
@given(sec_type=st.sampled_from(SEC_TYPES), state=st.sampled_from(sorted(REFUSES)), path=st.sampled_from(PATHS),
       action=st.sampled_from(['BUY', 'SELL']), size=st.integers(min_value=1, max_value=8),
       already_held=st.integers(min_value=0, max_value=8), offset=_limit_offsets)
def test_an_opening_order_of_any_size_meets_the_checks_of_its_type(
        sec_type, state, path, action, size, already_held, offset):
    """From flat, or ADDING to a holding on the same side: every unit opens."""
    unit = PAIR_UNIT if sec_type == 'CASH' else 1
    quantity, held = size * unit, already_held * unit * (1 if action == 'BUY' else -1)
    limit = None if state == 'no quote' else _limit_at(sec_type, offset)
    result, placed = _outcome(sec_type, state, path, action, quantity, limit, held=held)
    if sec_type in REFUSES[state]:
        assert not result.is_success() and placed == []
    elif state != 'every check passes':
        # an exemption (decision 18): placed or refused, and the answer says which
        this_order = [(action, float(quantity), _order_type(limit))]
        assert (placed, result.is_success()) in ((this_order, True), ([], False)), result.error
    else:
        assert result.is_success(), result.error
        assert placed == [(action, float(quantity), _order_type(limit))]


@_SETTINGS
@given(sec_type=st.sampled_from(SEC_TYPES), state=st.sampled_from(sorted(REFUSES)), path=st.sampled_from(PATHS),
       action=st.sampled_from(['BUY', 'SELL']), size=st.integers(min_value=1, max_value=8),
       beyond=st.integers(min_value=0, max_value=8), offset=_limit_offsets)
def test_a_reduction_of_any_size_is_placed_whatever_the_gates_say(
        sec_type, state, path, action, size, beyond, offset):
    """Up to and including the whole position, long or short."""
    unit = PAIR_UNIT if sec_type == 'CASH' else 1
    quantity = size * unit
    held = (size + beyond) * unit * (1 if action == 'SELL' else -1)
    limit = _limit_at(sec_type, offset)
    result, placed = _outcome(sec_type, state, path, action, quantity, limit, held=held)
    assert result.is_success(), result.error
    assert placed == [(action, float(quantity), _order_type(limit))]


# --------------------------------------------------------------------------
# 4. A holding in another contract is not a position in this one
# --------------------------------------------------------------------------

def _outcome_beside(sec_type, state, path, action, quantity, limit, held, elsewhere):
    """As ``_outcome``, in a book that also holds ``elsewhere`` (signed) of
    every OTHER instrument that carries the contract's symbol: the underlying
    stock beside its option, another strike, another contract month, a second
    listing of the ticker, another pair with the same base currency."""
    contract = INSTRUMENTS[sec_type]()
    others = same_name_as(contract)
    assert others and all(other.symbol == contract.symbol and other.conId != contract.conId for other in others)
    trader = started_trader(contract, held=held, beside=[(other, elsewhere) for other in others])
    if state != 'every check passes':
        GATE_STATES[state](trader, contract, floor_value(contract, quantity, limit))
    try:
        result = run(send(trader, path, contract, action, quantity, limit))
        # whatever is at the broker is an order in the contract that was ordered
        assert {int(trade.contract.conId) for trade in trader.placed} <= {int(contract.conId)}
        return result, placed_orders(trader)
    finally:
        retire(trader)


# One at market and one at a limit per path, each side on each path.
_BESIDE_CASES = [('direct', 'SELL', False), ('direct', 'BUY', True), ('expressive', 'SELL', True),
                 ('expressive', 'BUY', False)]


@pytest.mark.parametrize('state', sorted(REFUSES))
@pytest.mark.parametrize('sec_type', SEC_TYPES)
def test_what_is_held_under_the_same_name_in_another_contract_does_not_make_an_order_an_exit(sec_type, state):
    """A SELL beside LONG holdings in every other contract of that name, a
    BUY beside short ones, and nothing held in the contract ordered. Summed
    by name the order would reduce a position; in fact it opens one, and it
    meets what an opening order of its type meets from an empty book."""
    wrong = []
    quantity = QUANTITY[sec_type]
    for path, action, at_a_limit in _BESIDE_CASES:
        limit = _limit(sec_type, action) if at_a_limit else None
        if state == 'no quote' and limit is not None:
            continue        # a limit order carries its own price
        elsewhere = quantity * 3 if action == 'SELL' else -quantity * 3
        result, placed = _outcome_beside(sec_type, state, path, action, quantity, limit, 0, elsewhere)
        case = (f'{path} {action} {quantity} {sec_type} {_order_type(limit)} with nothing held in it and '
                f'{elsewhere} of each other contract of its name')
        this_order = [(action, float(quantity), _order_type(limit))]
        if sec_type in REFUSES[state]:
            if placed or result.is_success():
                wrong.append(f'{case}: PLACED {placed} although "{state}" applies to an opening {sec_type} order')
        elif state != 'every check passes':
            if (placed, result.is_success()) not in ((this_order, True), ([], False)):     # an exemption
                wrong.append(f'{case}: answered success={result.is_success()} with {placed} at the broker')
        elif not result.is_success() or placed != this_order:
            wrong.append(f'{case}: expected exactly this order at the broker, got {placed} ({result.error})')
    assert not wrong, '\n'.join(wrong)


@pytest.mark.parametrize('state', sorted(REFUSES))
@pytest.mark.parametrize('sec_type', SEC_TYPES)
def test_a_reduction_is_placed_whatever_is_held_under_the_same_name_in_other_contracts(sec_type, state):
    """The other direction: the contract ordered IS held, and every other
    contract of that name is held five times over on the opposite side. Summed
    by name the account is net the other way; the order still only reduces
    what is held in its own contract, and no gate state refuses it."""
    wrong = []
    quantity = QUANTITY[sec_type]
    for path, action, at_a_limit in _BESIDE_CASES:
        limit = _limit(sec_type, action) if at_a_limit else None
        held = quantity * 3 if action == 'SELL' else -quantity * 3
        result, placed = _outcome_beside(sec_type, state, path, action, quantity, limit, held, -5 * held)
        if not result.is_success() or placed != [(action, float(quantity), _order_type(limit))]:
            wrong.append(f'{path} {action} {quantity} {sec_type} {_order_type(limit)} against {held} held in it '
                         f'and {-5 * held} of each other contract of its name: expected exactly this '
                         f'reduction at the broker, got {placed} ({result.error})')
    assert not wrong, '\n'.join(wrong)


@_SETTINGS
@given(sec_type=st.sampled_from(SEC_TYPES), state=st.sampled_from(sorted(REFUSES)), path=st.sampled_from(PATHS),
       action=st.sampled_from(['BUY', 'SELL']), size=st.integers(min_value=1, max_value=8),
       elsewhere=st.integers(min_value=-40, max_value=40).filter(bool), offset=_limit_offsets)
def test_an_order_is_judged_against_the_position_in_its_own_contract_only(
        sec_type, state, path, action, size, elsewhere, offset):
    """Nothing held in the contract ordered; anything - long or short, less
    or more than the order - held in the other contracts of its name."""
    unit = PAIR_UNIT if sec_type == 'CASH' else 1
    quantity = size * unit
    limit = None if state == 'no quote' else _limit_at(sec_type, offset)
    result, placed = _outcome_beside(sec_type, state, path, action, quantity, limit, 0, elsewhere * unit)
    this_order = [(action, float(quantity), _order_type(limit))]
    if sec_type in REFUSES[state]:
        assert not result.is_success() and placed == []
    elif state != 'every check passes':
        assert (placed, result.is_success()) in ((this_order, True), ([], False)), result.error     # an exemption
    else:
        assert result.is_success(), result.error
        assert placed == this_order


# --------------------------------------------------------------------------
# 5. An order for more than is held on the other side
# --------------------------------------------------------------------------

# (held on the other side of the order, the order). The part that closes, the
# part that opens and the whole differ in size, so none can pass for another.
CROSSING = {'STK': (3, 8), 'OPT': (2, 5), 'FUT': (1, 4), 'FOP': (3, 4), 'CASH': (2_000, 5_000)}
assert all(len({across, quantity - across, quantity}) == 3 for across, quantity in CROSSING.values())
assert _inside_the_default_size_cap(CROSSING['CASH'][1] - CROSSING['CASH'][0])


def _crossing(sec_type, state, path, action, across, quantity, limit):
    """Send ``action quantity`` with ``across`` - less than the order - held
    on the OTHER side: a long under a SELL, a short under a BUY. The gate
    state is set against the value of the part that opens, ``quantity -
    across``. Returns the answer, the orders at the broker in the order they
    arrived, and the limit price of each of them that is a limit order."""
    contract = INSTRUMENTS[sec_type]()
    trader = started_trader(contract, held=across if action == 'SELL' else -across)
    if state != 'every check passes':
        GATE_STATES[state](trader, contract, floor_value(contract, quantity - across, limit))
    try:
        result = run(send(trader, path, contract, action, quantity, limit))
        return result, placed_orders(trader), limits_at_the_broker(trader)
    finally:
        retire(trader)


def _crossing_fault(sec_type, state, action, across, quantity, limit, result, placed, prices):
    """What is wrong with the outcome of an order that crosses the position -
    or None when it is what statement 5 allows."""
    kind = _order_type(limit)
    closes, opens = (action, float(across), kind), (action, float(quantity - across), kind)
    # PARTIAL is the documented name of "the reduction was placed and the rest
    # was not" (CLAUDE.md: "a PARTIAL flip result"), and the one thing the
    # answers of the two order paths have in common: one is a success object
    # that carries it, the other a failure.
    says_partial = 'PARTIAL' in str(result.error or '')
    if placed[:1] != [closes]:
        return f'the first order at the broker is not the reduction of what is held, {closes}: {placed}'
    if placed not in ([closes], [closes, opens]):
        return f'beyond the reduction only the rest, {opens}, may be at the broker, and once: {placed}'
    if limit is not None and prices != [limit] * len(placed):
        return f'at the broker at {prices}, not at the limit that was given ({limit})'
    rest_is_placed = len(placed) == 2
    if rest_is_placed and sec_type in REFUSES[state]:
        return f'the rest {opens} was PLACED although "{state}" applies to an opening {sec_type} order'
    if not rest_is_placed and state == 'every check passes':
        return f'the rest {opens} was not placed although every check passes ({result.error})'
    if rest_is_placed and (says_partial or not result.is_success()):
        return f'the whole order is at the broker and the answer does not say so ({result.error})'
    if not rest_is_placed and not says_partial:
        return (f'only the reduction is at the broker and the answer does not say that the order was placed '
                f'in part (success={result.is_success()}: {result.error})')
    return None


@pytest.mark.parametrize('state', sorted(REFUSES))
@pytest.mark.parametrize('sec_type', SEC_TYPES)
def test_an_order_that_crosses_the_position_closes_it_and_opens_the_rest_only_past_the_checks_of_its_type(
        sec_type, state):
    """A SELL for more than the long that is held, a BUY for more than the
    short, on each path, at market and at a limit. In the states the type is
    exempt from (decision 18) the rest is placed or refused, and the answer
    says which."""
    wrong = []
    across, quantity = CROSSING[sec_type]
    for path in PATHS:
        for action in ('SELL', 'BUY'):
            for limit in (None, _limit(sec_type, action)):
                if state == 'no quote' and limit is not None:
                    continue        # a limit order carries its own price
                result, placed, prices = _crossing(sec_type, state, path, action, across, quantity, limit)
                fault = _crossing_fault(sec_type, state, action, across, quantity, limit, result, placed, prices)
                if fault:
                    wrong.append(f'{path} {action} {quantity} {sec_type} {_order_type(limit)} against {across} '
                                 f'held on the other side: {fault}')
    assert not wrong, '\n'.join(wrong)


@_SETTINGS
@given(sec_type=st.sampled_from(SEC_TYPES), state=st.sampled_from(sorted(REFUSES)), path=st.sampled_from(PATHS),
       action=st.sampled_from(['BUY', 'SELL']), across=st.integers(min_value=1, max_value=8),
       beyond=st.integers(min_value=1, max_value=8), offset=_limit_offsets)
def test_an_order_of_any_size_that_crosses_the_position_is_a_reduction_and_an_opening_of_the_rest(
        sec_type, state, path, action, across, beyond, offset):
    """Anything held on the other side and any excess over it - one step
    more than the position or eight - at market or at any limit."""
    unit = PAIR_UNIT if sec_type == 'CASH' else 1
    across, quantity = across * unit, (across + beyond) * unit
    limit = None if state == 'no quote' else _limit_at(sec_type, offset)
    result, placed, prices = _crossing(sec_type, state, path, action, across, quantity, limit)
    fault = _crossing_fault(sec_type, state, action, across, quantity, limit, result, placed, prices)
    assert fault is None, fault


@pytest.mark.parametrize('sec_type', SEC_TYPES)
def test_when_the_reduction_does_not_reach_the_broker_nothing_of_the_rest_is_sent(sec_type):
    """Every check passes, so the rest WOULD be placed - behind a reduction
    that is at the broker. Here the broker loses the first order it is handed:
    the link drops under it and no receipt comes back. An opening is never
    what is left of an order whose close did not go out. The broker is handed
    the reduction and nothing after it, on each path and side, at market and
    at a limit; and the answer is neither a success nor PARTIAL, which would
    say the reduction is working."""
    wrong = []
    across, quantity = CROSSING[sec_type]
    for path in PATHS:
        for action in ('SELL', 'BUY'):
            for limit in (None, _limit(sec_type, action)):
                contract = INSTRUMENTS[sec_type]()
                trader = started_trader(contract, held=across if action == 'SELL' else -across)
                handed = broker_drops_the_first_order(trader)
                try:
                    result = run(send(trader, path, contract, action, quantity, limit))
                    placed = placed_orders(trader)
                finally:
                    retire(trader)
                case = (f'{path} {action} {quantity} {sec_type} {_order_type(limit)} against {across} held on '
                        f'the other side')
                if handed != [(action, float(across), _order_type(limit))] or placed:
                    wrong.append(f'{case}: the broker was handed {handed} and took {placed}; after a reduction '
                                 f'it did not take it may be handed nothing')
                elif result.is_success() or 'PARTIAL' in str(result.error or ''):
                    wrong.append(f'{case}: nothing is at the broker and the answer reads as if something were '
                                 f'(success={result.is_success()}: {result.error})')
    assert not wrong, '\n'.join(wrong)


# --------------------------------------------------------------------------
# Decisions the owner has not taken (decision 18)
# --------------------------------------------------------------------------

def _value_the_size_check_saw(path, contract, quantity, premium, account=100_000):
    """Place a SELL-to-open at ``premium`` and return (value the risk gate was
    handed for the size check or None if it was not asked, orders placed)."""
    bid = premium
    trader = started_trader(contract, held=0, portfolio_value=account, quote=(bid, round(bid * 1.1, 4), bid))
    seen = {}
    evaluate = trader.risk_gate.evaluate
    trader.risk_gate.evaluate = lambda **kwargs: (seen.update(kwargs), evaluate(**kwargs))[1]
    run(send(trader, path, contract, 'SELL', quantity, premium))
    return seen.get('position_value'), placed_orders(trader)


@pytest.mark.xfail(strict=True, reason='decision needed: 18 - a written option is valued at the premium it '
                                       'collects, not at what it obliges (ten written 200-puts count as 500 '
                                       'against a 10,000 cap)')
@pytest.mark.parametrize('path', PATHS)
def test_a_written_put_is_judged_on_what_it_obliges_or_is_refused(path):
    """Ten puts written at strike 200 oblige the account to buy 200 x 100 x 10
    = 200,000 of stock: twice a 100,000 account, twenty times its size cap."""
    strike, contracts, multiplier = 200.0, 10, 100
    value, placed = _value_the_size_check_saw(path, option(right='P', strike=strike), contracts, premium=0.50)
    assert placed == [] or value is not None, 'an order is at the broker that the size check was never asked about'
    assert placed == [] or value >= strike * multiplier * contracts


@pytest.mark.xfail(strict=True, reason='decision needed: 18 - the value the limits see for a written option '
                                       'falls as its premium falls, while what it obliges does not')
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('right', ['C', 'P'])
def test_the_value_of_a_written_option_never_falls_as_its_premium_falls(path, right):
    values = []
    for premium in (5.00, 0.50, 0.05):                          # the same ten contracts, further out of the money
        value, placed = _value_the_size_check_saw(path, option(right=right), 10, premium, account=10_000_000)
        assert not placed or value is not None, 'an order is at the broker that the size check was never asked about'
        values.append(None if not placed else value)
    judged = [value for value in values if value is not None]   # a refusal is always acceptable
    assert judged == sorted(judged)
    # ... and a value that is nothing does not fall either: each is at least
    # the premium the ten contracts collect, which is what is seen today
    credits = [10 * premium * 100 for premium in (5.00, 0.50, 0.05)]
    assert all(value is None or value >= credit * (1 - 1e-9) for value, credit in zip(values, credits)), values


def _value_the_size_check_saw_beside_the_underlying(path, call, quantity, premium, underlying_price):
    """As ``_value_the_size_check_saw``, in a book that also knows the
    option's underlying stock and quotes it at ``underlying_price``: what a
    written call obliges is measured against that price."""
    underlying = stock()
    assert underlying.symbol == call.symbol and underlying.secType == 'STK'
    trader = started_trader(
        call, held=0, quote=(premium, round(premium * 1.1, 4), premium),
        beside=[(underlying, 0, (underlying_price - 0.02, underlying_price + 0.02, underlying_price))])
    seen = {}
    evaluate = trader.risk_gate.evaluate
    trader.risk_gate.evaluate = lambda **kwargs: (seen.update(kwargs), evaluate(**kwargs))[1]
    run(send(trader, path, call, 'SELL', quantity, premium))
    return seen.get('position_value'), placed_orders(trader)


@pytest.mark.xfail(strict=True, reason='decision needed: 18 - a written call is valued at the premium it '
                                       'collects, not at what it obliges (ten calls written on a stock at '
                                       '10.00 count as 500 and oblige the delivery of 10,000 of stock)')
@pytest.mark.parametrize('path', PATHS)
def test_a_written_call_is_judged_on_what_it_obliges_or_is_refused(path):
    """Ten calls written on a stock that trades at 10.00 oblige the account
    to deliver 10.00 x 100 x 10 = 10,000 of stock at today's price - the
    whole size cap of a 100,000 account, and more without limit as the stock
    rises. An order that cannot be judged on that is refused."""
    underlying_price, contracts, multiplier = 10.0, 10, 100
    value, placed = _value_the_size_check_saw_beside_the_underlying(
        path, option(right='C'), contracts, premium=0.50, underlying_price=underlying_price)
    assert placed == [] or value is not None, 'an order is at the broker that the size check was never asked about'
    assert placed == [] or value >= underlying_price * multiplier * contracts


@pytest.mark.xfail(strict=True, reason='decision needed: 18 - forex is bounded by nothing under the shipped '
                                       'default limits (the approver tier is the only value check that reaches '
                                       'a CASH order and it is off by default)')
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
def test_a_pair_open_hundreds_of_times_the_account_is_not_placed_under_the_shipped_limits(path, action):
    """5,000,000 EUR against GBP on a 10,000 account, default RiskLimits, no
    approver tier, no proposal requirement: the same notional in a stock is
    refused for size."""
    contract = pair()
    trader = started_trader(contract, held=0, portfolio_value=10_000)
    run(send(trader, path, contract, action, 5_000_000))
    assert placed_orders(trader) == []


def _opened_in_a_sequence(path, contract, quantity, each, cap, orders=5):
    """Send ``orders`` identical opens under a daily turnover cap; return the
    account-currency value of those that reached the broker."""
    trader = started_trader(contract, held=0, portfolio_value=1_000_000)
    trader.risk_gate.limits.max_daily_open_notional = cap
    for _ in range(orders):
        run(send(trader, path, contract, 'BUY', quantity))
    return len(placed_orders(trader)) * each


@pytest.mark.parametrize('path', PATHS)
def test_a_sequence_of_stock_opens_stops_at_the_configured_daily_bound(path):
    """The control for the statement below: 500 shares at the 10.02 ask are
    5,010 each; under a 12,000 daily cap two are placed and the rest refused."""
    opened = _opened_in_a_sequence(path, INSTRUMENTS['STK'](), 500, each=5_010.0, cap=12_000.0)
    assert opened == 10_020.0 <= 12_000.0


@pytest.mark.xfail(strict=True, reason='decision needed: 18 - a sequence of forex opens is bounded by no '
                                       'configured limit: the daily turnover cap exempts CASH and the approver '
                                       'tier is per order')
@pytest.mark.parametrize('path', PATHS)
def test_a_sequence_of_pair_opens_stops_at_the_configured_daily_bound(path):
    """20,000 EUR.GBP at the 0.8601 ask are 21,502.50 USD each. Under the same
    12,000 daily cap all five are placed: 107,512.50 opened with no key and no
    proposal."""
    opened = _opened_in_a_sequence(path, pair(), 20_000, each=21_502.50, cap=12_000.0)
    assert opened <= 12_000.0
