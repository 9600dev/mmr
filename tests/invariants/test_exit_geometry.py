"""No exit leg that fires on arrival; no exit refused for its legs.

THE HARM. A protective stop at or beyond the entry price is not protection:
it triggers the moment the entry fills and sells (or covers) at market. A
take-profit at or inside the entry is the same thing in limit form. Both were
accepted until 2026-11-14 (`propose F BUY --limit 5 --stop-loss 50`,
`--bracket 3 20` on a BUY @ 5, found live on paper): the spec checked that
each price was finite and positive, never how the prices relate to each other
or to the direction of the trade.

THE OTHER HARM. The same rule applied to an order that CLOSES a position
refuses an exit over legs that are never placed (a closing entry has its legs
dropped). An exit is never refused.

WHAT IS PINNED

  A. ``exit_geometry_errors`` (pure). For ALL sides, entry types and prices:
     accepted implies a stop strictly on the losing side of the entry, a target
     strictly on the winning side, a bracket that is not inverted, a trail
     that can trigger - boundaries included: AT the entry is wrong. And the
     converse, because "unknown is never treated as wrong": a refusal implies
     one of those. A LIMIT entry is judged against its limit (a buy limit
     fills at or below it); a MARKET entry against a quote when there is one.
  B. ``ExecutionSpec.validate`` (pure). Each structural rule, at its boundary,
     and exhaustively over a finite abstraction of the fields.
  C. Where the rule is ENFORCED: at ``propose`` (nothing is stored) and again
     server-side in ``place_expressive_order`` (nothing is sent) for an
     OPENING entry; never for a closing one, at either place.
     An entry opens unless it reduces the position of its OWN instrument: one
     that adds to it (a BUY while long, a SELL while short) opens, at the server
     as at propose.
     Where a MARKET entry is judged against a quote (at propose), every leg it
     has is: both legs of a bracket as the one of a lone stop.
     An entry whose position cannot be read opens too, at the server as at
     propose, whatever the instrument: a currency pair, which the size cap does
     not cover, is refused for a leg that fires on arrival by this rule alone.
     "The quote" is the last trade, else the midpoint of a two-sided quote, else
     nothing - never the previous session's close, nor anything else a snapshot
     carries - and it is the quote of the proposal's own listing.

Until 2026-12-10 section A had eight examples (every ``>=`` could be made
strict, and the SELL inverted-bracket and trailing-amount rules deleted),
five of the structural rules were executed by no test, and nothing in C was
tested at all: the server refusal could be removed, or applied to exits, and
the propose gate disabled or inverted, with the suite green (register gap G46;
S04 'no_geometry' / 'geometry_on_exits' / 'geo_boundaries', S09 P1-P13,
S17-S19).

Until 2026-12 the server judged a MARKET entry's legs against nothing,
although it fetched the price moments later (BUG-44). It judges them against
its own quote now: stated at the end.

When ONE of the server's reads of the position fails and the next one answers,
an order that crosses the position goes out whole as an exit - its opening
half unjudged, its legs dropped, no gate: NEW-WP-06-1, stated beside the
position that cannot be read, as a strict xfail on the cells that fail today.

IBKR's "no value" number (1.797e308) is finite and positive and was accepted as
the price or the trailing distance of an opening entry's leg (BUG-246). Where
an opening entry's legs are judged it is refused, the field named; a closing
entry carrying it is placed as it was: stated at the very end.
"""
import asyncio
import itertools
import math
import sys
import tempfile
from pathlib import Path

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st
from hypothesis import Phase
from ib_async import Forex

from staged_broker import audit, staged_stack
from trader.common.ib_compat import new_ticker
from trader.sdk import MMR
from trader.trading.proposal import ExecutionSpec, exit_geometry_errors

_SETTINGS = settings(max_examples=300, deadline=None)
_PRICES = st.floats(min_value=0.01, max_value=1e6, allow_nan=False, allow_infinity=False)
_SIDES = st.sampled_from(['BUY', 'SELL'])


def _errors(action, order_type='LIMIT', limit=None, exit_type='NONE', target=None, stop=None,
            trail_percent=None, trail_amount=None, reference=None):
    return exit_geometry_errors(action, order_type, limit, exit_type, take_profit_price=target,
                                stop_loss_price=stop, trailing_stop_percent=trail_percent,
                                trailing_stop_amount=trail_amount, reference_price=reference)


# ===========================================================================
# A. The geometry kernel
# ===========================================================================

# ---- the stop --------------------------------------------------------------

@_SETTINGS
@given(side=_SIDES, exit_type=st.sampled_from(['STOP_LOSS', 'BRACKET']), entry=_PRICES, stop=_PRICES,
       limit_entry=st.booleans())
def test_an_accepted_stop_is_strictly_on_the_losing_side_of_the_entry(side, exit_type, entry, stop, limit_entry):
    """Whichever way the entry price is known - the limit of a LIMIT entry, or a quote for a
    MARKET one - a stop at or through it is refused, and one strictly short of it is not
    refused on that account."""
    known = dict(order_type='LIMIT', limit=entry) if limit_entry else dict(order_type='MARKET', reference=entry)
    errors = _errors(side, exit_type=exit_type, stop=stop, **known)
    fires_on_fill = stop >= entry if side == 'BUY' else stop <= entry
    assert bool(errors) == fires_on_fill
    if fires_on_fill:
        assert any('stop_loss_price' in reason for reason in errors)


@_SETTINGS
@given(side=_SIDES, exit_type=st.sampled_from(['STOP_LOSS', 'BRACKET']), entry=_PRICES)
def test_a_stop_exactly_at_the_entry_is_refused_and_one_float_short_of_it_is_not(side, exit_type, entry):
    short_of = math.nextafter(entry, 0.0 if side == 'BUY' else math.inf)
    for known in (dict(order_type='LIMIT', limit=entry), dict(order_type='MARKET', reference=entry)):
        assert _errors(side, exit_type=exit_type, stop=entry, **known)
        if short_of > 0:
            assert not _errors(side, exit_type=exit_type, stop=short_of, **known)


# ---- the take-profit -------------------------------------------------------

@_SETTINGS
@given(side=_SIDES, entry=_PRICES, target=_PRICES, limit_entry=st.booleans())
def test_an_accepted_target_is_strictly_on_the_winning_side_of_the_entry(side, entry, target, limit_entry):
    known = dict(order_type='LIMIT', limit=entry) if limit_entry else dict(order_type='MARKET', reference=entry)
    errors = _errors(side, exit_type='BRACKET', target=target, **known)       # no stop given: only the target is judged
    exits_at_no_profit = target <= entry if side == 'BUY' else target >= entry
    assert bool(errors) == exits_at_no_profit
    if exits_at_no_profit:
        assert any('take_profit_price' in reason for reason in errors)


# ---- the bracket as a whole --------------------------------------------------

@_SETTINGS
@given(side=_SIDES, stop=_PRICES, target=_PRICES)
def test_an_inverted_bracket_is_refused_even_when_no_entry_price_is_known(side, stop, target):
    """A MARKET entry with no quote has no price of its own - but a bracket whose stop is at
    or beyond its target is wrong at every price."""
    errors = _errors(side, order_type='MARKET', exit_type='BRACKET', stop=stop, target=target)
    inverted = stop >= target if side == 'BUY' else stop <= target
    assert bool(errors) == inverted
    if inverted:
        assert any('bracket is inverted' in reason for reason in errors)


@_SETTINGS
@given(side=_SIDES, entry=_PRICES, stop=_PRICES, target=_PRICES, limit_entry=st.booleans())
def test_an_accepted_bracket_straddles_the_entry(side, entry, stop, target, limit_entry):
    known = dict(order_type='LIMIT', limit=entry) if limit_entry else dict(order_type='MARKET', reference=entry)
    errors = _errors(side, exit_type='BRACKET', stop=stop, target=target, **known)
    straddles = stop < entry < target if side == 'BUY' else target < entry < stop
    assert (not errors) == straddles


# ---- trailing stops ----------------------------------------------------------

@_SETTINGS
@given(side=_SIDES, entry=_PRICES, percent=st.floats(min_value=0.01, max_value=1e4, allow_nan=False))
def test_a_trailing_percent_is_accepted_exactly_when_it_is_below_one_hundred(side, entry, percent):
    errors = _errors(side, limit=entry, exit_type='TRAILING_STOP', trail_percent=percent)
    assert bool(errors) == (percent >= 100)
    assert not _errors(side, limit=entry, exit_type='TRAILING_STOP', trail_percent=math.nextafter(100.0, 0.0))
    assert _errors(side, limit=entry, exit_type='TRAILING_STOP', trail_percent=100.0)


@_SETTINGS
@given(entry=_PRICES, amount=_PRICES, limit_entry=st.booleans())
def test_a_trailing_amount_that_puts_a_long_stop_at_or_below_zero_is_refused(entry, amount, limit_entry):
    known = dict(order_type='LIMIT', limit=entry) if limit_entry else dict(order_type='MARKET', reference=entry)
    long_errors = _errors('BUY', exit_type='TRAILING_STOP', trail_amount=amount, **known)
    assert bool(long_errors) == (amount >= entry)
    if long_errors:
        assert any('trailing_stop_amount' in reason for reason in long_errors)
    # a short's trailing stop sits ABOVE the entry: no amount puts it through zero
    assert not _errors('SELL', exit_type='TRAILING_STOP', trail_amount=amount, **known)


# ---- which price the legs are judged against ---------------------------------

@_SETTINGS
@given(side=_SIDES, limit=_PRICES, quote=_PRICES, stop=_PRICES)
def test_a_limit_entry_is_judged_against_its_limit_whatever_the_quote_says(side, limit, quote, stop):
    """A buy limit fills at or BELOW its price, so a stop on the wrong side of the limit is on
    the wrong side of every possible fill - and a quote elsewhere neither rescues nor condemns it."""
    with_quote = _errors(side, order_type='LIMIT', limit=limit, exit_type='STOP_LOSS', stop=stop, reference=quote)
    without = _errors(side, order_type='LIMIT', limit=limit, exit_type='STOP_LOSS', stop=stop)
    assert bool(with_quote) == bool(without)


@_SETTINGS
@given(side=_SIDES, stop=_PRICES, target=_PRICES, percent=st.floats(min_value=0.01, max_value=99.99),
       amount=_PRICES, junk=st.sampled_from([None, 0, -1.0, float('nan'), float('inf'), True, '10']))
def test_unknown_is_never_treated_as_wrong(side, stop, target, percent, amount, junk):
    """No limit, no usable quote: a lone stop, a lone target and a trailing stop cannot be
    judged and are not refused. (Only the bracket's own ordering can be - above.)"""
    unknown = dict(order_type='MARKET', limit=junk, reference=junk)
    assert not _errors(side, exit_type='STOP_LOSS', stop=stop, **unknown)
    assert not _errors(side, exit_type='BRACKET', target=target, **unknown)
    assert not _errors(side, exit_type='BRACKET', stop=stop, **unknown)
    assert not _errors(side, exit_type='TRAILING_STOP', trail_percent=percent, **unknown)
    assert not _errors(side, exit_type='TRAILING_STOP', trail_amount=amount, **unknown)
    # a MARKET entry's stray limit_price is not an entry price either
    assert not _errors(side, order_type='MARKET', limit=0.01 if side == 'BUY' else 1e9,
                       exit_type='STOP_LOSS', stop=stop)


@_SETTINGS
@given(action=st.sampled_from(['BUY', 'SELL', 'HOLD', '', None, ' BUY']),
       exit_type=st.sampled_from(['NONE', '', None]),
       limit=st.one_of(st.none(), _PRICES), stop=st.one_of(st.none(), _PRICES),
       target=st.one_of(st.none(), _PRICES), quote=st.one_of(st.none(), _PRICES))
def test_an_order_with_no_exit_legs_has_nothing_to_refuse(action, exit_type, limit, stop, target, quote):
    assert _errors(action, limit=limit, exit_type=exit_type, stop=stop, target=target, trail_percent=500.0,
                   trail_amount=1e9, reference=quote) == []


@pytest.mark.parametrize('action', ['HOLD', '', None, ' BUY', 'BUYSELL'])
def test_a_side_that_is_not_buy_or_sell_is_not_judged_here(action):
    """The side is refused elsewhere (structurally, before any broker interaction); this
    function answers only about legs, and has no direction to judge them in."""
    assert _errors(action, limit=10.0, exit_type='BRACKET', stop=50.0, target=1.0) == []


def test_the_side_is_read_case_insensitively():
    assert _errors('buy', limit=10.0, exit_type='STOP_LOSS', stop=50.0)
    assert _errors('Sell', limit=10.0, exit_type='STOP_LOSS', stop=5.0)


# ---- the pinned counterexamples ------------------------------------------------

@pytest.mark.parametrize('label, arguments', [
    ('the 2026-11-14 defect: BUY @ 5 with a stop at 50',
     dict(action='BUY', limit=5.0, exit_type='STOP_LOSS', stop=50.0)),
    ('the 2026-11-14 defect: --bracket 3 20 on a BUY @ 5 (target 3 is below the entry)',
     dict(action='BUY', limit=5.0, exit_type='BRACKET', target=3.0, stop=20.0)),
    ('P1 BUY stop exactly AT the entry', dict(action='BUY', limit=10.0, exit_type='STOP_LOSS', stop=10.0)),
    ('P2 SELL stop exactly AT the entry', dict(action='SELL', limit=10.0, exit_type='STOP_LOSS', stop=10.0)),
    ('P3 BUY target exactly AT the entry',
     dict(action='BUY', limit=10.0, exit_type='BRACKET', target=10.0, stop=5.0)),
    ('P4 SELL target exactly AT the entry',
     dict(action='SELL', limit=10.0, exit_type='BRACKET', target=10.0, stop=15.0)),
    ('P5 a trail of exactly 100%', dict(action='BUY', limit=10.0, exit_type='TRAILING_STOP', trail_percent=100)),
    ('P6 a trailing amount equal to the entry',
     dict(action='BUY', limit=10.0, exit_type='TRAILING_STOP', trail_amount=10.0)),
    ('BUY bracket with stop == target and no entry price',
     dict(action='BUY', order_type='MARKET', exit_type='BRACKET', target=9.0, stop=9.0)),
    ('SELL bracket with stop == target and no entry price',
     dict(action='SELL', order_type='MARKET', exit_type='BRACKET', target=9.0, stop=9.0)),
    ('SELL inverted bracket and no entry price (target above the stop)',
     dict(action='SELL', order_type='MARKET', exit_type='BRACKET', target=12.0, stop=8.0)),
    ('a MARKET entry judged against the quote',
     dict(action='BUY', order_type='MARKET', exit_type='STOP_LOSS', stop=150.0, reference=100.0)),
], ids=lambda value: value if isinstance(value, str) else '')
def test_each_of_these_is_refused(label, arguments):
    assert _errors(**arguments), label


@pytest.mark.parametrize('arguments', [
    dict(action='BUY', limit=10.0, exit_type='BRACKET', target=12.5, stop=8.25),
    dict(action='SELL', limit=10.0, exit_type='BRACKET', target=7.5, stop=11.75),
    dict(action='BUY', order_type='MARKET', exit_type='BRACKET', target=12.5, stop=8.25, reference=10.0),
    dict(action='BUY', limit=10.0, exit_type='TRAILING_STOP', trail_amount=9.99),
    dict(action='SELL', limit=10.0, exit_type='TRAILING_STOP', trail_amount=500.0),
    dict(action='BUY', limit=10.0, exit_type='TRAILING_STOP', trail_percent=99.9),
])
def test_each_of_these_is_accepted(arguments):
    assert _errors(**arguments) == []


# ---- every combination of a small lattice --------------------------------------

_LATTICE = [None, 8.0, 10.0, 12.0]


def _wrong_legs(action, order_type, limit, exit_type, target, stop, trail_percent, trail_amount, reference):
    """The spec's own statement of which legs are wrong, over the lattice (plain numbers only)."""
    side = (action or '').upper()
    if side not in ('BUY', 'SELL') or exit_type in (None, '', 'NONE'):
        return set()
    long_entry = side == 'BUY'
    entry = limit if (order_type == 'LIMIT' and limit is not None) else reference
    wrong = set()
    if exit_type in ('BRACKET', 'STOP_LOSS') and stop is not None and entry is not None:
        if (stop >= entry) if long_entry else (stop <= entry):
            wrong.add('stop')
    if exit_type == 'BRACKET' and target is not None and entry is not None:
        if (target <= entry) if long_entry else (target >= entry):
            wrong.add('target')
    if exit_type == 'BRACKET' and stop is not None and target is not None:
        if (stop >= target) if long_entry else (stop <= target):
            wrong.add('inverted')
    if exit_type == 'TRAILING_STOP':
        if trail_percent is not None and trail_percent >= 100:
            wrong.add('trail percent')
        if long_entry and entry is not None and trail_amount is not None and trail_amount >= entry:
            wrong.add('trail amount')
    return wrong


def _lattice_cases():
    for action, order_type in itertools.product(['BUY', 'SELL', 'sell', 'HOLD'], ['MARKET', 'LIMIT']):
        # legs priced against the entry. The trailing fields are decoys: they must be ignored.
        for exit_type in ('BRACKET', 'STOP_LOSS', 'NONE', ''):
            for limit, reference, stop, target in itertools.product(_LATTICE, repeat=4):
                yield action, order_type, limit, exit_type, target, stop, 150.0, 12.0, reference
        # trailing stops. Here the stop and the target are the decoys.
        for limit, reference, percent, amount in itertools.product(
                _LATTICE, _LATTICE, [None, 50.0, 100.0, 150.0], _LATTICE):
            yield action, order_type, limit, 'TRAILING_STOP', 12.0, 8.0, percent, amount, reference


def test_every_ordering_of_the_prices_agrees_with_the_rule_as_written():
    """The kernel only ever asks which of two prices is the larger. Three levels and "not
    given", assigned in every way to the limit, the quote, the stop and the target, are
    therefore EVERY case there is: each weak ordering of the entry, the stop and the target
    (ties included), with each of them present or absent, for every side, spelling, entry
    type and exit type - 10,240 calls. Accepted exactly when no leg is on the wrong side."""
    checked = refused = 0
    for case in _lattice_cases():
        action, order_type, limit, exit_type, target, stop, trail_percent, trail_amount, reference = case
        errors = exit_geometry_errors(
            action, order_type, limit, exit_type, take_profit_price=target, stop_loss_price=stop,
            trailing_stop_percent=trail_percent, trailing_stop_amount=trail_amount, reference_price=reference)
        wrong = _wrong_legs(*case)
        assert bool(errors) == bool(wrong), (case, errors, wrong)
        if wrong & {'stop'}:
            assert any('stop_loss_price' in reason for reason in errors), (case, errors)
        if wrong & {'target'}:
            assert any('take_profit_price' in reason for reason in errors), (case, errors)
        checked += 1
        refused += bool(errors)
    assert checked == 4 * 2 * (4 * 4 ** 4 + 4 * 4 * 4 * 4) and 0 < refused < checked


# ===========================================================================
# B. ExecutionSpec.validate: the structural rules
# ===========================================================================

ORDER_TYPES = ('MARKET', 'LIMIT')
EXIT_TYPES = ('NONE', 'BRACKET', 'STOP_LOSS', 'TRAILING_STOP')
TIFS = ('DAY', 'GTC', 'IOC', 'FOK', 'GTD', 'OPG')
PRICE_FIELDS = ('limit_price', 'take_profit_price', 'stop_loss_price', 'trailing_stop_percent',
                'trailing_stop_amount')
NOT_A_PRICE = (0, 0.0, -1, -0.01, float('nan'), float('inf'), float('-inf'), True, False, '10', [10.0])

VALID = {
    'a market order': ExecutionSpec(),
    'a limit order': ExecutionSpec(order_type='LIMIT', limit_price=10.0),
    'a bracket': ExecutionSpec(order_type='LIMIT', limit_price=10.0, exit_type='BRACKET',
                               take_profit_price=12.5, stop_loss_price=8.25),
    'a market bracket': ExecutionSpec(exit_type='BRACKET', take_profit_price=12.5, stop_loss_price=8.25),
    'a stop-loss': ExecutionSpec(exit_type='STOP_LOSS', stop_loss_price=8.25),
    'a trailing percent': ExecutionSpec(order_type='LIMIT', limit_price=10.0, exit_type='TRAILING_STOP',
                                        trailing_stop_percent=5.5),
    'a trailing amount': ExecutionSpec(order_type='LIMIT', limit_price=10.0, exit_type='TRAILING_STOP',
                                       trailing_stop_amount=0.75),
    'good till a date': ExecutionSpec(order_type='LIMIT', limit_price=10.0, tif='GTD',
                                      good_till_date='20261218 16:00:00 US/Eastern'),
}


@pytest.mark.parametrize('label', list(VALID))
def test_each_documented_shape_is_valid(label):
    assert VALID[label].validate() == []


@pytest.mark.parametrize('tif', TIFS)
def test_every_documented_time_in_force_is_accepted(tif):
    spec = ExecutionSpec(tif=tif, good_till_date='20261218 16:00:00 US/Eastern' if tif == 'GTD' else None)
    assert spec.validate() == []


def _one_reason_naming(errors, word):
    return len(errors) == 1 and word in errors[0]


@pytest.mark.parametrize('label, change, names', [
    ('P7 an unknown time in force', dict(tif='WHENEVER'), 'time in force'),
    ('P7 a lowercase time in force', dict(tif='gtc'), 'time in force'),
    ('P7 an empty time in force', dict(tif=''), 'time in force'),
    ('P10 GTD without a date', dict(tif='GTD'), 'good_till_date'),
    ('P10 GTD with an empty date', dict(tif='GTD', good_till_date=''), 'good_till_date'),
    ('P11 an unknown order type', dict(order_type='STOP'), 'order_type'),
    ('P11 a lowercase order type', dict(order_type='market'), 'order_type'),
    ('P12 an unknown exit type', dict(exit_type='OCO'), 'exit_type'),
    ('P13 outside_rth that is not a boolean', dict(outside_rth='yes'), 'outside_rth'),
    ('P13 outside_rth that is 1', dict(outside_rth=1), 'outside_rth'),
    ('allow_overnight that is not a boolean', dict(allow_overnight='true'), 'allow_overnight'),
    ('P16 LIMIT without a price', dict(order_type='LIMIT'), 'limit_price'),
    ('BRACKET without a stop', dict(exit_type='BRACKET', take_profit_price=12.5), 'stop_loss_price'),
    ('BRACKET without a target', dict(exit_type='BRACKET', stop_loss_price=8.25), 'take_profit_price'),
    ('STOP_LOSS without a stop', dict(exit_type='STOP_LOSS'), 'stop_loss_price'),
    ('TRAILING_STOP without a distance',
     dict(order_type='LIMIT', limit_price=10.0, exit_type='TRAILING_STOP'), 'trailing_stop_percent'),
    ('TRAILING_STOP on a MARKET parent',
     dict(exit_type='TRAILING_STOP', trailing_stop_percent=5.5), 'MARKET'),
    ('P9 both trailing distances',
     dict(order_type='LIMIT', limit_price=10.0, exit_type='TRAILING_STOP', trailing_stop_percent=5.5,
          trailing_stop_amount=0.75), 'one trailing'),
], ids=lambda value: value if isinstance(value, str) and ' ' in value else '')
def test_each_structural_rule_refuses_alone(label, change, names):
    """One thing wrong with an otherwise valid spec: exactly one reason, naming the field."""
    errors = ExecutionSpec(**change).validate()
    assert _one_reason_naming(errors, names), (label, errors)


@pytest.mark.parametrize('field', PRICE_FIELDS)
@pytest.mark.parametrize('value', NOT_A_PRICE, ids=repr)
def test_every_price_field_must_be_a_finite_positive_number_when_given(field, value):
    """P8. NaN compares false with everything, True is an int, '10' is a string: each of
    them would reach the broker as a price."""
    base = dict(order_type='LIMIT', limit_price=10.0)
    errors = ExecutionSpec(**{**base, field: value}).validate()
    assert any(field in reason and 'finite and positive' in reason for reason in errors), (field, value, errors)
    # and no geometry is computed on a spec that is not even structurally valid
    assert ExecutionSpec(**{**base, field: value}).validate(action='BUY') == errors


WHOLE_NUMBERS = {
    'a limit order': dict(order_type='LIMIT', limit_price=10),
    'a bracket': dict(order_type='LIMIT', limit_price=10, exit_type='BRACKET', take_profit_price=13,
                      stop_loss_price=8),
    'a market stop-loss': dict(exit_type='STOP_LOSS', stop_loss_price=8),
    'a trailing percent': dict(order_type='LIMIT', limit_price=10, exit_type='TRAILING_STOP',
                               trailing_stop_percent=5),
    'a trailing amount': dict(order_type='LIMIT', limit_price=10, exit_type='TRAILING_STOP',
                              trailing_stop_amount=1),
}


@pytest.mark.parametrize('label', list(WHOLE_NUMBERS))
def test_a_whole_number_is_a_price(label):
    """A price written without a decimal point reaches the spec as an int (JSON, msgpack, a
    manifest). It is as much a price as 10.0: the spec is valid, and its legs are judged
    exactly as the same spec in floats is - refusing it would refuse a correct order, and
    not judging it would let a stop through on the wrong side."""
    fields = WHOLE_NUMBERS[label]
    in_floats = {name: float(value) if isinstance(value, int) else value for name, value in fields.items()}
    assert ExecutionSpec(**fields).validate() == []
    for side in ('BUY', 'SELL'):
        assert ExecutionSpec(**fields).validate(action=side, reference_price=10) == \
            ExecutionSpec(**in_floats).validate(action=side, reference_price=10.0)
    # every one of these is on the right side for a BUY at 10 and on the wrong side for a SELL
    # (the trailing distances excepted: they are fine either way)
    assert ExecutionSpec(**fields).validate(action='BUY', reference_price=10) == []
    refused_for_a_sell = bool(ExecutionSpec(**fields).validate(action='SELL', reference_price=10))
    assert refused_for_a_sell == ('stop_loss_price' in fields)


def _structural_faults(order_type, exit_type, tif, date, outside_rth, allow_overnight, prices):
    """The spec's own count of the rules a combination breaks (one reason per broken rule)."""
    limit, target, stop, percent, amount = prices
    faults = 0
    faults += order_type not in ORDER_TYPES
    faults += exit_type not in EXIT_TYPES
    faults += tif not in TIFS
    faults += tif == 'GTD' and not date
    faults += not isinstance(outside_rth, bool)
    faults += not isinstance(allow_overnight, bool)
    faults += sum(1 for value in prices if value == 'bad')
    faults += percent is not None and amount is not None
    faults += order_type == 'LIMIT' and limit is None
    if exit_type == 'BRACKET':
        faults += target is None
        faults += stop is None
    faults += exit_type == 'STOP_LOSS' and stop is None
    if exit_type == 'TRAILING_STOP':
        faults += percent is None and amount is None
        faults += order_type == 'MARKET'
    return faults


def test_every_combination_of_field_classes_breaks_exactly_the_rules_it_breaks():
    """Exhaustive over a finite abstraction: each enumerated field takes every valid value
    class and an invalid one; each price is absent, a valid number or not a number. 87,480
    specs; a spec is valid exactly when it breaks no rule, and it gives one reason per rule."""
    price_values = {None: None, 'ok': 10.0, 'bad': float('nan')}
    checked = valid = 0
    for order_type, exit_type, tif, date, outside_rth, allow_overnight in itertools.product(
            ('MARKET', 'LIMIT', 'STOP'), EXIT_TYPES + ('OCO',), ('DAY', 'GTD', 'WHENEVER'),
            (None, '20261218 16:00:00 US/Eastern'), (True, 'yes'), (False, 0)):
        for prices in itertools.product((None, 'ok', 'bad'), repeat=5):
            spec = ExecutionSpec(
                order_type=order_type, exit_type=exit_type, tif=tif, good_till_date=date,
                outside_rth=outside_rth, allow_overnight=allow_overnight,
                **{field: price_values[value] for field, value in zip(PRICE_FIELDS, prices)})
            errors = spec.validate()
            faults = _structural_faults(order_type, exit_type, tif, date, outside_rth, allow_overnight, prices)
            assert len(errors) == faults, (spec, errors)
            checked += 1
            valid += not errors
    assert checked == 3 * 5 * 3 * 2 * 2 * 2 * 3 ** 5 and 0 < valid < checked


@_SETTINGS
@given(action=st.sampled_from(['BUY', 'SELL', 'HOLD', None]), quote=st.one_of(st.none(), _PRICES),
       limit=st.one_of(st.none(), _PRICES), stop=st.one_of(st.none(), _PRICES),
       target=st.one_of(st.none(), _PRICES),
       exit_type=st.sampled_from(EXIT_TYPES), order_type=st.sampled_from(ORDER_TYPES))
def test_with_a_side_the_legs_are_judged_and_only_on_a_structurally_valid_spec(
        action, quote, limit, stop, target, exit_type, order_type):
    spec = ExecutionSpec(order_type=order_type, limit_price=limit, exit_type=exit_type,
                         take_profit_price=target, stop_loss_price=stop)
    structural = spec.validate()
    judged = spec.validate(action=action, reference_price=quote)
    if structural or action is None:
        assert judged == structural
    else:
        assert judged == exit_geometry_errors(
            action, order_type, limit, exit_type, take_profit_price=target, stop_loss_price=stop,
            trailing_stop_percent=None, trailing_stop_amount=None, reference_price=quote)


# ===========================================================================
# C. Where the rule is enforced
# ===========================================================================

OWNER = 'orb_audit'


class _Sdk:
    """A real ``MMR`` with a real proposal store, whose RPC answers the one question ``propose``
    asks about the book (the positions of the stack next to it) and whose quote is fixed."""

    def __init__(self, stack, directory, quote):
        outer = self

        class Rpc:
            is_setup = True

            def rpc(self, return_type=None):
                class Calls:
                    def get_positions(self):
                        return stack.trader.get_positions()

                    def __getattr__(self, name):
                        raise ConnectionError(f'{name} is not part of this test')
                return Calls()

        mmr = MMR.__new__(MMR)
        mmr._client = Rpc()
        mmr._position_map, mmr._contract_map = {}, {}
        mmr._container = type('Container', (), {
            'config_file': str(directory / 'trader.yaml'),
            'config': staticmethod(lambda: {'duckdb_path': str(directory / 'proposals.duckdb')})})()
        mmr.snapshot = lambda symbol, **kwargs: dict(outer.quote)
        self.mmr, self.quote = mmr, quote

    def propose(self, action, spec, quantity=37):
        return self.mmr.propose('AUDIT', action, quantity=quantity, execution=ExecutionSpec.from_dict(dict(spec)),
                                metadata={'con_id': audit().conId, 'strategy': OWNER})

    def stored(self):
        return self.mmr._proposal_store().query(limit=100)


@st.composite
def _wrong_side_limit_spec(draw):
    """(side, spec) for a LIMIT entry with at least one leg at or through the entry."""
    side = draw(_SIDES)
    long_entry = side == 'BUY'
    limit = draw(st.integers(min_value=500, max_value=2000)) / 100.0
    off = draw(st.integers(min_value=0, max_value=400)) / 100.0          # 0 = exactly AT the entry
    far = draw(st.integers(min_value=1, max_value=400)) / 100.0
    wrong_stop = limit + off if long_entry else max(0.01, limit - off)
    wrong_target = max(0.01, limit - off) if long_entry else limit + off
    good_stop = max(0.01, limit - far) if long_entry else limit + far
    good_target = limit + far if long_entry else max(0.01, limit - far)
    kind = draw(st.sampled_from(['stop', 'bracket stop', 'bracket target', 'trail percent', 'trail amount']))
    spec = {'order_type': 'LIMIT', 'limit_price': limit}
    if kind == 'stop':
        spec.update(exit_type='STOP_LOSS', stop_loss_price=wrong_stop)
    elif kind == 'bracket stop':
        spec.update(exit_type='BRACKET', stop_loss_price=wrong_stop, take_profit_price=good_target)
    elif kind == 'bracket target':
        spec.update(exit_type='BRACKET', stop_loss_price=good_stop, take_profit_price=wrong_target)
    elif kind == 'trail percent':
        spec.update(exit_type='TRAILING_STOP', trailing_stop_percent=100.0 + off)
    else:
        side = 'BUY'                                                        # the amount rule is the long's
        spec.update(exit_type='TRAILING_STOP', trailing_stop_amount=limit + off)
    return side, spec


async def _place(directory, held, side, quantity, spec):
    stack = staged_stack(directory, held=held, gate=True)
    try:
        result = await stack.api.place_expressive_order(
            audit(), side, quantity, dict(spec), algo_name=OWNER, client_intent_id='geometry')
        return result, stack.broker, stack.journal('geometry')
    finally:
        stack.close()


_SERVER = settings(max_examples=80, deadline=None,
                   suppress_health_check=[HealthCheck.too_slow, HealthCheck.function_scoped_fixture])


@_SERVER
@given(request=_wrong_side_limit_spec(), quantity=st.integers(min_value=1, max_value=200))
def test_the_server_sends_nothing_for_an_opening_entry_whose_leg_fires_on_arrival(request, quantity):
    side, spec = request
    with tempfile.TemporaryDirectory() as directory:
        result, broker, row = asyncio.run(_place(Path(directory), 0, side, quantity, spec))
    assert not result.is_success() and 'Invalid execution spec' in str(result.error)
    assert broker.sent == []
    assert row['status'] == 'REJECTED' and row['orders'] == [] and result.not_submitted is True


@_SERVER
@given(request=_wrong_side_limit_spec(), held=st.integers(min_value=1, max_value=500),
       part=st.integers(min_value=1, max_value=100))
def test_the_server_never_refuses_a_closing_entry_for_its_legs(request, held, part):
    """The same specs, on an entry that reduces the live position: placed, as ONE order -
    the legs are dropped, so there is nothing on the wrong side of anything."""
    side, spec = request
    signed = held if side == 'SELL' else -held
    quantity = max(1, held * part // 100)
    with tempfile.TemporaryDirectory() as directory:
        result, broker, row = asyncio.run(_place(Path(directory), signed, side, quantity, spec))
    assert result.is_success(), result.error
    (only,) = broker.sent
    assert (only.action, only.quantity, only.parent_id, only.order_type) == (side, float(quantity), 0, 'LMT')
    assert row['status'] == 'SUBMITTED'


@pytest.mark.asyncio
async def test_the_refusal_names_the_leg_and_a_corrected_spec_is_placed(tmp_path):
    stack = staged_stack(tmp_path, gate=True)
    try:
        wrong = await stack.api.place_expressive_order(
            audit(), 'BUY', 37, {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'STOP_LOSS',
                                 'stop_loss_price': 50.0}, algo_name=OWNER)
        assert not wrong.is_success()
        assert 'stop_loss_price 50' in wrong.error and 'limit entry 10' in wrong.error
        assert stack.broker.sent == []
        right = await stack.api.place_expressive_order(
            audit(), 'BUY', 37, {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'STOP_LOSS',
                                 'stop_loss_price': 8.25}, algo_name=OWNER)
        assert right.is_success(), right.error
        assert [(s.order_type, s.aux_price) for s in stack.broker.sent] == [('LMT', None), ('STP', 8.25)]
    finally:
        stack.close()


# ---- a MARKET entry at the server: what needs no price to be wrong -------------------
#
# A bracket whose stop is at or beyond its target is wrong at every price, so the server
# can refuse it without a quote - and does. This is NOT BUG-44 (the legs of a MARKET entry
# judged against the market, at the end of this file): it holds today, and every test of
# the server above this line draws LIMIT entries only, so the server could stop judging
# MARKET entries altogether with the suite green (review of 2026-12-10, seed
# 'server_geometry_only_for_limit_entries').

@st.composite
def _inverted_market_bracket(draw):
    """(side, spec) for a MARKET entry whose bracket has its stop at or beyond its target."""
    side = draw(_SIDES)
    target = draw(st.integers(min_value=500, max_value=2000)) / 100.0
    off = draw(st.integers(min_value=0, max_value=400)) / 100.0          # 0 = the stop exactly AT the target
    stop = target + off if side == 'BUY' else max(0.01, target - off)
    return side, {'order_type': 'MARKET', 'exit_type': 'BRACKET', 'take_profit_price': target,
                  'stop_loss_price': stop}


@_SERVER
@given(request=_inverted_market_bracket(), quantity=st.integers(min_value=1, max_value=200))
def test_the_server_sends_nothing_for_an_opening_market_entry_whose_bracket_is_inverted(request, quantity):
    side, spec = request
    with tempfile.TemporaryDirectory() as directory:
        result, broker, row = asyncio.run(_place(Path(directory), 0, side, quantity, spec))
    assert not result.is_success()
    assert broker.sent == []
    assert row['status'] == 'REJECTED' and row['orders'] == [] and result.not_submitted is True


@_SERVER
@given(request=_inverted_market_bracket(), held=st.integers(min_value=1, max_value=500),
       part=st.integers(min_value=1, max_value=100))
def test_the_server_never_refuses_a_closing_market_entry_for_its_bracket(request, held, part):
    """The same brackets on a MARKET order that reduces the live position: ONE order goes
    out, with no legs - there is nothing left to be inverted."""
    side, spec = request
    signed = held if side == 'SELL' else -held
    quantity = max(1, held * part // 100)
    with tempfile.TemporaryDirectory() as directory:
        result, broker, row = asyncio.run(_place(Path(directory), signed, side, quantity, spec))
    assert result.is_success(), result.error
    (only,) = broker.sent
    assert (only.action, only.quantity, only.parent_id, only.order_type) == (side, float(quantity), 0, 'MKT')
    assert row['status'] == 'SUBMITTED'


_BRACKET_ON_A_MARKET_ENTRY = {'order_type': 'MARKET', 'exit_type': 'BRACKET'}


@pytest.mark.asyncio
@pytest.mark.parametrize('side, target, stop', [
    ('BUY', 8.0, 12.0), ('BUY', 9.0, 9.0), ('SELL', 12.0, 8.0), ('SELL', 11.0, 11.0),
], ids=['buy-stop-above-its-target', 'buy-stop-at-its-target', 'sell-stop-below-its-target',
        'sell-stop-at-its-target'])
async def test_an_inverted_bracket_on_a_market_entry_is_refused_and_the_same_bracket_the_right_way_round_is_placed(
        tmp_path, side, target, stop):
    """The pinned cases, with their control: the refusal is about the ORDER of the two
    prices, not about brackets on MARKET entries. The other instrument holds a position this
    side would close - read for the wrong instrument, the entry would pass for an exit."""
    stack = staged_stack(tmp_path, gate=True, other_held=-50 if side == 'BUY' else 50)
    broker = stack.broker
    try:
        wrong = await stack.api.place_expressive_order(
            audit(), side, 37, {**_BRACKET_ON_A_MARKET_ENTRY, 'take_profit_price': target, 'stop_loss_price': stop},
            algo_name=OWNER, client_intent_id='inverted')
        assert not wrong.is_success()
        assert broker.sent == []
        row = stack.journal('inverted')
        assert row['status'] == 'REJECTED' and row['orders'] == [] and wrong.not_submitted is True

        # around the market (9.98 / 10.00 / 10.02), each on its own side
        low, high = 8.25, 12.5
        right = await stack.api.place_expressive_order(
            audit(), side, 37, {**_BRACKET_ON_A_MARKET_ENTRY,
                                'take_profit_price': high if side == 'BUY' else low,
                                'stop_loss_price': low if side == 'BUY' else high},
            algo_name=OWNER, client_intent_id='upright')
        assert right.is_success(), right.error
        assert [(s.order_type, s.action) for s in broker.sent] == [
            ('MKT', side), ('LMT', 'SELL' if side == 'BUY' else 'BUY'), ('STP', 'SELL' if side == 'BUY' else 'BUY')]
        assert [s.order_id for s in broker.working()] == [s.order_id for s in broker.sent]
    finally:
        stack.close()


# ---- an order that crosses the position ------------------------------------------------

_FIRES_ON_ARRIVAL_ACROSS_THE_POSITION = [
    # (id, position, side, a spec whose leg is on the wrong side for an OPENING entry on that side)
    ('sell-limit-stop-below-the-entry', 100, 'SELL',
     {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 5.0}),
    ('buy-limit-stop-above-the-entry', -100, 'BUY',
     {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 50.0}),
    ('sell-market-bracket-inverted', 100, 'SELL',
     {'order_type': 'MARKET', 'exit_type': 'BRACKET', 'take_profit_price': 12.0, 'stop_loss_price': 8.0}),
    ('buy-market-bracket-inverted', -100, 'BUY',
     {'order_type': 'MARKET', 'exit_type': 'BRACKET', 'take_profit_price': 8.0, 'stop_loss_price': 12.0}),
]


@pytest.mark.asyncio
@pytest.mark.parametrize('held, side, spec', [case[1:] for case in _FIRES_ON_ARRIVAL_ACROSS_THE_POSITION],
                         ids=[case[0] for case in _FIRES_ON_ARRIVAL_ACROSS_THE_POSITION])
async def test_an_order_that_crosses_the_position_closes_it_and_opens_nothing_with_a_leg_that_fires(
        tmp_path, held, side, spec):
    """SELL 137 with 100 held is two things. The 100 that close the long are an exit: they
    go out - one order, no legs - whatever the spec's legs say. The 37 that would open a
    short are an opening entry, and with a stop that fires the moment it fills nothing of
    them is sent: no entry, no leg. Both rules of this file in one order. (An opening half
    that skipped the judgement because the order as a whole "reduces" passed every test.)"""
    stack = staged_stack(tmp_path, held=held, gate=True)
    broker = stack.broker
    try:
        result = await stack.api.place_expressive_order(
            audit(), side, 137, dict(spec), algo_name=OWNER, client_intent_id='crossing')
        assert not result.is_success()
        (reduction,) = broker.sent
        assert (reduction.action, reduction.quantity, reduction.parent_id, reduction.transmit) == (side, 100.0, 0, True)
        assert reduction.order_type == ('MKT' if spec['order_type'] == 'MARKET' else 'LMT')
        assert broker.working() == [reduction] and broker.staged() == [] and broker.cancels == []
        # The failure does not read as "nothing was sent": an order IS at the broker, and the
        # journal holds exactly that one.
        row = stack.journal('crossing')
        assert [order['orderId'] for order in row['orders']] == [reduction.order_id]
        assert row['status'] != 'REJECTED' and result.not_submitted is not True
    finally:
        stack.close()


# ---- the structural rules, at the server ---------------------------------------------

_LIMIT_AT_10 = {'order_type': 'LIMIT', 'limit_price': 10.0}

# One thing wrong with the ENTRY itself: as wrong on an order that closes a position as on
# one that opens it.
ENTRY_NOT_WELL_FORMED = [
    ('an unknown time in force', {**_LIMIT_AT_10, 'tif': 'WHENEVER'}),
    ('a lowercase time in force', {**_LIMIT_AT_10, 'tif': 'gtc'}),
    ('GTD without a date', {**_LIMIT_AT_10, 'tif': 'GTD'}),
    ('an unknown order type', {**_LIMIT_AT_10, 'order_type': 'STOP'}),
    ('LIMIT without a price', {'order_type': 'LIMIT'}),
    ('a limit price that is True', {**_LIMIT_AT_10, 'limit_price': True}),
    ('a limit price that is a string', {**_LIMIT_AT_10, 'limit_price': '10'}),
    ('a NaN limit price', {**_LIMIT_AT_10, 'limit_price': float('nan')}),
    ('outside_rth that is not a boolean', {**_LIMIT_AT_10, 'outside_rth': 'yes'}),
    ('a field the spec does not have', {'order_type': 'MARKET', 'stop_loss': 8.25}),
    ('a spec that is not a mapping', 'MARKET'),
    ('no spec at all', None),
]
# One thing wrong with the LEGS, on an entry that opens. (A closing entry has its legs
# dropped; whether it may be refused over what they say is finding A F5 in appendix G of the
# register and is not stated here either way.)
LEGS_NOT_WELL_FORMED = [
    ('an unknown exit type', {**_LIMIT_AT_10, 'exit_type': 'OCO'}),
    ('BRACKET without a stop', {**_LIMIT_AT_10, 'exit_type': 'BRACKET', 'take_profit_price': 12.5}),
    ('BRACKET without a target', {**_LIMIT_AT_10, 'exit_type': 'BRACKET', 'stop_loss_price': 8.25}),
    ('STOP_LOSS without a stop', {**_LIMIT_AT_10, 'exit_type': 'STOP_LOSS'}),
    ('a NaN stop', {**_LIMIT_AT_10, 'exit_type': 'STOP_LOSS', 'stop_loss_price': float('nan')}),
    ('TRAILING_STOP without a distance', {**_LIMIT_AT_10, 'exit_type': 'TRAILING_STOP'}),
    ('both trailing distances', {**_LIMIT_AT_10, 'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': 5.5,
                                 'trailing_stop_amount': 0.75}),
    ('a trailing stop on a MARKET parent',
     {'order_type': 'MARKET', 'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': 5.5}),
]


def _not_well_formed_at_the_server():
    for label, spec in ENTRY_NOT_WELL_FORMED:
        for held, side, what in ((0, 'BUY', 'an open'), (100, 'SELL', 'a close'), (-100, 'BUY', 'a cover')):
            yield pytest.param(held, side, spec, id=f'{what} with {label}')
    for label, spec in LEGS_NOT_WELL_FORMED:
        for side, what in (('BUY', 'an open'), ('SELL', 'a short')):
            yield pytest.param(0, side, spec, id=f'{what} with {label}')


@pytest.mark.asyncio
@pytest.mark.parametrize('held, side, spec', list(_not_well_formed_at_the_server()))
async def test_the_server_sends_nothing_and_cancels_nothing_for_a_spec_that_is_not_well_formed(
        tmp_path, held, side, spec):
    """Nothing that is not a well-formed order reaches the broker, and nothing is cancelled to
    make room for it. A time in force the broker does not know, a price that is not a number,
    a field nobody defined (`stop_loss` for `stop_loss_price`: the entry would go out with no
    stop at all, its caller believing it has one) - the request is refused whole, when it
    closes a position as when it opens one. A position that is held keeps the stop it has."""
    stack = staged_stack(tmp_path, held=held, gate=True)
    broker = stack.broker
    try:
        if held:
            stop = await stack.api.place_standalone_order(
                audit(), 'SELL' if held > 0 else 'BUY', abs(held), 'STP',
                aux_price=8.25 if held > 0 else 11.75, order_ref=OWNER)
            assert stop.is_success(), stop.error
        before = [s.order_id for s in broker.working()]

        result = await stack.api.place_expressive_order(
            audit(), side, 37, spec, algo_name=OWNER, client_intent_id='malformed')

        assert not result.is_success()
        assert [s.order_id for s in broker.sent] == before and broker.cancels == []
        assert [s.order_id for s in broker.working()] == before
        row = stack.journal('malformed')
        assert row['status'] == 'REJECTED' and row['orders'] == [] and result.not_submitted is True
    finally:
        stack.close()


# ---- an entry that ADDS to a held position, at the server ------------------------------
#
# A BUY while long and a SELL while short open exposure like any other BUY or SELL: they
# are OPENING entries, and their legs fire on arrival exactly as they would from flat. Every
# server test above starts from a flat instrument, closes a position or crosses it - so the
# server could skip the judgement whenever the instrument was already held on the entry's
# own side (`[] if held * sign > 0 else spec.validate(action=...)`) with the suite green
# (review of 2026-12-12). The same hole was closed at propose in round 2
# ('buy-that-adds-to-a-long' ...); a raw RPC caller reaches the server without propose.

# kind of leg -> side -> (a spec with a leg that fires on arrival, the same entry with its
# legs the right way round). AUDIT is quoted 9.98 / 10.02, last 10.00.
_FIRES_AND_PROTECTS = {
    'limit-stop': {
        'BUY': ({**_LIMIT_AT_10, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 50.0},
                {**_LIMIT_AT_10, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 8.25}),
        'SELL': ({**_LIMIT_AT_10, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 5.0},
                 {**_LIMIT_AT_10, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 11.75})},
    'limit-bracket-target': {
        'BUY': ({**_LIMIT_AT_10, 'exit_type': 'BRACKET', 'take_profit_price': 9.5, 'stop_loss_price': 8.25},
                {**_LIMIT_AT_10, 'exit_type': 'BRACKET', 'take_profit_price': 12.5, 'stop_loss_price': 8.25}),
        'SELL': ({**_LIMIT_AT_10, 'exit_type': 'BRACKET', 'take_profit_price': 10.5, 'stop_loss_price': 11.75},
                 {**_LIMIT_AT_10, 'exit_type': 'BRACKET', 'take_profit_price': 7.5, 'stop_loss_price': 11.75})},
    'market-bracket-inverted': {
        'BUY': ({**_BRACKET_ON_A_MARKET_ENTRY, 'take_profit_price': 8.0, 'stop_loss_price': 12.0},
                {**_BRACKET_ON_A_MARKET_ENTRY, 'take_profit_price': 12.5, 'stop_loss_price': 8.25}),
        'SELL': ({**_BRACKET_ON_A_MARKET_ENTRY, 'take_profit_price': 12.0, 'stop_loss_price': 8.0},
                 {**_BRACKET_ON_A_MARKET_ENTRY, 'take_profit_price': 7.5, 'stop_loss_price': 11.75})},
    'trailing-percent': {
        'BUY': ({**_LIMIT_AT_10, 'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': 100.0},
                {**_LIMIT_AT_10, 'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': 5.5}),
        'SELL': ({**_LIMIT_AT_10, 'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': 250.0},
                 {**_LIMIT_AT_10, 'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': 5.5})},
    'trailing-amount': {                                   # the amount rule is the long's
        'BUY': ({**_LIMIT_AT_10, 'exit_type': 'TRAILING_STOP', 'trailing_stop_amount': 10.0},
                {**_LIMIT_AT_10, 'exit_type': 'TRAILING_STOP', 'trailing_stop_amount': 0.75})},
}

# (id, AUDIT held, OTHER held, the size of the order) as a BUY meets them; a SELL meets the
# mirror image. OTHER holds what gives the wrong answer when its position is read for AUDIT's
# or added to it: the other side (and more of it) beside a position that is added to - there
# the BUY would pass for a cover - and the entry's own side beside a flat AUDIT.
_HELD_ON_THE_ENTRYS_OWN_SIDE = [
    ('adds-37-to-100', 100, -500, 37),                      # less than is held
    ('adds-100-to-100', 100, -500, 100),                    # exactly what is held
    ('adds-37-to-one-share', 1, -500, 37),                  # more than is held
    ('adds-37-to-half-a-share', 0.5, -500, 37),
    ('adds-half-a-share-to-half-a-share', 0.5, -500, 0.5),
    ('opens-37-while-another-instrument-is-held-on-that-side', 0, 500, 37),
]


def _adds_at_the_server():
    for side in ('BUY', 'SELL'):
        sign = 1 if side == 'BUY' else -1
        for kind, by_side in _FIRES_AND_PROTECTS.items():
            if side not in by_side:
                continue
            for label, held, other_held, quantity in _HELD_ON_THE_ENTRYS_OWN_SIDE:
                yield pytest.param(sign * held, sign * other_held, side, quantity, *by_side[side],
                                   id=f'{side.lower()}-{label}-{kind}')


async def _nothing_for_the_leg_that_fires_and_the_same_entry_protected_goes_out(
        stack, side, quantity, fires, protects):
    """Both halves of the statement on ONE book. Nothing is sent, cancelled or reserved for the
    entry whose leg fires on arrival - and it is the LEG that was refused, not the entry: the
    same order with its legs the right way round is placed, as the entry and every leg of it."""
    broker = stack.broker
    wrong = await stack.api.place_expressive_order(
        audit(), side, quantity, dict(fires), algo_name=OWNER, client_intent_id='fires')
    assert not wrong.is_success()
    assert broker.sent == [] and broker.cancels == []
    row = stack.journal('fires')
    assert row['status'] == 'REJECTED' and row['orders'] == [] and wrong.not_submitted is True

    right = await stack.api.place_expressive_order(
        audit(), side, quantity, dict(protects), algo_name=OWNER, client_intent_id='protects')
    assert right.is_success(), right.error
    entry, legs = broker.sent[0], broker.sent[1:]
    assert (entry.action, entry.quantity, entry.parent_id) == (side, float(quantity), 0)
    assert len(legs) == (2 if protects['exit_type'] == 'BRACKET' else 1)
    other_side = 'SELL' if side == 'BUY' else 'BUY'
    for leg in legs:
        assert (leg.action, leg.quantity, leg.parent_id) == (other_side, float(quantity), entry.order_id)
    assert [s.order_id for s in broker.working()] == [s.order_id for s in broker.sent] and broker.staged() == []


@pytest.mark.asyncio
@pytest.mark.parametrize('held, other_held, side, quantity, fires, protects', list(_adds_at_the_server()))
async def test_the_server_judges_the_legs_of_an_entry_that_adds_to_a_held_position(
        tmp_path, held, other_held, side, quantity, fires, protects):
    """Held on the entry's own side - by a hundred shares, by one, by half a share; added to
    by less than is held, by exactly that, by more - the entry opens, and a leg on the wrong
    side of it is refused as it is from flat: for every kind of leg, on LIMIT and on MARKET
    entries, long and short. What another instrument holds on that side says nothing."""
    stack = staged_stack(tmp_path, held=held, other_held=other_held, gate=True)
    try:
        await _nothing_for_the_leg_that_fires_and_the_same_entry_protected_goes_out(
            stack, side, quantity, fires, protects)
    finally:
        stack.close()


def _the_same_entry_protected(side, spec):
    """``spec``'s entry with legs of the same exit type on the right side of it: of its limit,
    or - for a MARKET entry - of every price AUDIT is quoted at (9.98 / 10.00 / 10.02)."""
    long_entry = side == 'BUY'
    entry = {key: spec[key] for key in ('order_type', 'limit_price') if key in spec}
    if spec['exit_type'] == 'TRAILING_STOP':
        return {**entry, 'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': 5.5}
    low, high = (spec['limit_price'], spec['limit_price']) if spec['order_type'] == 'LIMIT' else (9.98, 10.02)
    below, above = round(low - 1.75, 2), round(high + 2.5, 2)
    protected = {**entry, 'exit_type': spec['exit_type'], 'stop_loss_price': below if long_entry else above}
    if spec['exit_type'] == 'BRACKET':
        protected['take_profit_price'] = above if long_entry else below
    return protected


@pytest.mark.parametrize('side', ['BUY', 'SELL'])
def test_for_all_positions_on_the_entrys_own_side_the_server_sends_nothing_whose_leg_fires_on_arrival(side):
    """The two properties that draw their entries on a FLAT instrument (a LIMIT entry whose
    leg fires on arrival, a MARKET entry whose bracket is inverted), with the position DRAWN
    on the entry's own side: whole shares and fractions of one, smaller than the order, equal
    to it and larger, whatever another instrument holds. Position and order together stay
    under the gate's 10% cap (at most 450 shares at no more than 20.00, against 100,000), so
    that the control - the same entry, protected - is placed in every example and a refusal
    can only be about the legs."""
    sign = 1 if side == 'BUY' else -1

    # No shrinking: an example is a whole order stack, twice, and the first one that fails says
    # all there is to say (side, position, size and spec are printed as drawn).
    @settings(max_examples=25, deadline=None, suppress_health_check=[HealthCheck.too_slow],
              phases=[Phase.explicit, Phase.reuse, Phase.generate])
    @given(request=st.one_of(_wrong_side_limit_spec(), _inverted_market_bracket()).filter(lambda r: r[0] == side),
           held=st.one_of(st.integers(min_value=1, max_value=250), st.sampled_from([0.25, 0.5, 12.75])),
           other_held=st.integers(min_value=-300, max_value=300),
           quantity=st.integers(min_value=1, max_value=200), exactly_the_position=st.booleans())
    def check(request, held, other_held, quantity, exactly_the_position):
        _side, fires = request
        if exactly_the_position and held <= 200:
            quantity = held

        async def place(directory):
            stack = staged_stack(directory, held=sign * held, other_held=other_held, gate=True)
            try:
                await _nothing_for_the_leg_that_fires_and_the_same_entry_protected_goes_out(
                    stack, side, quantity, fires, _the_same_entry_protected(side, fires))
            finally:
                stack.close()

        with tempfile.TemporaryDirectory() as directory:
            asyncio.run(place(Path(directory)))

    check()


# ---- a position the server cannot read -------------------------------------------------
#
# An entry whose position cannot be read is an OPENING entry ("an order we can't prove
# reduces exposure gets gated like an open"), so its legs are judged. For a STOCK nothing
# shows whether they were: with the position unreadable the size cap cannot be evaluated
# either, and the gate refuses the open whatever its legs say ('aggregate position could not
# be valued'). A CURRENCY PAIR is exempt from the cap (`skipped:forex-cash`): there the
# judgement of the legs is all that stands between a stop that fires on fill and the broker.
# With `[] if self._signed_position(...) is None else spec.validate(action=...)` BUY 20,000
# EURUSD LIMIT 1.10 with a stop at 1.50 was placed - entry and stop both working - with every
# test of this file green (verification of 2026-12-13). This is the server's half of
# `test_propose_treats_a_position_it_cannot_read_as_an_opening`, further down.
#
# Since the owner's answer of 2026-12-15 ("Refuse, as for stocks") a currency-pair order is
# refused while the position read FAILS: 'the position could not be read'. In those three
# states the entry with its legs the right way round is therefore no longer PLACED, and the
# control that showed "it was the leg" is the two refusals read side by side: the entry whose
# leg fires is refused for its LEG ('Invalid execution spec'), before the position is asked
# for, and the same entry protected is refused for the POSITION. Where the read answers -
# nothing, or something that is not a number - the control is the placed entry, as it was.

def _eurusd():
    """A currency pair: its own conId, its own quote, and no size cap."""
    return Forex('EURUSD', conId=400)


_LIMIT_AT_1_10 = {'order_type': 'LIMIT', 'limit_price': 1.10}

# kind of leg -> side -> (a spec with a leg that fires on arrival, the same entry with its legs
# the right way round). EURUSD is quoted 1.0998 / 1.1002, last 1.1001.
_FIRES_AND_PROTECTS_A_CURRENCY_PAIR = {
    'limit-stop': {
        'BUY': ({**_LIMIT_AT_1_10, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 1.4975},
                {**_LIMIT_AT_1_10, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 1.0525}),
        'SELL': ({**_LIMIT_AT_1_10, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 1.0525},
                 {**_LIMIT_AT_1_10, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 1.4975})},
    'limit-bracket-target': {
        'BUY': ({**_LIMIT_AT_1_10, 'exit_type': 'BRACKET', 'take_profit_price': 1.0875, 'stop_loss_price': 1.0525},
                {**_LIMIT_AT_1_10, 'exit_type': 'BRACKET', 'take_profit_price': 1.1475, 'stop_loss_price': 1.0525}),
        'SELL': ({**_LIMIT_AT_1_10, 'exit_type': 'BRACKET', 'take_profit_price': 1.1125, 'stop_loss_price': 1.1475},
                 {**_LIMIT_AT_1_10, 'exit_type': 'BRACKET', 'take_profit_price': 1.0525, 'stop_loss_price': 1.1475})},
    'market-bracket-inverted': {
        'BUY': ({**_BRACKET_ON_A_MARKET_ENTRY, 'take_profit_price': 1.0525, 'stop_loss_price': 1.1475},
                {**_BRACKET_ON_A_MARKET_ENTRY, 'take_profit_price': 1.1475, 'stop_loss_price': 1.0525}),
        'SELL': ({**_BRACKET_ON_A_MARKET_ENTRY, 'take_profit_price': 1.1475, 'stop_loss_price': 1.0525},
                 {**_BRACKET_ON_A_MARKET_ENTRY, 'take_profit_price': 1.0525, 'stop_loss_price': 1.1475})},
    'trailing-percent': {
        'BUY': ({**_LIMIT_AT_1_10, 'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': 100.0},
                {**_LIMIT_AT_1_10, 'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': 5.5}),
        'SELL': ({**_LIMIT_AT_1_10, 'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': 250.0},
                 {**_LIMIT_AT_1_10, 'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': 5.5})},
    'trailing-amount': {                                   # the amount rule is the long's
        'BUY': ({**_LIMIT_AT_1_10, 'exit_type': 'TRAILING_STOP', 'trailing_stop_amount': 1.10},
                {**_LIMIT_AT_1_10, 'exit_type': 'TRAILING_STOP', 'trailing_stop_amount': 0.0125})},
}

# The ways a position is not there to be read: the read fails (three kinds of failure), nothing
# comes back, or what comes back for the instrument is not a number.
_NO_POSITION_TO_READ = ['the-broker-does-not-answer', 'the-request-times-out', 'the-read-fails',
                        'the-answer-is-not-a-list', 'the-position-is-not-a-number', 'the-position-is-infinite']
# ... of which these are a read that FAILS: a currency-pair order is refused for it.
_THE_READ_FAILS = ('the-broker-does-not-answer', 'the-request-times-out', 'the-read-fails')
_REFUSED_FOR_THE_LEG = 'Invalid execution spec'
_REFUSED_FOR_THE_POSITION = 'the position could not be read'


def _the_server_cannot_read_the_position_of(stack, contract, how, really_held, cost):
    """``really_held`` is what the account holds of ``contract`` - on the OTHER side of the entry
    in every test below, so that the entry would be a close if the server could know it."""
    if how == 'the-position-is-not-a-number':
        stack.broker.hold(contract, float('nan'), cost)
    elif how == 'the-position-is-infinite':
        stack.broker.hold(contract, math.copysign(math.inf, really_held), cost)
    else:
        stack.broker.hold(contract, really_held, cost)
        if how == 'the-answer-is-not-a-list':
            stack.trader.get_positions = lambda: None
        else:
            error = {'the-broker-does-not-answer': ConnectionError, 'the-request-times-out': TimeoutError,
                     'the-read-fails': RuntimeError}[how]

            def no_answer():
                raise error(how)

            stack.trader.get_positions = no_answer


async def _nothing_for_the_leg_that_fires_and_the_same_entry_protected_goes_out_for(
        stack, contract, side, quantity, fires, protects, the_read_fails=False):
    """``_nothing_for_the_leg_that_fires_and_the_same_entry_protected_goes_out`` for an
    instrument that is named - both halves on one book - and every order that does go out is
    an order for that instrument.

    ``the_read_fails``: the instrument is a currency pair and the read of its position FAILS.
    Nothing goes out for the protected entry either (owner's answer of 2026-12-15); the two
    entries are then told apart by what each was refused FOR."""
    broker = stack.broker
    wrong = await stack.api.place_expressive_order(
        contract, side, quantity, dict(fires), algo_name=OWNER, client_intent_id='fires')
    assert not wrong.is_success()
    assert broker.sent == [] and broker.cancels == []
    row = stack.journal('fires')
    assert row['status'] == 'REJECTED' and row['orders'] == [] and wrong.not_submitted is True

    right = await stack.api.place_expressive_order(
        contract, side, quantity, dict(protects), algo_name=OWNER, client_intent_id='protects')
    if the_read_fails:
        # The leg was judged, and judged first: its entry never got as far as the position.
        assert _REFUSED_FOR_THE_LEG in str(wrong.error) and _REFUSED_FOR_THE_POSITION not in str(wrong.error)
        assert not right.is_success()
        assert _REFUSED_FOR_THE_POSITION in str(right.error) and _REFUSED_FOR_THE_LEG not in str(right.error)
        assert broker.sent == [] and broker.cancels == []
        row = stack.journal('protects')
        assert row['status'] == 'REJECTED' and row['orders'] == [] and right.not_submitted is True
        return
    assert right.is_success(), right.error
    entry, legs = broker.sent[0], broker.sent[1:]
    assert (entry.con_id, entry.action, entry.quantity, entry.parent_id) == (contract.conId, side, float(quantity), 0)
    assert len(legs) == (2 if protects['exit_type'] == 'BRACKET' else 1)
    other_side = 'SELL' if side == 'BUY' else 'BUY'
    for leg in legs:
        assert (leg.con_id, leg.action, leg.quantity, leg.parent_id) == (
            contract.conId, other_side, float(quantity), entry.order_id)
    assert [s.order_id for s in broker.working()] == [s.order_id for s in broker.sent] and broker.staged() == []


def _a_currency_pair_at_the_server(states):
    for state in states:
        for side in ('BUY', 'SELL'):
            for kind, by_side in _FIRES_AND_PROTECTS_A_CURRENCY_PAIR.items():
                if side in by_side:
                    yield pytest.param(state, side, *by_side[side], id=f'{state}-{side.lower()}-{kind}')


@pytest.mark.asyncio
@pytest.mark.parametrize('how, side, fires, protects', list(_a_currency_pair_at_the_server(_NO_POSITION_TO_READ)))
async def test_the_server_judges_the_legs_of_an_entry_whose_position_it_cannot_read(
        tmp_path, how, side, fires, protects):
    """20,000 EURUSD against 50,000 held on the other side: an entry that would be a close if
    the server could read the position. It cannot - the read fails, times out, answers nothing,
    or answers something that is not a number - so the entry opens, and for a currency pair
    the size cap that refuses such an open for a stock does not apply. Nothing is sent,
    cancelled or reserved for the entry whose leg fires on arrival, for every kind of leg, on
    both sides; and it is the LEG that was refused. Where the read answers (nothing, or not a
    number) the same entry protected is placed, as the entry and every leg of it; where the
    read FAILS it is refused for the position, and the entry whose leg fires was refused for
    its leg. (AUDIT and OTHER hold positions this side would close: what another instrument
    holds says nothing either.)"""
    sign = 1 if side == 'BUY' else -1
    stack = staged_stack(tmp_path, held=-sign * 100, other_held=-sign * 50, gate=True)
    try:
        pair = _eurusd()
        stack.broker.quote(pair, bid=1.0998, ask=1.1002, last=1.1001)
        _the_server_cannot_read_the_position_of(stack, pair, how, really_held=-sign * 50_000, cost=1.08)
        await _nothing_for_the_leg_that_fires_and_the_same_entry_protected_goes_out_for(
            stack, pair, side, 20_000, fires, protects, the_read_fails=how in _THE_READ_FAILS)
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('state, side, fires, protects', list(_a_currency_pair_at_the_server(
    ['flat', 'held-on-the-entrys-own-side', 'held-on-the-other-side'])))
async def test_the_server_judges_a_currency_pair_whose_position_it_can_read_like_any_other_instrument(
        tmp_path, state, side, fires, protects):
    """The control of the test above, and the rule of this file for an instrument that is not
    a stock: flat, or held on the entry's own side (20,000 more beside 50,000), the entry
    opens - a leg that fires on arrival is refused and the same entry protected is placed.
    Held on the other side it closes: ONE order goes out, with no legs, whatever they say."""
    sign = 1 if side == 'BUY' else -1
    stack = staged_stack(tmp_path, held=-sign * 100, other_held=-sign * 50, gate=True)
    broker = stack.broker
    try:
        pair = _eurusd()
        broker.quote(pair, bid=1.0998, ask=1.1002, last=1.1001)
        if state != 'held-on-the-other-side':
            if state == 'held-on-the-entrys-own-side':
                broker.hold(pair, sign * 50_000, 1.08)
            await _nothing_for_the_leg_that_fires_and_the_same_entry_protected_goes_out_for(
                stack, pair, side, 20_000, fires, protects)
            return
        broker.hold(pair, -sign * 50_000, 1.08)
        result = await stack.api.place_expressive_order(
            pair, side, 20_000, dict(fires), algo_name=OWNER, client_intent_id='closes')
        assert result.is_success(), result.error
        (only,) = broker.sent
        assert (only.con_id, only.action, only.quantity, only.parent_id, only.transmit) == (
            pair.conId, side, 20_000.0, 0, True)
        assert only.order_type == ('MKT' if fires['order_type'] == 'MARKET' else 'LMT')
        assert broker.working() == [only] and broker.cancels == []
        assert stack.journal('closes')['status'] == 'SUBMITTED'
    finally:
        stack.close()


@pytest.mark.parametrize('side', ['BUY', 'SELL'])
def test_for_all_legs_that_fire_on_arrival_the_server_sends_nothing_for_a_pair_whose_position_it_cannot_read(side):
    """The table above has one price for each kind of leg. Here the legs are DRAWN: the two
    properties' entries - a LIMIT entry with a leg at or through it (exactly AT included), a
    MARKET entry whose bracket is inverted - for a second pair, quoted where AUDIT is (USDSEK,
    9.98 / 10.02, so that the control is on the right side of every price it is quoted at),
    with any size of order, any position really held on the other side, and each of the six
    ways it cannot be read. Each example with its control: the same entry protected is placed
    where the read answers, and refused for the position - not for a leg - where it fails."""
    sign = 1 if side == 'BUY' else -1

    # No shrinking, as for the positions drawn on the entry's own side: an example is a whole
    # order stack, twice, and is printed as drawn.
    @settings(max_examples=25, deadline=None, suppress_health_check=[HealthCheck.too_slow],
              phases=[Phase.explicit, Phase.reuse, Phase.generate])
    @given(request=st.one_of(_wrong_side_limit_spec(), _inverted_market_bracket()).filter(lambda r: r[0] == side),
           how=st.sampled_from(_NO_POSITION_TO_READ), quantity=st.integers(min_value=1, max_value=50_000),
           really_held=st.integers(min_value=1, max_value=80_000))
    def check(request, how, quantity, really_held):
        _side, fires = request

        async def place(directory):
            stack = staged_stack(directory, held=-sign * 100, other_held=-sign * 50, gate=True)
            try:
                pair = Forex('USDSEK', conId=401)
                stack.broker.quote(pair, bid=9.98, ask=10.02, last=10.0)
                _the_server_cannot_read_the_position_of(
                    stack, pair, how, really_held=-sign * really_held, cost=9.75)
                await _nothing_for_the_leg_that_fires_and_the_same_entry_protected_goes_out_for(
                    stack, pair, side, quantity, fires, _the_same_entry_protected(side, fires),
                    the_read_fails=how in _THE_READ_FAILS)
            finally:
                stack.close()

        with tempfile.TemporaryDirectory() as directory:
            asyncio.run(place(Path(directory)))

    check()


def _a_stock_whose_position_cannot_be_read():
    for how in _NO_POSITION_TO_READ:
        for side in ('BUY', 'SELL'):
            for kind, by_side in _FIRES_AND_PROTECTS.items():
                if side in by_side:
                    yield pytest.param(how, side, by_side[side][0], id=f'{how}-{side.lower()}-{kind}')


@pytest.mark.asyncio
@pytest.mark.parametrize('how, side, fires', list(_a_stock_whose_position_cannot_be_read()))
async def test_for_a_stock_too_nothing_is_sent_for_a_leg_that_fires_when_the_position_cannot_be_read(
        tmp_path, how, side, fires):
    """The statement for the instrument the size cap does apply to: 37 AUDIT against 100 held
    on the other side, position unreadable in the same six ways - nothing is sent, cancelled
    or reserved for the entry whose leg fires on arrival. (No control here: in five of the six
    ways the gate refuses a stock's open whatever its legs say - 'aggregate position could not
    be valued' - which is why a stock cannot show that its legs were judged and a currency
    pair has to. In the sixth, nothing coming back at all, the server reads a flat account.)"""
    sign = 1 if side == 'BUY' else -1
    stack = staged_stack(tmp_path, held=-sign * 100, other_held=-sign * 50, gate=True)
    broker = stack.broker
    try:
        _the_server_cannot_read_the_position_of(stack, audit(), how, really_held=-sign * 100, cost=10.0)
        wrong = await stack.api.place_expressive_order(
            audit(), side, 37, dict(fires), algo_name=OWNER, client_intent_id='fires')
        assert not wrong.is_success()
        assert broker.sent == [] and broker.cancels == []
        row = stack.journal('fires')
        assert row['status'] == 'REJECTED' and row['orders'] == [] and wrong.not_submitted is True
    finally:
        stack.close()


# ---- ... and a position it cannot read ONCE --------------------------------------------
#
# The server asks for the position several times while it places one order: to split an
# order that crosses the position, to classify what is left of it, to value it. Above, every
# one of those reads fails. Here exactly one does - it raises once and answers a moment
# later - under the order of `test_an_order_that_crosses_the_position_closes_it_and_opens_
# nothing_with_a_leg_that_fires`: SELL 137 with 100 held, and a stop that fires the moment a
# NEW short fills. Whichever read it is, the 37 that would open a short are an opening entry
# whose leg fires on arrival: at most the 100 that close the long go out, and no leg.
#
# NEW-WP-06-1, found 2026-12-13 while this section was written. The splitter fails closed on
# a position it cannot read ("the whole quantity is opening"), but only its `is_flip` is
# used: what is not split is classified AGAIN, by a second read of its own. When the
# splitter's read fails and that one answers, the order is "not a flip" and "an exit" - all
# 137 of it. One order goes out, stamped exit-class, its legs dropped: the 37 were never
# judged and met no gate. With `require_proposal_approval` on, the RPC layer reads first and
# the same happens one read later: 37 shares open with no approved proposal, which is the
# residual of 2026-07-27 again. (A plain crossing order, with no legs, goes out whole the
# same way: that half of the finding belongs to the gate specs, which leave "an order whose
# position cannot be read" outside on purpose.)

NEW_WP_06_1 = ('NEW-WP-06-1: when the read that splits a position-crossing order fails and the next read answers, '
               'the order goes out WHOLE as an exit - its opening half is never judged and meets no gate')


def _one_read_of_the_position_fails(stack, which):
    """From now on the ``which``-th read of the broker's positions raises; every other one answers."""
    answers = stack.trader.get_positions
    reads = {'made': 0, 'failed': []}

    def unreadable_once():
        reads['made'] += 1
        if reads['made'] == which:
            reads['failed'].append(which)
            raise ConnectionError('positions unreadable, once')
        return answers()

    stack.trader.get_positions = unreadable_once
    return reads


def _crossing_orders_with_one_failed_read():
    for approval_required in (False, True):
        # the read that splits the order: the first - or the second, when the RPC layer has
        # already read the position once to tell how much of the order needs a proposal
        splits = 2 if approval_required else 1
        for case, held, side, spec in _FIRES_ON_ARRIVAL_ACROSS_THE_POSITION:
            for which in (1, 2, 3, 4):
                yield pytest.param(
                    approval_required, held, side, spec, which,
                    id=f"{'approval-required-' if approval_required else ''}{case}-read-{which}-fails",
                    marks=[pytest.mark.xfail(strict=True, raises=AssertionError, reason=NEW_WP_06_1)]
                    if which == splits else [])


@pytest.mark.asyncio
@pytest.mark.parametrize('approval_required, held, side, spec, which', list(_crossing_orders_with_one_failed_read()))
async def test_one_failed_read_of_the_position_does_not_let_the_opening_half_of_a_crossing_order_out(
        tmp_path, approval_required, held, side, spec, which):
    """Stated on what reaches the broker, so that it holds however the reads are put right -
    the whole order refused, or its reduction alone placed: never more than the position, and
    never a leg. Each of the first four reads in turn, with and without the proposal
    requirement (which adds a read); the cells that fail today carry NEW-WP-06-1."""
    stack = staged_stack(tmp_path, held=held, gate=True)
    broker = stack.broker
    try:
        stack.trader.require_proposal_approval = approval_required
        reads = _one_read_of_the_position_fails(stack, which)
        await stack.api.place_expressive_order(
            audit(), side, 137, dict(spec), algo_name=OWNER, client_intent_id='crossing')
        assert reads['failed'] == [which]                                   # the read was made, and failed once
        assert sum(s.quantity for s in broker.sent) <= abs(held)
        assert all((s.action, s.parent_id) == (side, 0) for s in broker.sent)
    finally:
        stack.close()


# ---- propose ---------------------------------------------------------------------

WRONG_SIDE_LIMIT = {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 50.0}
WRONG_SIDE_MARKET = {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': 50.0}
RIGHT_SIDE_MARKET = {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': 8.25}
QUOTE = {'last': 10.0, 'bid': 9.98, 'ask': 10.02}


@pytest.mark.parametrize('spec, why', [
    (WRONG_SIDE_LIMIT, 'a stop above a BUY limit entry'),
    (WRONG_SIDE_MARKET, 'a MARKET entry is judged against the quote (10.00)'),
    ({'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'BRACKET',
      'take_profit_price': 3.0, 'stop_loss_price': 2.0}, 'a target below the entry'),
], ids=['limit', 'market-quote', 'bracket-target'])
def test_propose_stores_nothing_whose_leg_fires_on_arrival(tmp_path, spec, why):
    stack = staged_stack(tmp_path)                 # flat: every entry opens
    try:
        sdk = _Sdk(stack, tmp_path, QUOTE)
        with pytest.raises(ValueError, match='Invalid execution spec'):
            sdk.propose('BUY', spec)
        assert sdk.stored() == [], why
    finally:
        stack.close()


@pytest.mark.parametrize('side, distance, why', [
    ('BUY', {'trailing_stop_percent': 100.0}, 'a trail of 100% is a stop at zero'),
    ('SELL', {'trailing_stop_percent': 250.0}, 'nor can a wider one trigger, on a short either'),
    ('BUY', {'trailing_stop_amount': 10.0}, 'a trailing amount equal to the entry puts a long stop at zero'),
], ids=['a-percent-of-100', 'a-wider-percent-on-a-short', 'an-amount-equal-to-the-entry'])
def test_propose_stores_no_trailing_stop_that_can_never_trigger(tmp_path, side, distance, why):
    """The trailing rules at propose, each by example (the three cases above are a stop, a stop
    and a target: a gate that skipped trailing stops stored all of these)."""
    stack = staged_stack(tmp_path)                 # flat: every entry opens
    try:
        sdk = _Sdk(stack, tmp_path, QUOTE)
        entry = {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'TRAILING_STOP'}
        with pytest.raises(ValueError):
            sdk.propose(side, {**entry, **distance})
        assert sdk.stored() == [], why
        sdk.propose(side, {**entry, 'trailing_stop_percent': 5.5})      # the control: only the distance was wrong
        assert len(sdk.stored()) == 1
    finally:
        stack.close()


def test_propose_stores_a_closing_proposal_whatever_its_legs_say(tmp_path):
    """SELL against a held long: the server will drop the legs, so propose must not refuse
    the close over them (and a refused close proposal is an exit that was not made)."""
    stack = staged_stack(tmp_path, held=100)
    try:
        sdk = _Sdk(stack, tmp_path, QUOTE)
        wrong_for_a_sell = {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'STOP_LOSS',
                            'stop_loss_price': 5.0}                    # below a SELL entry: the wrong side
        proposal_id, _leverage, _snapshot = sdk.propose('SELL', wrong_for_a_sell)
        (stored,) = sdk.stored()
        assert stored.id == proposal_id and (stored.action, stored.status) == ('SELL', 'PENDING')
        # ... while the same legs on a SELL that OPENS a short are refused
        stack.broker.hold(audit(), 0)
        with pytest.raises(ValueError, match='Invalid execution spec'):
            sdk.propose('SELL', wrong_for_a_sell)
        assert len(sdk.stored()) == 1
    finally:
        stack.close()


# ---- which entries OPEN, at propose ----------------------------------------------------
#
# "An entry that reduces a held position is not judged" was pinned at two points: a flat
# instrument, and a SELL against a long - with one instrument held and a position that
# could always be read. Three wrong versions of it passed every test (review of
# 2026-12-10): the positions of EVERY instrument added up, a position that cannot be read
# counted as a close, and a BUY that ADDS to a long counted as one. Each of them stores a
# stop that fires on fill.

# A leg on the wrong side of an OPENING entry on that side, and the same leg on the right one.
_FIRES_ON_FILL = {
    'BUY': {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 50.0},
    'SELL': {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 5.0},
}
_PROTECTS = {
    'BUY': {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 8.25},
    'SELL': {'order_type': 'LIMIT', 'limit_price': 10.0, 'exit_type': 'STOP_LOSS', 'stop_loss_price': 11.75},
}

# (id, AUDIT held, OTHER held, side and size of the proposal for AUDIT, does it open?). OTHER
# always holds what gives the wrong answer when its position is read for AUDIT's, or added to it.
_WHAT_OPENS_AT_PROPOSE = [
    ('buy-while-flat-and-another-instrument-is-short', 0, -50, 'BUY', 37, True),
    ('sell-while-flat-and-another-instrument-is-long', 0, 50, 'SELL', 37, True),
    ('buy-that-adds-to-a-long', 100, -50, 'BUY', 37, True),
    ('sell-that-adds-to-a-short', -100, 50, 'SELL', 37, True),
    ('buy-that-adds-to-a-single-share', 1, -50, 'BUY', 1, True),
    ('buy-that-adds-to-half-a-share', 0.5, -50, 'BUY', 0.5, True),
    ('sell-that-adds-to-half-a-share-short', -0.5, 50, 'SELL', 0.5, True),
    ('sell-that-closes-a-long-beside-a-larger-short-elsewhere', 100, -500, 'SELL', 37, False),
    ('buy-that-covers-a-short-beside-a-larger-long-elsewhere', -100, 500, 'BUY', 37, False),
    ('sell-of-the-one-share-held', 1, -500, 'SELL', 1, False),
    ('buy-of-the-one-share-short', -1, 500, 'BUY', 1, False),
    ('sell-of-the-half-share-held', 0.5, -500, 'SELL', 0.5, False),
]


@pytest.mark.parametrize('held, other_held, side, quantity, opens',
                         [case[1:] for case in _WHAT_OPENS_AT_PROPOSE],
                         ids=[case[0] for case in _WHAT_OPENS_AT_PROPOSE])
def test_propose_judges_the_legs_of_an_entry_exactly_when_it_opens_in_its_own_instrument(
        tmp_path, held, other_held, side, quantity, opens):
    """An entry opens unless the position of ITS instrument is on the other side of it. What
    another instrument holds says nothing about it, and neither does a position on the SAME
    side (a BUY that adds to a long opens exposure like any other BUY). A position is a
    position at any size: one share, half a share."""
    stack = staged_stack(tmp_path, held=held, other_held=other_held)
    try:
        sdk = _Sdk(stack, tmp_path, QUOTE)
        if opens:
            with pytest.raises(ValueError):
                sdk.propose(side, _FIRES_ON_FILL[side], quantity=quantity)
            assert sdk.stored() == []
            sdk.propose(side, _PROTECTS[side], quantity=quantity)       # the control: only the leg was wrong
            assert [(p.action, p.execution.stop_loss_price) for p in sdk.stored()] == [
                (side, _PROTECTS[side]['stop_loss_price'])]
        else:
            sdk.propose(side, _FIRES_ON_FILL[side], quantity=quantity)  # a close: its legs will be dropped
            assert [(p.action, p.status) for p in sdk.stored()] == [(side, 'PENDING')]
    finally:
        stack.close()


def _make_the_position_unreadable(stack, how, held):
    if how == 'the-position-is-not-a-number':
        stack.broker.hold(audit(), float('nan'))
    elif how == 'the-position-is-infinite':
        stack.broker.hold(audit(), math.copysign(math.inf, held))
    elif how == 'the-answer-is-not-a-list':
        stack.trader.get_positions = lambda: None
    else:
        error = {'the-service-does-not-answer': ConnectionError, 'the-request-times-out': TimeoutError,
                 'the-server-fails': RuntimeError}[how]

        def no_answer():
            raise error(how)

        stack.trader.get_positions = no_answer


@pytest.mark.parametrize('how', ['the-service-does-not-answer', 'the-request-times-out', 'the-server-fails',
                                 'the-answer-is-not-a-list', 'the-position-is-not-a-number',
                                 'the-position-is-infinite'])
@pytest.mark.parametrize('side', ['SELL', 'BUY'], ids=['a-sell-against-a-long', 'a-buy-against-a-short'])
def test_propose_treats_a_position_it_cannot_read_as_an_opening(tmp_path, side, how):
    """100 AUDIT are held on the other side of the proposal: while the position can be read
    the entry is a close and a leg on the wrong side is stored (it will be dropped). Then the
    position cannot be read, and the same proposal is refused: "refusing a proposal costs a
    re-propose, storing a stop that fires on fill does not". What is refused is the LEG, not
    proposing - the same entry with its stop on the right side is stored."""
    held = 100 if side == 'SELL' else -100
    stack = staged_stack(tmp_path, held=held, other_held=-held)
    try:
        sdk = _Sdk(stack, tmp_path, QUOTE)
        sdk.propose(side, _FIRES_ON_FILL[side])
        assert len(sdk.stored()) == 1                       # readable: a close

        _make_the_position_unreadable(stack, how, held)
        with pytest.raises(ValueError):
            sdk.propose(side, _FIRES_ON_FILL[side])
        assert len(sdk.stored()) == 1

        sdk.propose(side, _PROTECTS[side])
        assert len(sdk.stored()) == 2
    finally:
        stack.close()


def test_propose_treats_an_entry_whose_instrument_it_cannot_name_as_an_opening(tmp_path):
    """A proposal with no conId (the symbol could not be resolved when it was made) has no
    position to be looked up: nothing says it closes one, so its legs are judged. Named -
    under either spelling of the key - the same SELL is the close of the 100 held."""
    stack = staged_stack(tmp_path, held=100, other_held=-500)
    try:
        sdk = _Sdk(stack, tmp_path, QUOTE)
        wrong = ExecutionSpec.from_dict(dict(_FIRES_ON_FILL['SELL']))
        for metadata in ({}, {'con_id': None}, {'con_id': 0}):
            with pytest.raises(ValueError):
                sdk.mmr.propose('AUDIT', 'SELL', quantity=37, execution=wrong, metadata=dict(metadata))
        assert sdk.stored() == []
        for key in ('con_id', 'conId'):
            sdk.mmr.propose('AUDIT', 'SELL', quantity=37, execution=wrong, metadata={key: audit().conId})
        assert [(p.action, p.status) for p in sdk.stored()] == [('SELL', 'PENDING')] * 2
    finally:
        stack.close()


_PROPOSE = settings(max_examples=60, deadline=None,
                    suppress_health_check=[HealthCheck.too_slow, HealthCheck.function_scoped_fixture])


@_PROPOSE
@given(request=_wrong_side_limit_spec(), held=st.integers(min_value=-300, max_value=300),
       other_held=st.integers(min_value=-300, max_value=300), part=st.integers(min_value=1, max_value=100))
def test_propose_stores_a_leg_that_fires_on_arrival_only_on_an_entry_that_reduces_its_own_position(
        request, held, other_held, part):
    """For ALL positions of the instrument and of another one, both sides and every kind of
    leg on the wrong side: stored exactly when the entry reduces the position of its own
    instrument (a close no larger than the position; what a proposal that CROSSES it is at
    propose is not stated here - the server refuses its opening half, above)."""
    side, spec = request
    reduces = held > 0 if side == 'SELL' else held < 0
    quantity = max(1, abs(held) * part // 100) if reduces else 37
    with tempfile.TemporaryDirectory() as directory:
        stack = staged_stack(Path(directory), held=held, other_held=other_held)
        try:
            sdk = _Sdk(stack, Path(directory), QUOTE)
            if reduces:
                sdk.propose(side, spec, quantity=quantity)
                assert [(p.action, p.quantity) for p in sdk.stored()] == [(side, quantity)]
            else:
                with pytest.raises(ValueError):
                    sdk.propose(side, spec, quantity=quantity)
                assert sdk.stored() == []
        finally:
            stack.close()


def test_propose_cannot_judge_a_market_entry_without_a_quote_and_does_not_guess(tmp_path):
    stack = staged_stack(tmp_path)
    try:
        sdk = _Sdk(stack, tmp_path, {})                                # no last, no bid/ask
        sdk.propose('BUY', WRONG_SIDE_MARKET)
        assert len(sdk.stored()) == 1                                  # unknown is never treated as wrong
        with pytest.raises(ValueError, match='inverted'):               # but an inverted bracket still is
            sdk.propose('BUY', {'order_type': 'MARKET', 'exit_type': 'BRACKET',
                                'take_profit_price': 8.0, 'stop_loss_price': 12.0})
    finally:
        stack.close()


SKEWED = {'last': 10.0, 'bid': 9.96, 'ask': 10.02}        # midpoint 9.99: no two of the four prices coincide
NO_LAST = {'bid': 9.96, 'ask': 10.02}

_WHICH_QUOTE = [
    # (id, quote, side, stop, is it stored?, why)
    ('buy-stop-between-midpoint-and-last', SKEWED, 'BUY', 9.995, True,
     'below the last trade: not reached, although it is above the bid and above the midpoint'),
    ('buy-stop-at-the-last', SKEWED, 'BUY', 10.0, False, 'AT the last trade'),
    ('buy-stop-between-last-and-ask', SKEWED, 'BUY', 10.01, False,
     'the last trade is through it, although it is below the ask'),
    ('sell-stop-between-last-and-ask', SKEWED, 'SELL', 10.01, True,
     'above the last trade: not reached, although it is below the ask'),
    ('sell-stop-between-midpoint-and-last', SKEWED, 'SELL', 9.995, False,
     'the last trade is through it, although it is above the bid and above the midpoint'),
    ('no-last-below-the-midpoint', NO_LAST, 'BUY', 9.98, True, 'below the midpoint, although it is above the bid'),
    ('no-last-through-the-midpoint', NO_LAST, 'BUY', 10.0, False,
     'the midpoint is through it, although it is below the ask'),
    ('nan-last', {**NO_LAST, 'last': float('nan')}, 'SELL', 10.0, True,
     'a NaN last is no last trade: above the midpoint'),
    ('zero-last', {**NO_LAST, 'last': 0}, 'SELL', 9.98, False,
     'a zero last is no last trade: the midpoint is through it'),
    ('bid-only', {'bid': 9.96}, 'BUY', 50.0, True, 'one side of the book is not a price: nothing to judge against'),
    ('ask-only', {'ask': 10.02}, 'SELL', 5.0, True, 'one side of the book is not a price: nothing to judge against'),
    ('minus-one-is-none', {'last': -1, 'bid': -1, 'ask': 10.02}, 'BUY', 50.0, True,
     "the broker's -1 is 'none', not a price"),
]


@pytest.mark.parametrize('quote, side, stop, stored, why', [case[1:] for case in _WHICH_QUOTE],
                         ids=[case[0] for case in _WHICH_QUOTE])
def test_propose_judges_a_market_entry_against_the_last_trade_else_the_midpoint(
        tmp_path, quote, side, stop, stored, why):
    """Which price "the quote" is. A stop the last trade has already reached fires the moment
    the entry fills, whatever the bid and the ask say - and one the last trade has not
    reached is not refused over the spread. With no last trade the midpoint of a two-sided
    quote stands in; one side alone, or the broker's "none", is not a price and nothing is
    judged. (The existing MARKET case has its stop at 50 against 9.98 / 10.00 / 10.02: any
    of the three fields would have refused it.)"""
    stack = staged_stack(tmp_path)                 # flat: every entry opens
    try:
        sdk = _Sdk(stack, tmp_path, quote)
        spec = {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': stop}
        if stored:
            sdk.propose(side, spec)
            assert [(p.action, p.execution.stop_loss_price) for p in sdk.stored()] == [(side, stop)], why
        else:
            with pytest.raises(ValueError):
                sdk.propose(side, spec)
            assert sdk.stored() == [], why
    finally:
        stack.close()


# ---- a MARKET entry with a BRACKET, at propose -------------------------------------------
#
# `propose X BUY --market --bracket TARGET STOP` is the documented form, and until 2026-12
# propose was the one place where the legs of a MARKET entry were judged against the market
# at all (the server did not: BUG-44, at the end). Every MARKET proposal above this line that meets a
# quote carries a LONE STOP; the one MARKET bracket is inverted and meets no quote. So the
# quote could reach the judgement for a lone stop only - `reference_price=_reference if
# spec.exit_type == 'STOP_LOSS' else None` - and a bracket with its stop above the market, or
# its target below it, was stored with every test green (review of 2026-12-12).

_MARKET_BRACKET = {'order_type': 'MARKET', 'exit_type': 'BRACKET'}

_BRACKET_AGAINST_THE_QUOTE = [
    # (id, quote, side, target, stop, is it stored?, why).  QUOTE is 9.98 / 10.02, last 10.00.
    # One leg through the market and the other where it belongs; never inverted, so that it is
    # the QUOTE that refuses each of them - and the same bracket around the market is stored.
    ('buy-stop-through-the-market', QUOTE, 'BUY', 60.0, 50.0, False, 'a stop above the market fires on fill'),
    ('buy-target-through-the-market', QUOTE, 'BUY', 9.0, 8.0, False, 'a target below the market fills at once'),
    ('sell-stop-through-the-market', QUOTE, 'SELL', 5.0, 6.0, False, 'a stop below the market fires on fill'),
    ('sell-target-through-the-market', QUOTE, 'SELL', 12.0, 13.0, False, 'a target above the market fills at once'),
    ('buy-around-the-market', QUOTE, 'BUY', 12.5, 8.25, True, 'each leg on its own side'),
    ('sell-around-the-market', QUOTE, 'SELL', 7.5, 11.75, True, 'each leg on its own side'),
    # AT the market is through it
    ('buy-stop-at-the-last', QUOTE, 'BUY', 12.5, 10.0, False, 'the stop is AT the last trade'),
    ('buy-target-at-the-last', QUOTE, 'BUY', 10.0, 8.25, False, 'the target is AT the last trade'),
    ('sell-stop-at-the-last', QUOTE, 'SELL', 7.5, 10.0, False, 'the stop is AT the last trade'),
    ('sell-target-at-the-last', QUOTE, 'SELL', 10.0, 11.75, False, 'the target is AT the last trade'),
    # Which price "the market" is, for a bracket as for a lone stop: the last trade, whatever
    # the bid and the ask say.  SKEWED is 9.96 / 10.02, last 10.00, midpoint 9.99.
    ('buy-stop-between-midpoint-and-last', SKEWED, 'BUY', 12.5, 9.995, True,
     'below the last trade: not reached, although it is above the bid and above the midpoint'),
    ('buy-stop-between-last-and-ask', SKEWED, 'BUY', 12.5, 10.01, False,
     'the last trade is through the stop, although it is below the ask'),
    ('buy-target-between-last-and-ask', SKEWED, 'BUY', 10.01, 8.25, True,
     'above the last trade: not reached, although it is below the ask'),
    ('buy-target-between-midpoint-and-last', SKEWED, 'BUY', 9.995, 8.25, False,
     'the last trade is through the target, although it is above the bid and above the midpoint'),
    ('sell-stop-between-last-and-ask', SKEWED, 'SELL', 7.5, 10.01, True,
     'above the last trade: not reached, although it is below the ask'),
    ('sell-stop-between-midpoint-and-last', SKEWED, 'SELL', 7.5, 9.995, False,
     'the last trade is through the stop, although it is above the bid and above the midpoint'),
    ('sell-target-between-midpoint-and-last', SKEWED, 'SELL', 9.995, 11.75, True,
     'below the last trade: not reached, although it is above the bid and above the midpoint'),
    ('sell-target-between-last-and-ask', SKEWED, 'SELL', 10.01, 11.75, False,
     'the last trade is through the target, although it is below the ask'),
    # no last trade: the midpoint (9.99) of a two-sided quote stands in
    ('no-last-buy-stop-below-the-midpoint', NO_LAST, 'BUY', 12.5, 9.98, True,
     'below the midpoint, although above the bid'),
    ('no-last-buy-stop-through-the-midpoint', NO_LAST, 'BUY', 12.5, 10.0, False,
     'through the midpoint, although below the ask'),
    ('no-last-sell-target-below-the-midpoint', NO_LAST, 'SELL', 9.98, 11.75, True,
     'below the midpoint, although above the bid'),
    ('no-last-sell-target-through-the-midpoint', NO_LAST, 'SELL', 10.0, 11.75, False,
     'through the midpoint, although below the ask'),
    # nothing to judge against: unknown is never treated as wrong (the first four rows again)
    ('no-quote-buy-stop', {}, 'BUY', 60.0, 50.0, True, 'no quote: nothing to judge against'),
    ('bid-only-buy-target', {'bid': 9.96}, 'BUY', 9.0, 8.0, True, 'one side of the book is not a price'),
    ('ask-only-sell-stop', {'ask': 10.02}, 'SELL', 5.0, 6.0, True, 'one side of the book is not a price'),
    ('minus-one-is-none-sell-target', {'last': -1, 'bid': -1, 'ask': 10.02}, 'SELL', 12.0, 13.0, True,
     "the broker's -1 is 'none', not a price"),
]


def _refusal(propose):
    """Why a proposal was refused (the ``ValueError`` propose raises), or None: it was stored."""
    try:
        propose()
    except ValueError as refusal:
        return refusal
    return None


def _brackets(proposals):
    return [(p.action, p.execution.take_profit_price, p.execution.stop_loss_price) for p in proposals]


@pytest.mark.parametrize('quote, side, target, stop, stored, why', [case[1:] for case in _BRACKET_AGAINST_THE_QUOTE],
                         ids=[case[0] for case in _BRACKET_AGAINST_THE_QUOTE])
def test_propose_judges_both_legs_of_a_market_bracket_against_the_quote(
        tmp_path, quote, side, target, stop, stored, why):
    stack = staged_stack(tmp_path)                 # flat: every entry opens
    try:
        sdk = _Sdk(stack, tmp_path, quote)
        spec = {**_MARKET_BRACKET, 'take_profit_price': target, 'stop_loss_price': stop}
        refusal = _refusal(lambda: sdk.propose(side, spec))
        assert (refusal is None) == stored, (why, refusal)
        assert _brackets(sdk.stored()) == ([(side, target, stop)] if stored else []), why
    finally:
        stack.close()


def _the_market(quote):
    """The spec's own statement of the price a MARKET entry is judged against at propose: the
    last trade when the quote has one, else the midpoint of a two-sided quote, else nothing."""
    def a_price(value):
        return (isinstance(value, (int, float)) and not isinstance(value, bool)
                and math.isfinite(value) and value > 0)

    if a_price(quote.get('last')):
        return float(quote['last'])
    if a_price(quote.get('bid')) and a_price(quote.get('ask')):
        return (quote['bid'] + quote['ask']) / 2.0
    return None


_NEAR_TEN = st.integers(min_value=980, max_value=1020).map(lambda cents: cents / 100.0)     # 9.80 .. 10.20, in cents
_NOT_A_PRICE = st.sampled_from([None, 0, -1, float('nan'), float('inf'), True, '10'])
_BOOKS = ['a-last-trade', 'no-last-trade', 'nothing-to-judge-against']


@st.composite
def _a_quote(draw, book):
    """A quote of the given kind, as a snapshot answers: fields absent, 'none' or prices."""
    quote = {}

    def maybe(field, values):
        if draw(st.booleans()):
            quote[field] = draw(values)

    if book == 'a-last-trade':
        quote['last'] = draw(_NEAR_TEN)                     # anywhere, also outside the bid and the ask
        maybe('bid', st.one_of(_NEAR_TEN, _NOT_A_PRICE))
        maybe('ask', st.one_of(_NEAR_TEN, _NOT_A_PRICE))
    elif book == 'no-last-trade':
        maybe('last', _NOT_A_PRICE)
        quote['bid'], quote['ask'] = sorted([draw(_NEAR_TEN), draw(_NEAR_TEN)])
    else:
        maybe('last', _NOT_A_PRICE)
        one_side = draw(st.sampled_from(['bid', 'ask', 'neither']))
        maybe('bid', _NEAR_TEN if one_side == 'bid' else _NOT_A_PRICE)
        maybe('ask', _NEAR_TEN if one_side == 'ask' else _NOT_A_PRICE)
    # What else a snapshot answers with, in every kind of book, and none of it the market: the
    # PREVIOUS session's close (it comes under both names), the session's open, high and low,
    # and the sizes. Anywhere near ten, like the prices that count.
    for elsewhere in ('close', 'previous_close', 'open', 'high', 'low'):
        maybe(elsewhere, st.one_of(_NEAR_TEN, _NOT_A_PRICE))
    for size in ('lastSize', 'bidSize', 'askSize', 'volume'):
        maybe(size, st.one_of(_NEAR_TEN, st.sampled_from([0.0, 300.0, float('nan')])))
    return quote


@pytest.mark.parametrize('side', ['BUY', 'SELL'])
@pytest.mark.parametrize('book', _BOOKS)
def test_propose_stores_a_market_bracket_exactly_when_the_market_is_strictly_between_its_legs(tmp_path, book, side):
    """For ALL quotes of each kind and all pairs of legs, on both sides: a MARKET bracket is
    stored exactly when its stop is strictly on the losing side of the market and its target
    strictly on the winning side - the market being the last trade, else the midpoint - and,
    when there is no market to judge against, exactly when it is not inverted. The side and
    the kind of quote are the test's parameters and not draws: a kind that is drawn is
    sometimes not drawn at all (sixty examples of the request strategy in
    tests/test_leg_construction.py never chose a given one of its five times in force in
    about one run in twenty-five, measured 2026-12-13)."""
    stack = staged_stack(tmp_path)                 # flat: every entry opens
    try:
        sdk = _Sdk(stack, tmp_path, {})
        store = sdk.mmr._proposal_store()
        long_entry = side == 'BUY'
        answers = {'stored': 0, 'refused': 0}

        def judge(quote, target, stop):
            market = _the_market(quote)
            assert (market is None) == (book == 'nothing-to-judge-against')        # the generator, checked
            low, high = (stop, target) if long_entry else (target, stop)
            around = low < high if market is None else low < market < high
            sdk.quote = quote
            refusal = _refusal(lambda: sdk.propose(
                side, {**_MARKET_BRACKET, 'take_profit_price': target, 'stop_loss_price': stop}))
            stored = sdk.stored()
            for proposal in stored:                             # the next example starts from an empty store,
                store.delete(proposal.id, force=True)           # whatever this one did
            assert (refusal is None) == around, (market, refusal)
            assert _brackets(stored) == ([(side, target, stop)] if around else [])
            answers['stored' if around else 'refused'] += 1

        # one bracket around the market and the same two prices the other way round, so that
        # neither answer rests on what the draws happen to be
        quote = {'a-last-trade': SKEWED, 'no-last-trade': NO_LAST, 'nothing-to-judge-against': {}}[book]
        winning, losing = (10.2, 9.8) if long_entry else (9.8, 10.2)
        judge(quote, target=winning, stop=losing)
        judge(quote, target=losing, stop=winning)
        assert answers == {'stored': 1, 'refused': 1}
        # ... and the first of the two once more beside everything else a snapshot carries - the
        # previous close under both of its names, the session's open, high and low, the sizes -
        # all of it at 10.50, OUTSIDE the bracket: were any of it the market - instead of the
        # last trade, before the midpoint, or when there is nothing else - it would be refused.
        elsewhere = dict.fromkeys(('close', 'previous_close', 'open', 'high', 'low', 'lastSize', 'bidSize',
                                   'askSize', 'volume'), 10.5)
        judge({**quote, **elsewhere}, target=winning, stop=losing)
        assert answers == {'stored': 2, 'refused': 1}

        settings(max_examples=30, deadline=None, suppress_health_check=[HealthCheck.too_slow])(
            given(quote=_a_quote(book), target=_NEAR_TEN, stop=_NEAR_TEN)(judge))()
    finally:
        stack.close()


# ---- what else a snapshot carries: the previous close is not the market ------------------
#
# Every quote above this line was made of `last`, `bid` and `ask` (the drawn ones too, until
# 2026-12-13). A snapshot as the SDK answers it ALWAYS carries more: first of all `close`, the
# PREVIOUS session's close - and the same number again as `previous_close` - then the
# session's open, high and low, the sizes, the volume. The rebalancer's rule for the same
# snapshot is "last, else the midpoint, else close". So "the last trade, else the midpoint,
# else NOTHING" was held only for quotes no snapshot returns: the close could be the last
# resort, stand in before the midpoint, or be preferred to the last trade, with every test
# green (verification of 2026-12-13). Yesterday's close is where the market WAS: a stop the
# last trade has reached is not rescued by it, and a proposal made while the market is shut
# is not refused over it ("unknown is never treated as wrong").

_THE_PREVIOUS_CLOSE_IS_NOT_THE_MARKET = [
    # (id, quote, side, legs, is it stored?, why).  The close is none of the other prices, and
    # judged against IT each row would get the other answer (the test checks both).
    # -- beside a last trade: QUOTE is 9.98 / 10.02, last 10.00 ---------------------------------
    ('buy-bracket-stop-11-last-10-close-12', {**QUOTE, 'close': 12.0}, 'BUY',
     {'take_profit_price': 12.5, 'stop_loss_price': 11.0}, False,
     'the last trade is through the stop; the close is not'),
    ('buy-bracket-stop-9-last-10-close-8', {**QUOTE, 'close': 8.0}, 'BUY',
     {'take_profit_price': 12.5, 'stop_loss_price': 9.0}, True,
     'the stop is below the last trade, although above the close'),
    ('buy-bracket-target-11-last-10-close-12', {**QUOTE, 'close': 12.0}, 'BUY',
     {'take_profit_price': 11.0, 'stop_loss_price': 8.25}, True,
     'the target is above the last trade, although below the close'),
    ('buy-bracket-target-9-last-10-close-8', {**QUOTE, 'close': 8.0}, 'BUY',
     {'take_profit_price': 9.0, 'stop_loss_price': 7.0}, False,
     'the last trade is through the target; the close is not'),
    ('sell-bracket-target-9-last-10-close-8', {**QUOTE, 'close': 8.0}, 'SELL',
     {'take_profit_price': 9.0, 'stop_loss_price': 11.75}, True,
     'the target is below the last trade, although above the close'),
    ('sell-bracket-stop-9-last-10-close-8', {**QUOTE, 'close': 8.0}, 'SELL',
     {'take_profit_price': 7.5, 'stop_loss_price': 9.0}, False, 'the last trade is through the stop; the close is not'),
    ('buy-lone-stop-11-last-10-close-12', {**QUOTE, 'close': 12.0}, 'BUY', {'stop_loss_price': 11.0}, False,
     'the last trade is through the stop; the close is not'),
    ('buy-lone-stop-9-last-10-close-8', {**QUOTE, 'close': 8.0}, 'BUY', {'stop_loss_price': 9.0}, True,
     'the stop is below the last trade, although above the close'),
    ('sell-lone-stop-11-last-10-close-12', {**QUOTE, 'close': 12.0}, 'SELL', {'stop_loss_price': 11.0}, True,
     'the stop is above the last trade, although below the close'),
    ('sell-lone-stop-9-last-10-close-8', {**QUOTE, 'close': 8.0}, 'SELL', {'stop_loss_price': 9.0}, False,
     'the last trade is through the stop; the close is not'),
    # -- beside a two-sided quote and no last trade: NO_LAST is 9.96 / 10.02, midpoint 9.99 ------
    ('no-last-buy-bracket-stop-9.5-close-9', {**NO_LAST, 'close': 9.0}, 'BUY',
     {'take_profit_price': 12.5, 'stop_loss_price': 9.5}, True,
     'the stop is below the midpoint, although above the close'),
    ('no-last-buy-bracket-stop-11-close-12', {**NO_LAST, 'close': 12.0}, 'BUY',
     {'take_profit_price': 12.5, 'stop_loss_price': 11.0}, False, 'the midpoint is through the stop; the close is not'),
    ('no-last-sell-bracket-target-10.5-close-12', {**NO_LAST, 'close': 12.0}, 'SELL',
     {'take_profit_price': 10.5, 'stop_loss_price': 13.0}, False,
     'the midpoint is through the target; the close is not'),
    ('no-last-sell-bracket-stop-11-close-12', {**NO_LAST, 'close': 12.0}, 'SELL',
     {'take_profit_price': 7.5, 'stop_loss_price': 11.0}, True,
     'the stop is above the midpoint, although below the close'),
    ('no-last-buy-lone-stop-9.5-close-9', {**NO_LAST, 'close': 9.0}, 'BUY', {'stop_loss_price': 9.5}, True,
     'the stop is below the midpoint, although above the close'),
    ('no-last-buy-lone-stop-11-close-12', {**NO_LAST, 'close': 12.0}, 'BUY', {'stop_loss_price': 11.0}, False,
     'the midpoint is through the stop; the close is not'),
    ('no-last-sell-lone-stop-11-close-12', {**NO_LAST, 'close': 12.0}, 'SELL', {'stop_loss_price': 11.0}, True,
     'the stop is above the midpoint, although below the close'),
    ('no-last-sell-lone-stop-9.5-close-9', {**NO_LAST, 'close': 9.0}, 'SELL', {'stop_loss_price': 9.5}, False,
     'the midpoint is through the stop; the close is not'),
    ('nan-last-buy-lone-stop-11-close-12', {**NO_LAST, 'last': float('nan'), 'close': 12.0}, 'BUY',
     {'stop_loss_price': 11.0}, False, 'a NaN last is no last trade: the midpoint stands in, not the close'),
    ('minus-one-last-buy-bracket-stop-9.5-close-9', {**NO_LAST, 'last': -1, 'close': 9.0}, 'BUY',
     {'take_profit_price': 12.5, 'stop_loss_price': 9.5}, True,
     "the broker's -1 is no last trade: the midpoint stands in"),
    # -- alone: no last trade and no two-sided quote. There is nothing to judge against --------
    ('only-a-close-buy-bracket-stop-11', {'close': 10.0}, 'BUY',
     {'take_profit_price': 12.5, 'stop_loss_price': 11.0}, True, 'a stop above the close alone is not refused'),
    ('only-a-close-buy-bracket-target-9', {'close': 10.0}, 'BUY',
     {'take_profit_price': 9.0, 'stop_loss_price': 8.0}, True, 'a target below the close alone is not refused'),
    ('only-a-close-sell-bracket-stop-9', {'close': 10.0}, 'SELL',
     {'take_profit_price': 7.5, 'stop_loss_price': 9.0}, True, 'a stop below the close alone is not refused'),
    ('only-a-close-buy-lone-stop-11', {'close': 10.0}, 'BUY', {'stop_loss_price': 11.0}, True,
     'a stop above the close alone is not refused'),
    ('only-a-close-sell-lone-stop-9', {'close': 10.0}, 'SELL', {'stop_loss_price': 9.0}, True,
     'a stop below the close alone is not refused'),
    ('a-bid-and-a-close-buy-lone-stop-11', {'bid': 9.96, 'close': 10.0}, 'BUY', {'stop_loss_price': 11.0}, True,
     'one side of the book and a close are not a market'),
    ('an-ask-and-a-close-sell-bracket-stop-9', {'ask': 10.02, 'close': 10.0}, 'SELL',
     {'take_profit_price': 7.5, 'stop_loss_price': 9.0}, True, 'one side of the book and a close are not a market'),
    ('a-market-that-is-shut-buy-lone-stop-11', {'last': float('nan'), 'bid': float('nan'), 'ask': float('nan'),
                                                'close': 10.0}, 'BUY', {'stop_loss_price': 11.0}, True,
     'what a snapshot answers at night: the close and nothing current'),
    ('the-brokers-minus-ones-sell-lone-stop-9', {'last': -1, 'bid': -1, 'ask': -1, 'close': 10.0}, 'SELL',
     {'stop_loss_price': 9.0}, True, "the broker's -1 is 'none': the close and nothing current"),
]


def _market_entry_with(legs):
    """A MARKET entry with these legs: a bracket when there is a target, else a lone stop."""
    return {'order_type': 'MARKET', 'exit_type': 'BRACKET' if 'take_profit_price' in legs else 'STOP_LOSS', **legs}


def _stored_if_the_market_were(price, side, legs):
    """The rule of this file for a MARKET entry judged against ``price``: every leg it has
    strictly on its own side of it."""
    stop, target = legs['stop_loss_price'], legs.get('take_profit_price')
    if side == 'BUY':
        return stop < price and (target is None or target > price)
    return stop > price and (target is None or target < price)


def _legs(proposals):
    return [(p.action, p.execution.stop_loss_price, p.execution.take_profit_price) for p in proposals]


@pytest.mark.parametrize('quote, side, legs, stored, why', [case[1:] for case in _THE_PREVIOUS_CLOSE_IS_NOT_THE_MARKET],
                         ids=[case[0] for case in _THE_PREVIOUS_CLOSE_IS_NOT_THE_MARKET])
def test_propose_does_not_take_the_previous_close_for_the_market(tmp_path, quote, side, legs, stored, why):
    """The previous session's close beside a last trade, beside a two-sided quote with no last
    trade, and alone - for a bracket (its stop, its target) and for a lone stop, on both
    sides. It is never the price a MARKET entry is judged against: not instead of the last
    trade, not before the midpoint, not when there is nothing else."""
    market, close = _the_market(quote), quote['close']
    # what each row is there for: a close that is a price of its own, against which the answer
    # would have been the other one
    assert close not in (quote.get('last'), quote.get('bid'), quote.get('ask'), market)
    assert stored == (True if market is None else _stored_if_the_market_were(market, side, legs))
    assert _stored_if_the_market_were(close, side, legs) != stored
    stack = staged_stack(tmp_path)                 # flat: every entry opens
    try:
        sdk = _Sdk(stack, tmp_path, quote)
        refusal = _refusal(lambda: sdk.propose(side, _market_entry_with(legs)))
        assert (refusal is None) == stored, (why, refusal)
        assert _legs(sdk.stored()) == (
            [(side, legs['stop_loss_price'], legs.get('take_profit_price'))] if stored else []), why
    finally:
        stack.close()


class _SdkWithTheBrokersTicker(_Sdk):
    """``_Sdk`` with the quote where it comes from: ``MMR.snapshot`` itself - the real method and
    its own normalisation, over the ticker the broker answers with. Whatever a snapshot
    carries, this one carries, under the names and in the form propose meets them. (A field
    the ticker was not given is unset: NaN, as on a live connection.)"""

    def __init__(self, stack, directory, **ticker):
        super().__init__(stack, directory, {})
        mmr = self.mmr
        quotes = self.quotes = []               # (symbol, exchange, currency) of every quote asked for
        tickers = self.tickers = []             # the conId of every ticker the broker was asked for

        class Rpc:
            is_setup = True

            def rpc(self, return_type=None):
                class Calls:
                    def get_positions(self):
                        return stack.trader.get_positions()

                    def get_snapshot(self, contract, delayed):
                        tickers.append(contract.conId)
                        return new_ticker(contract, **ticker)

                    def get_trades(self):
                        return {}                              # none of our own orders is the quote

                    def __getattr__(self, name):
                        raise ConnectionError(f'{name} is not part of this test')
                return Calls()

        def snapshot(symbol, **listing):
            quotes.append((symbol, listing.get('exchange', ''), listing.get('currency', '')))
            return MMR.snapshot(mmr, symbol, **listing)        # the method itself, not a fixed answer

        mmr._client = Rpc()
        mmr._resolve_contract = lambda symbol, **listing: audit()     # the one step of it that is not real here
        mmr.snapshot = snapshot


def _everything_else_at(level):
    """Every number a snapshot carries beside last / bid / ask, all of them at ``level``."""
    return dict(close=level, open=level, high=level, low=level, lastSize=level, bidSize=level, askSize=level,
                volume=level)


_A_WHOLE_SNAPSHOT = [
    # (id, the broker's ticker, side, legs, is it stored?).  Everything that is not the last
    # trade, the bid or the ask sits where - taken for the market - it would give the other answer.
    ('last-10-everything-else-at-12-buy-lone-stop-11',
     dict(last=10.0, bid=9.98, ask=10.02, **_everything_else_at(12.0)), 'BUY', {'stop_loss_price': 11.0}, False),
    ('last-10-everything-else-at-8-buy-bracket-stop-9',
     dict(last=10.0, bid=9.98, ask=10.02, **_everything_else_at(8.0)), 'BUY',
     {'take_profit_price': 12.5, 'stop_loss_price': 9.0}, True),
    ('no-last-everything-else-at-12-buy-bracket-stop-11',
     dict(bid=9.96, ask=10.02, **_everything_else_at(12.0)), 'BUY',
     {'take_profit_price': 12.5, 'stop_loss_price': 11.0}, False),
    ('no-last-everything-else-at-12-sell-bracket-stop-11',
     dict(bid=9.96, ask=10.02, **_everything_else_at(12.0)), 'SELL',
     {'take_profit_price': 7.5, 'stop_loss_price': 11.0}, True),
    ('no-last-everything-else-at-9-buy-lone-stop-9.5',
     dict(bid=9.96, ask=10.02, **_everything_else_at(9.0)), 'BUY', {'stop_loss_price': 9.5}, True),
    ('a-market-that-is-shut-everything-else-at-10-buy-lone-stop-11',
     _everything_else_at(10.0), 'BUY', {'stop_loss_price': 11.0}, True),
    ('the-brokers-minus-ones-everything-else-at-10-sell-bracket-stop-9',
     dict(last=-1.0, bid=-1.0, ask=-1.0, **_everything_else_at(10.0)), 'SELL',
     {'take_profit_price': 7.5, 'stop_loss_price': 9.0}, True),
    ('one-side-of-the-book-everything-else-at-10-buy-bracket-target-9',
     dict(bid=9.96, **_everything_else_at(10.0)), 'BUY', {'take_profit_price': 9.0, 'stop_loss_price': 8.0}, True),
]


@pytest.mark.parametrize('ticker, side, legs, stored', [case[1:] for case in _A_WHOLE_SNAPSHOT],
                         ids=[case[0] for case in _A_WHOLE_SNAPSHOT])
def test_propose_takes_nothing_else_that_a_snapshot_answers_for_the_market(tmp_path, ticker, side, legs, stored):
    """The quote as ``MMR.snapshot`` really makes it from the broker's ticker: the previous
    close (twice: `close` and `previous_close`), the session's open, high and low, three sizes
    and the volume - all of them at one level, where any of them taken for the market would
    turn the answer round. With a last trade, with a two-sided quote and no last trade, and
    with neither."""
    level = ticker['close']
    stack = staged_stack(tmp_path)                 # flat: every entry opens
    try:
        sdk = _SdkWithTheBrokersTicker(stack, tmp_path, **ticker)
        quote = sdk.mmr.snapshot('AUDIT')
        # the premise: this IS the answer of a snapshot, and everything else in it is at the level
        assert quote['source'] == 'ib' and quote['conId'] == audit().conId
        elsewhere = ('close', 'previous_close', 'open', 'high', 'low', 'volume')
        assert [quote[field] for field in elsewhere] == [level] * len(elsewhere)
        for price, size in (('last', 'lastSize'), ('bid', 'bidSize'), ('ask', 'askSize')):
            assert quote[size] == level or not quote[price] > 0      # a snapshot blanks the size of a price it lacks
        market = _the_market(quote)
        assert level not in (quote['last'], quote['bid'], quote['ask'], market)
        assert stored == (True if market is None else _stored_if_the_market_were(market, side, legs))
        assert _stored_if_the_market_were(level, side, legs) != stored

        refusal = _refusal(lambda: sdk.propose(side, _market_entry_with(legs)))
        assert (refusal is None) == stored, refusal
        assert _legs(sdk.stored()) == (
            [(side, legs['stop_loss_price'], legs.get('take_profit_price'))] if stored else [])
        assert len(sdk.tickers) >= 2 and set(sdk.tickers) == {audit().conId}     # the premise's and propose's own
    finally:
        stack.close()


def test_propose_asks_for_the_quote_of_the_proposals_own_listing(tmp_path):
    """Whose quote. A name can trade in Sydney in AUD and in New York in USD at prices that have
    nothing to do with each other: the quote a MARKET entry's legs are judged against is asked
    for with the proposal's own symbol, exchange and currency - not the bare symbol, and not
    another one. (No test of this file read what the quote was asked for: until 2026-12-13
    the exchange and the currency could be dropped from the request, or another symbol asked
    for, with every test here green.)"""
    stack = staged_stack(tmp_path)                 # flat: every entry opens
    try:
        sdk = _SdkWithTheBrokersTicker(stack, tmp_path, last=10.0, bid=9.98, ask=10.02, close=12.0)
        around = _market_entry_with({'take_profit_price': 12.5, 'stop_loss_price': 8.25})
        sdk.mmr.propose('AUDIT', 'BUY', quantity=37, exchange='ASX', currency='AUD',
                        execution=ExecutionSpec.from_dict(around),
                        metadata={'con_id': audit().conId, 'strategy': OWNER})
        assert sdk.quotes and set(sdk.quotes) == {('AUDIT', 'ASX', 'AUD')}
        assert sdk.tickers and set(sdk.tickers) == {audit().conId}
        assert _legs(sdk.stored()) == [('BUY', 8.25, 12.5)]
    finally:
        stack.close()


@pytest.mark.parametrize('answer', [ConnectionError('trader_service is not running'), TimeoutError('no answer'), None],
                         ids=['the-service-does-not-answer', 'the-request-times-out', 'the-answer-is-nothing'])
@pytest.mark.parametrize('spec', [
    WRONG_SIDE_MARKET, {**_MARKET_BRACKET, 'take_profit_price': 60.0, 'stop_loss_price': 50.0},
], ids=['a-lone-stop', 'a-bracket'])
def test_propose_stores_a_market_entry_when_no_quote_can_be_had(tmp_path, spec, answer):
    """propose needs no service. With the quote source down - no answer, a timeout, nothing -
    there is no market to judge a MARKET entry against, and "unknown is never treated as
    wrong": its legs are not refused over a price nobody has, and the request for the quote
    failing is not the proposal failing. (Such a proposal is judged again at the server,
    against the server's own quote: BUG-44, at the end.) What needs no price is refused as ever."""
    stack = staged_stack(tmp_path)                 # flat: every entry opens
    try:
        sdk = _Sdk(stack, tmp_path, QUOTE)

        def no_quote(symbol, **kwargs):
            if answer is None:
                return None
            raise answer

        sdk.mmr.snapshot = no_quote
        try:
            sdk.propose('BUY', spec)
            failure = None
        except Exception as error:                 # whatever it was, the proposal was not made
            failure = error
        assert failure is None
        assert [(p.action, p.execution.stop_loss_price) for p in sdk.stored()] == [('BUY', 50.0)]
        inverted = {**_MARKET_BRACKET, 'take_profit_price': 8.0, 'stop_loss_price': 12.0}
        assert _refusal(lambda: sdk.propose('BUY', inverted)) is not None
        assert len(sdk.stored()) == 1
    finally:
        stack.close()


def test_a_market_proposal_that_was_sized_for_it_is_judged_against_the_same_quote(tmp_path, monkeypatch):
    """`propose X BUY --market --stop-loss S` with no quantity and no amount: the position
    sizer chooses the size, and it reads the quote to do so. That quote is the one the legs
    are judged against - a proposal is not exempt because its snapshot had already been
    fetched. (Every proposal above this line states its quantity, so it takes the other
    branch: the quote could be read in that branch alone with every test green.)"""
    from trader import sdk as sdk_module
    from trader.trading.position_sizing import PositionSizingConfig

    # the two loaders that would read the operator's ~/.config/mmr
    monkeypatch.setattr(PositionSizingConfig, 'load', staticmethod(lambda path=None: PositionSizingConfig()))
    monkeypatch.setattr(sdk_module, '_gate_daily_loss_limit', lambda: None)
    stack = staged_stack(tmp_path)                 # flat: every entry opens
    try:
        sdk = _Sdk(stack, tmp_path, QUOTE)

        def propose(side, spec):
            return sdk.mmr.propose('AUDIT', side, execution=ExecutionSpec.from_dict(dict(spec)), confidence=0.7,
                                   metadata={'con_id': audit().conId, 'strategy': OWNER})

        for side, spec in (('BUY', WRONG_SIDE_MARKET),
                           ('BUY', {**_MARKET_BRACKET, 'take_profit_price': 9.0, 'stop_loss_price': 8.0}),
                           ('SELL', {**_MARKET_BRACKET, 'take_profit_price': 5.0, 'stop_loss_price': 6.0})):
            assert _refusal(lambda: propose(side, spec)) is not None, (side, spec)
        assert sdk.stored() == []

        assert _refusal(lambda: propose('BUY', RIGHT_SIDE_MARKET)) is None      # the control: only the leg was wrong
        (stored,) = sdk.stored()
        assert stored.execution.stop_loss_price == RIGHT_SIDE_MARKET['stop_loss_price']
        # ... and it did go by way of the sizer: no quantity was asked for, a sizing result came back
        assert stored.quantity is None and stored.metadata.get('sizing_result')
    finally:
        stack.close()


def test_a_market_bracket_that_propose_accepts_is_placed_by_the_server_with_both_legs(tmp_path):
    """The documented form through both doors: stored by propose, then placed by the server
    as the entry, its take-profit and its stop."""
    stack = staged_stack(tmp_path, gate=True)
    try:
        sdk = _Sdk(stack, tmp_path, QUOTE)
        around = {**_MARKET_BRACKET, 'take_profit_price': 7.5, 'stop_loss_price': 11.75}
        assert _refusal(lambda: sdk.propose('SELL', around)) is None
        (stored,) = sdk.stored()
        result = asyncio.run(stack.api.place_expressive_order(
            audit(), stored.action, stored.quantity, stored.execution.to_dict(), algo_name=OWNER))
        assert result.is_success(), result.error
        assert [(s.order_type, s.action, s.limit_price, s.aux_price) for s in stack.broker.sent] == [
            ('MKT', 'SELL', None, None), ('LMT', 'BUY', 7.5, None), ('STP', 'BUY', None, 11.75)]
    finally:
        stack.close()


@pytest.mark.parametrize('label, spec', [
    ('an unknown time in force', {'tif': 'WHENEVER'}),
    ('a LIMIT with no price', {'order_type': 'LIMIT'}),
    ('a NaN stop', {'exit_type': 'STOP_LOSS', 'stop_loss_price': float('nan')}),
    ('a trailing stop on a MARKET parent', {'exit_type': 'TRAILING_STOP', 'trailing_stop_percent': 5.5}),
])
def test_propose_stores_nothing_structurally_invalid(tmp_path, label, spec):
    stack = staged_stack(tmp_path)
    try:
        sdk = _Sdk(stack, tmp_path, QUOTE)
        with pytest.raises(ValueError, match='Invalid execution spec'):
            sdk.propose('BUY', spec)
        assert sdk.stored() == [], label
    finally:
        stack.close()


@pytest.mark.parametrize('symbol', ['', '   ', None])
def test_propose_refuses_a_proposal_with_no_symbol(tmp_path, symbol):
    stack = staged_stack(tmp_path)
    try:
        sdk = _Sdk(stack, tmp_path, QUOTE)
        with pytest.raises(ValueError, match='symbol is required'):
            sdk.mmr.propose(symbol, 'BUY', quantity=37, metadata={'con_id': audit().conId})
        assert sdk.stored() == []
    finally:
        stack.close()


def test_what_propose_accepts_the_server_places(tmp_path):
    """One spec through both doors: stored by propose, then placed by the server with its legs."""
    stack = staged_stack(tmp_path, gate=True)
    try:
        sdk = _Sdk(stack, tmp_path, QUOTE)
        sdk.propose('BUY', RIGHT_SIDE_MARKET)
        (stored,) = sdk.stored()
        result = asyncio.run(stack.api.place_expressive_order(
            audit(), stored.action, stored.quantity, stored.execution.to_dict(), algo_name=OWNER))
        assert result.is_success(), result.error
        assert [(s.order_type, s.action, s.aux_price) for s in stack.broker.sent] == [
            ('MKT', 'BUY', None), ('STP', 'SELL', 8.25)]
    finally:
        stack.close()


# ===========================================================================
# BUG-44: the server judges a MARKET entry's legs against its own quote
# ===========================================================================

@pytest.mark.asyncio
@pytest.mark.parametrize('side, spec', [
    ('BUY', WRONG_SIDE_MARKET),
    ('BUY', {'order_type': 'MARKET', 'exit_type': 'BRACKET', 'take_profit_price': 60.0, 'stop_loss_price': 50.0}),
    ('SELL', {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': 5.0}),
], ids=['buy-stop-above-the-market', 'buy-bracket-above-the-market', 'sell-stop-below-the-market'])
async def test_the_server_judges_a_market_entry_against_its_own_quote(tmp_path, side, spec):
    """AUDIT is quoted 9.98 / 10.02 (last 10.00) by the server's own snapshot, which it reads
    moments later to value the order. BUY 37 MARKET with a stop at 50: until 2026-12 the entry
    and a SELL STP at 50 were both placed - a round trip at market for a raw RPC caller, or
    for a proposal whose market moved through its stop before it was approved."""
    stack = staged_stack(tmp_path, gate=True)
    try:
        result = await stack.api.place_expressive_order(audit(), side, 37, dict(spec), algo_name=OWNER)
        assert not result.is_success() and 'Invalid execution spec' in str(result.error)
        assert stack.broker.sent == []
    finally:
        stack.close()


# ===========================================================================
# BUG-247: a position that was not read is not judged against the quote
# ===========================================================================
#
# The judgement of a MARKET entry against the quote is for an entry the server has READ as
# opening. One that is "opening" only because its position could not be read may be a close,
# and the server said it would leave such an order as it was before it had that judgement.
# "Read" means the read returned a finite number. The design sketched it as "the read did
# not answer None" - and the reader answers None only when the read RAISES: a position row
# whose size is not a number makes the sum not-a-number, which is not None, so that order
# would have been judged and refused. Four cells, a MARKET entry with a stop the market is
# through: the row is not a number / the read raises, for a currency pair / for a stock. Each
# is handled as it was before the server judged a MARKET entry at all. (The LIMIT rule and
# the inverted bracket, which need no quote, do judge such an entry: further up.)

_NOT_READ = ['the-position-is-not-a-number', 'the-read-fails']
_MARKET_ENTRY_WITH_A_STOP = {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS'}


@pytest.mark.asyncio
@pytest.mark.parametrize('side, stop', [('BUY', 1.4975), ('SELL', 1.0525)], ids=['buy', 'sell'])
@pytest.mark.parametrize('how', _NOT_READ)
async def test_a_market_entry_on_a_pair_whose_position_was_not_read_goes_out_with_its_stop(
        tmp_path, how, side, stop):
    """20,000 EURUSD at market against 50,000 held on the other side - a close, if the server
    could know. EURUSD is quoted 1.0998 / 1.1002, last 1.1001, and the stop is through all of
    it. A pair has no size cap: beside a position that is not a number the entry and its stop
    are sent, as before the judgement against the quote existed. Refused FOR ITS STOP here, an
    order that may be a close would be refused on a judgement the server said it would not
    make.

    Where the read FAILS the order is no longer sent: since the owner's answer of 2026-12-15
    a currency-pair order is refused while its position cannot be read ("Refuse, as for
    stocks ... a forex close typed as a plain sell is refused during a failed read"). What
    this property holds there is the reason: it is refused for the POSITION, and its stop is
    still not judged against the quote."""
    sign = 1 if side == 'BUY' else -1
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    try:
        pair = _eurusd()
        broker.quote(pair, bid=1.0998, ask=1.1002, last=1.1001)
        _the_server_cannot_read_the_position_of(stack, pair, how, really_held=-sign * 50_000, cost=1.08)
        result = await stack.api.place_expressive_order(
            pair, side, 20_000, {**_MARKET_ENTRY_WITH_A_STOP, 'stop_loss_price': stop},
            algo_name=OWNER, client_intent_id='not-read')
        if how in _THE_READ_FAILS:
            assert not result.is_success()
            assert _REFUSED_FOR_THE_POSITION in str(result.error) and _REFUSED_FOR_THE_LEG not in str(result.error)
            assert broker.sent == [] and broker.cancels == []
            row = stack.journal('not-read')
            assert row['status'] == 'REJECTED' and row['orders'] == [] and result.not_submitted is True
            return
        assert result.is_success(), result.error
        entry, leg = broker.sent
        assert (entry.con_id, entry.order_type, entry.action, entry.quantity, entry.parent_id) == (
            pair.conId, 'MKT', side, 20_000.0, 0)
        assert (leg.con_id, leg.order_type, leg.action, leg.quantity, leg.aux_price, leg.parent_id) == (
            pair.conId, 'STP', 'SELL' if side == 'BUY' else 'BUY', 20_000.0, stop, entry.order_id)
        assert broker.cancels == []
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('side, stop', [('BUY', 1.4975), ('SELL', 1.0525)], ids=['buy', 'sell'])
async def test_the_same_market_entry_on_a_pair_whose_position_was_read_is_refused_for_its_stop(
        tmp_path, side, stop):
    """The control of the cells above: nothing held and the read answers. The entry opens,
    the server knows it, and the stop the market is through is what it is refused for."""
    stack = staged_stack(tmp_path, gate=True)
    broker = stack.broker
    try:
        pair = _eurusd()
        broker.quote(pair, bid=1.0998, ask=1.1002, last=1.1001)
        result = await stack.api.place_expressive_order(
            pair, side, 20_000, {**_MARKET_ENTRY_WITH_A_STOP, 'stop_loss_price': stop},
            algo_name=OWNER, client_intent_id='read')
        assert not result.is_success() and str(result.error).startswith('Invalid execution spec: ')
        assert broker.sent == [] and broker.cancels == []
        row = stack.journal('read')
        assert row['status'] == 'REJECTED' and row['orders'] == [] and result.not_submitted is True
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('side, stop', [('BUY', 50.0), ('SELL', 5.0)], ids=['buy', 'sell'])
@pytest.mark.parametrize('how', _NOT_READ)
async def test_a_market_entry_on_a_stock_whose_position_was_not_read_is_refused_in_the_gates_words(
        tmp_path, how, side, stop):
    """37 AUDIT at market against 100 held on the other side, quoted 9.98 / 10.02, last 10.00.
    The size cap cannot be evaluated on a position that was not read, and the gate refuses the
    open for that, in its own words, as it did before. Not as an invalid spec: the stop was
    not judged, and an operator is not told that the stop is what is wrong with a close."""
    sign = 1 if side == 'BUY' else -1
    stack = staged_stack(tmp_path, held=-sign * 100, gate=True)
    broker = stack.broker
    try:
        _the_server_cannot_read_the_position_of(stack, audit(), how, really_held=-sign * 100, cost=10.0)
        result = await stack.api.place_expressive_order(
            audit(), side, 37, {**_MARKET_ENTRY_WITH_A_STOP, 'stop_loss_price': stop},
            algo_name=OWNER, client_intent_id='not-read')
        assert not result.is_success()
        assert 'Invalid execution spec' not in str(result.error)
        assert str(result.error).startswith('Risk gate:'), result.error
        assert broker.sent == [] and broker.cancels == []
        row = stack.journal('not-read')
        assert row['status'] == 'REJECTED' and row['orders'] == [] and result.not_submitted is True
    finally:
        stack.close()


# ===========================================================================
# BUG-248: a close the broker has not reported yet, and a last trade that is stale
# ===========================================================================
#
# AS FOUND, said so that it is not read as a rule somebody chose. The reference a MARKET
# entry is judged against is the last trade when there is one, and a last trade has no age.
# The broker reports an execution before the position it creates: for a moment 100 shares
# just bought still read 0, and a SELL of them is, for the server, the opening of a short.
# In that window an order that really closes the holding is refused when its stop is sound
# against the bid and the ask and on the wrong side of a stale last trade - where, until the
# server judged a MARKET entry against the quote, the sell and a resting stop were placed.
# The change that brought the judgement said of every order it newly refuses that it "is a
# close plus a child that reverses it at once". Not this one: the buy stop at 14 rests above
# a market of 13.4 / 13.6.
#
# The server cannot know better (it classifies on the position it reads), the rule is the
# one pinned above for the proposal door, and neither is changed here. The way out is the
# same order without its stop leg (stated with the refusal, on the same book), or
# `mmr close`. The order is an exit again, and goes out whole, the moment the position is
# reported: stated last.

_STOP_SOUND_AGAINST_BID_AND_ASK = [
    # side, the last trade (stale), the stop, what the refusal says of it
    ('SELL', 15.0, 14.0, 'stop_loss_price 14 is at or below the current price 15 for a SELL'),
    ('BUY', 12.0, 13.0, 'stop_loss_price 13 is at or above the current price 12 for a BUY'),
]


@pytest.mark.asyncio
@pytest.mark.parametrize('side, stale, stop, said', _STOP_SOUND_AGAINST_BID_AND_ASK, ids=['sell', 'buy'])
async def test_a_close_the_broker_has_not_reported_yet_is_refused_for_a_stop_beyond_a_stale_last_trade(
        tmp_path, side, stale, stop, said):
    """AUDIT is quoted 13.4 / 13.6. 100 were just bought (sold) and the position still reads
    0. SELL (BUY) 100 at market with a stop at 14 (13): on its side of the bid and of the
    ask, and beyond a last trade of 15 (12) that the market has left."""
    other_side = 'BUY' if side == 'SELL' else 'SELL'
    with_the_stop = {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': stop}

    # refused: nothing sent, cancelled or reserved, and the reply names the price it judged
    # against - the last trade, not the bid, the ask or their midpoint
    stack = staged_stack(tmp_path / 'stale', gate=True)
    broker = stack.broker
    try:
        broker.quote(audit(), bid=13.4, ask=13.6, last=stale)
        result = await stack.api.place_expressive_order(
            audit(), side, 100, dict(with_the_stop), algo_name=OWNER, client_intent_id='stale')
        assert not result.is_success()
        assert str(result.error).startswith('Invalid execution spec: ') and said in result.error
        assert broker.sent == [] and broker.cancels == []
        row = stack.journal('stale')
        assert row['status'] == 'REJECTED' and row['orders'] == [] and result.not_submitted is True

        # the way out, on the same book at the same quote: the same order without its stop leg
        bare = await stack.api.place_expressive_order(
            audit(), side, 100, {'order_type': 'MARKET'}, algo_name=OWNER, client_intent_id='bare')
        assert bare.is_success(), bare.error
        (only,) = broker.sent
        assert (only.order_type, only.action, only.quantity, only.parent_id, only.transmit) == (
            'MKT', side, 100.0, 0, True)
    finally:
        stack.close()

    # the twin: a last trade inside the quote, and the same order is placed with its stop
    stack = staged_stack(tmp_path / 'fresh', gate=True)
    broker = stack.broker
    try:
        broker.quote(audit(), bid=13.4, ask=13.6, last=13.5)
        result = await stack.api.place_expressive_order(
            audit(), side, 100, dict(with_the_stop), algo_name=OWNER, client_intent_id='fresh')
        assert result.is_success(), result.error
        assert [(s.order_type, s.action, s.quantity, s.aux_price, s.parent_id != 0) for s in broker.sent] == [
            ('MKT', side, 100.0, None, False), ('STP', other_side, 100.0, stop, True)]
    finally:
        stack.close()


@pytest.mark.asyncio
@pytest.mark.parametrize('side, stale, stop, said', _STOP_SOUND_AGAINST_BID_AND_ASK, ids=['sell', 'buy'])
async def test_once_the_position_is_reported_the_same_order_is_a_close_and_goes_out_whole(
        tmp_path, side, stale, stop, said):
    """The same quote, the same stale last trade, the same order - and the 100 are reported.
    It is an exit: ONE order, its legs dropped, no quote asked for, nothing refused."""
    stack = staged_stack(tmp_path, held=100 if side == 'SELL' else -100, gate=True)
    broker = stack.broker
    try:
        broker.quote(audit(), bid=13.4, ask=13.6, last=stale)
        result = await stack.api.place_expressive_order(
            audit(), side, 100, {'order_type': 'MARKET', 'exit_type': 'STOP_LOSS', 'stop_loss_price': stop},
            algo_name=OWNER, client_intent_id='reported')
        assert result.is_success(), result.error
        (only,) = broker.sent
        assert (only.order_type, only.action, only.quantity, only.parent_id, only.transmit) == (
            'MKT', side, 100.0, 0, True)
        assert broker.working() == [only] and broker.cancels == []
        assert stack.trader.client.get_snapshot.await_count == 0
        assert stack.journal('reported')['status'] == 'SUBMITTED'
    finally:
        stack.close()


# ===========================================================================
# BUG-246: IBKR's "no value" number is not the price or the distance of an opening entry's leg
# ===========================================================================
#
# Added 2026-12-15; nothing above this line was changed. ib_async's UNSET_DOUBLE
# (sys.float_info.max, 1.797e308) is finite and positive, so "must be finite and positive"
# let it through as a stop, a target or a trailing distance, and the order builder then turns
# it into "no value": SELL 100 LMT 11 from flat with that trailing AMOUNT was answered as
# placed, with a BUY trail that stated no distance; with that STOP the entry was previewed
# for margin, staged and rolled back. Where the legs of an OPENING entry are judged
# (``validate`` given a side) a value of 1e300 or more - the bound the tree already reads as
# "could not be read" - in a field the stated exit type USES is refused, the field named.
# Never by the side-less validation (it also runs for a closing entry, whose legs are
# dropped), never by ``exit_geometry_errors`` (it refuses only a leg on the wrong side), and
# never for a field the exit type does not use.

_NO_VALUE = sys.float_info.max
_UNREADABLE = st.floats(min_value=1e300, max_value=_NO_VALUE, allow_nan=False, allow_infinity=False)
_USABLE = st.floats(min_value=0.01, max_value=math.nextafter(1e300, 0.0), allow_nan=False, allow_infinity=False)

# (exit type, the field under test, what it is, the rest of a spec that is sound on the side named)
_NO_VALUE_LEGS = {
    'sell-limit-stop': ('SELL', 'stop_loss_price', 'price',
                        dict(order_type='LIMIT', limit_price=11.0, exit_type='STOP_LOSS')),
    'sell-market-stop': ('SELL', 'stop_loss_price', 'price', dict(order_type='MARKET', exit_type='STOP_LOSS')),
    'buy-bracket-target': ('BUY', 'take_profit_price', 'price',
                           dict(order_type='LIMIT', limit_price=10.0, exit_type='BRACKET', stop_loss_price=9.0)),
    'sell-bracket-stop': ('SELL', 'stop_loss_price', 'price',
                          dict(order_type='LIMIT', limit_price=11.0, exit_type='BRACKET', take_profit_price=9.0)),
    'sell-trailing-amount': ('SELL', 'trailing_stop_amount', 'distance',
                             dict(order_type='LIMIT', limit_price=11.0, exit_type='TRAILING_STOP')),
}


@pytest.mark.parametrize('case', list(_NO_VALUE_LEGS))
@_SETTINGS
@given(value=st.one_of(st.just(_NO_VALUE), st.just(1e300), _UNREADABLE))
def test_a_leg_value_of_1e300_or_more_is_refused_for_an_opening_entry_and_only_with_a_side(case, value):
    side, field, kind, rest = _NO_VALUE_LEGS[case]
    spec = ExecutionSpec(**rest, **{field: value})
    # on the right side of the entry: the wrong-side rule has nothing to say, before as after
    assert exit_geometry_errors(
        side, spec.order_type, spec.limit_price, spec.exit_type, take_profit_price=spec.take_profit_price,
        stop_loss_price=spec.stop_loss_price, trailing_stop_percent=spec.trailing_stop_percent,
        trailing_stop_amount=spec.trailing_stop_amount) == []
    # the side-less validation - the one a closing entry meets - does not know the rule
    assert spec.validate() == []
    (reason,) = spec.validate(action=side)
    assert reason.startswith(f'{field} ') and f'is not a {kind}' in reason


@pytest.mark.parametrize('case', list(_NO_VALUE_LEGS))
@_SETTINGS
@given(value=_USABLE, quote=st.one_of(st.none(), _PRICES))
def test_below_1e300_the_legs_of_an_opening_entry_are_judged_for_their_side_and_nothing_else(case, value, quote):
    """The rule adds nothing below its bound: with a side, a structurally valid spec is
    refused for exactly what ``exit_geometry_errors`` refuses it for."""
    side, field, _, rest = _NO_VALUE_LEGS[case]
    spec = ExecutionSpec(**rest, **{field: value})
    assert spec.validate(action=side, reference_price=quote) == exit_geometry_errors(
        side, spec.order_type, spec.limit_price, spec.exit_type, take_profit_price=spec.take_profit_price,
        stop_loss_price=spec.stop_loss_price, trailing_stop_percent=spec.trailing_stop_percent,
        trailing_stop_amount=spec.trailing_stop_amount, reference_price=quote)


@_SETTINGS
@given(side=_SIDES, exit_type=st.sampled_from(EXIT_TYPES), stray=_UNREADABLE,
       fields=st.sets(st.sampled_from(PRICE_FIELDS[1:])))
def test_a_field_the_stated_exit_type_does_not_use_is_never_refused_for_its_number(side, exit_type, stray, fields):
    """An order with no exit legs and a stray trailing amount, a stop-loss with a stray
    target: the field is never placed, and the order is judged as if it were not there."""
    used = {'NONE': (), 'BRACKET': ('take_profit_price', 'stop_loss_price'), 'STOP_LOSS': ('stop_loss_price',),
            'TRAILING_STOP': ('trailing_stop_amount',)}[exit_type]
    sound = dict(order_type='LIMIT', limit_price=10.0, exit_type=exit_type)
    if exit_type in ('BRACKET', 'STOP_LOSS'):
        sound['stop_loss_price'] = 9.0 if side == 'BUY' else 11.0
    if exit_type == 'BRACKET':
        sound['take_profit_price'] = 11.0 if side == 'BUY' else 9.0
    if exit_type == 'TRAILING_STOP':
        sound['trailing_stop_amount'] = 0.5
    strays = {field: stray for field in fields if field not in used and field != 'trailing_stop_percent'}
    assert ExecutionSpec(**sound).validate(action=side) == []
    assert ExecutionSpec(**sound, **strays).validate(action=side) == []


_NO_VALUE_SERVER = settings(max_examples=25, deadline=None,
                            suppress_health_check=[HealthCheck.too_slow, HealthCheck.function_scoped_fixture])


@pytest.mark.parametrize('case', list(_NO_VALUE_LEGS))
@_NO_VALUE_SERVER
@given(value=st.one_of(st.just(_NO_VALUE), _UNREADABLE), quantity=st.integers(min_value=1, max_value=200))
def test_the_server_asks_the_broker_nothing_for_an_opening_entry_whose_leg_is_the_no_value_number(
        case, value, quantity):
    """No margin preview, no quote, nothing staged or sent - and the reply says so."""
    side, field, _, rest = _NO_VALUE_LEGS[case]

    async def place(directory):
        stack = staged_stack(directory, gate=True)                         # flat: the entry opens
        try:
            result = await stack.api.place_expressive_order(
                audit(), side, quantity, {**rest, field: value}, algo_name=OWNER, client_intent_id='no-value')
            assert not result.is_success()
            assert str(result.error).startswith('Invalid execution spec: ') and field in str(result.error)
            assert stack.trader.check_order_margin.await_count == 0
            assert stack.trader.client.get_snapshot.await_count == 0
            assert stack.broker.sent == [] and stack.broker.cancels == []
            row = stack.journal('no-value')
            assert row['status'] == 'REJECTED' and row['orders'] == [] and result.not_submitted is True
        finally:
            stack.close()

    with tempfile.TemporaryDirectory() as directory:
        asyncio.run(place(Path(directory)))


@pytest.mark.parametrize('case', list(_NO_VALUE_LEGS))
@_NO_VALUE_SERVER
@given(value=st.one_of(st.just(_NO_VALUE), _UNREADABLE), held=st.integers(min_value=1, max_value=500),
       part=st.integers(min_value=1, max_value=100))
def test_the_server_never_refuses_a_closing_entry_for_the_number_its_legs_carry(case, value, held, part):
    """The same specs on an entry that reduces the live position: placed, as ONE order of
    the size asked - the legs are dropped, so there is no leg to state no price."""
    side, field, _, rest = _NO_VALUE_LEGS[case]
    quantity = max(1, held * part // 100)
    with tempfile.TemporaryDirectory() as directory:
        result, broker, row = asyncio.run(_place(
            Path(directory), held if side == 'SELL' else -held, side, quantity, {**rest, field: value}))
    assert result.is_success(), result.error
    (only,) = broker.sent
    assert (only.action, only.quantity, only.parent_id, only.transmit) == (side, float(quantity), 0, True)
    assert only.order_type == ('MKT' if rest['order_type'] == 'MARKET' else 'LMT')
    assert row['status'] == 'SUBMITTED' and broker.cancels == []


@pytest.mark.parametrize('case', list(_NO_VALUE_LEGS))
def test_propose_stores_no_opening_proposal_whose_leg_is_the_no_value_number_and_stores_a_closing_one(
        tmp_path, case):
    side, field, _, rest = _NO_VALUE_LEGS[case]
    spec = {**rest, field: _NO_VALUE}
    flat = staged_stack(tmp_path / 'flat')
    try:
        sdk = _Sdk(flat, tmp_path / 'flat', {'last': 10.0, 'bid': 9.98, 'ask': 10.02})
        with pytest.raises(ValueError) as refused:
            sdk.propose(side, spec)
        assert str(refused.value).startswith('Invalid execution spec: ') and field in str(refused.value)
        assert sdk.stored() == []
    finally:
        flat.close()
    holding = staged_stack(tmp_path / 'holding', held=100 if side == 'SELL' else -100)
    try:
        sdk = _Sdk(holding, tmp_path / 'holding', {'last': 10.0, 'bid': 9.98, 'ask': 10.02})
        sdk.propose(side, spec)                                            # its legs will never be placed
        assert len(sdk.stored()) == 1
    finally:
        holding.close()
