"""What the loop's monitor may be asked to watch: ``track_position``'s domain. (BUG-100, fix unit U18)

``track_position(symbol, side, entry, qty, stop_pct=None, add_pct=None)`` documents
a ticker, "LONG" or "SHORT", an entry price, a quantity, a stop-loss "as negative
%" and a target "as positive %". Until the repair it stored whatever it was given:
``'buy'`` (read as a SHORT on every later check, so a 4% rise was a STOP-LOSS), an
entry of 0 (ZeroDivisionError out of the monitor), a quantity of 0.4 (stored as 0),
a stop of +1.5.

Stated here:

* the refusal table - for each argument, every way out of its domain: ValueError
  that names the argument and the value; nothing is stored, and a position already
  tracked under that symbol stays exactly as it was;
* the other side - what IS in the domain is stored as it always was (the side
  upper-cased, the numbers as floats, whole shares truncated), so that no call
  that worked before, and should, stopped working. Two things about the quantity
  are new and are listed apart: less than one share is stored as it is and not as
  0, and a quantity typed as text is read as the number it spells;
* both at once, for every combination (Hypothesis): a call is accepted exactly
  when every argument is in its domain;
* the calls the skill's own documents show are accepted - read from the documents.
"""
from __future__ import annotations

import asyncio
import re
from decimal import Decimal
from fractions import Fraction

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

from agent_surface_harness import (ENGINE_PATH, REPO, load_loop_engine, no_role_from_the_shell,  # noqa: F401
                                   nothing_leaves_the_process)

_SETTINGS = settings(max_examples=400, deadline=None)

SOUND = dict(symbol='BHP', side='LONG', entry=50.15, qty=350, stop_pct=-1.5, add_pct=2.0)
STORED = {'side': 'LONG', 'entry': 50.15, 'qty': 350, 'stop_pct': -1.5, 'add_pct': 2.0}


def _engine():
    return load_loop_engine()


def _track(engine, **arguments):
    asyncio.run(engine.TradingLoop.track_position(**arguments))


def _tracked(engine) -> dict:
    return engine.TradingLoop._state['tracked_positions']


# --------------------------------------------------------------------------- the refusal table

NAN, INF = float('nan'), float('inf')

# For each argument, everything that is outside its documented domain. A bool is in
# every numeric list on purpose: float(True) is 1.0, and True is not a price, a
# number of shares or a percentage.
OUTSIDE = {
    'symbol': ['', None, 265598, 4.5, True, ['BHP'], ('BHP',), b'BHP', {'symbol': 'BHP'}],
    'side': ['buy', 'sell', 'BUY', 'SELL', 'B', 'S', 'L', '', ' ', 'long ', ' LONG', 'LONG\n', 'LONGS', 'SHORTS',
             'L O N G', 'short sell', 'LONG/SHORT', 'FLAT', None, 1, 0, True, False, ['LONG'], ('LONG',), b'LONG'],
    'entry': [0, 0.0, -0.0, -50.15, -1, -1e-9, NAN, INF, -INF, None, True, False, 'fifty', '', 'n/a', 'nan', 'inf',
              '-50.15', '0', [], [50.15], (50.15,), {}, {'price': 50.15}, 10 ** 400, b'x'],
    'qty': [0, 0.0, -0.0, -350, -1, -0.4, NAN, INF, -INF, None, True, False, 'lots', '', 'nan', 'inf', '-350', '0',
            '0.0', [], [350], (350,), {}, 10 ** 400],
    # None is not here: for the two thresholds it means "the configured default".
    'stop_pct': [0, 0.0, -0.0, 1.5, 0.1, 1e-9, 100, NAN, INF, -INF, True, False, 'tight', '', 'nan', '-inf', '1.5', '0',
                 [], [-1.5], {}],
    'add_pct': [0, 0.0, -0.0, -2.0, -0.1, -1e-9, -100, NAN, INF, -INF, True, False, 'wide', '', 'nan', 'inf', '-2.0',
                '0', [], [2.0], {}],
}
REFUSALS = [(argument, value) for argument, values in OUTSIDE.items() for value in values]


@pytest.mark.parametrize('argument,value', REFUSALS, ids=[f'{argument}={value!r}'[:60] for argument, value in REFUSALS])
def test_a_value_outside_the_domain_is_refused_by_name_and_nothing_is_stored(argument, value):
    """Each argument, each way out: ValueError - not AttributeError for a side that
    is no text, not OverflowError for an infinite quantity - whose message names the
    argument and shows the value. The watchlist is as it was: empty when it was
    empty, and with the earlier record of that symbol untouched when there was one."""
    engine = _engine()
    with pytest.raises(ValueError) as refused:
        _track(engine, **{**SOUND, argument: value})
    assert type(refused.value) is ValueError
    message = str(refused.value)
    assert message.startswith(f'track_position: {argument} must be ') and message.endswith(f', got {value!r}')
    assert _tracked(engine) == {}

    _track(engine, **SOUND)                                   # now with something to lose
    _track(engine, **{**SOUND, 'symbol': 'PLS', 'side': 'short', 'entry': 4.58, 'qty': 3800})
    before = {symbol: dict(record) for symbol, record in _tracked(engine).items()}
    kept = _tracked(engine)['BHP']
    with pytest.raises(ValueError):
        _track(engine, **{**SOUND, argument: value})
    assert _tracked(engine) == before and _tracked(engine)['BHP'] is kept
    assert list(_tracked(engine)) == ['BHP', 'PLS']


def test_the_first_argument_outside_its_domain_is_the_one_named():
    """Everything wrong at once: one refusal, naming the symbol; put the symbol
    right and it names the side - and so on down the signature."""
    wrong = dict(symbol='', side='buy', entry=0, qty=0, stop_pct=0, add_pct=0)
    for argument in ('symbol', 'side', 'entry', 'qty', 'stop_pct', 'add_pct'):
        with pytest.raises(ValueError, match=f'^track_position: {argument} must be '):
            _track(_engine(), **wrong)
        wrong[argument] = SOUND[argument]
    engine = _engine()
    _track(engine, **wrong)
    assert _tracked(engine) == {'BHP': STORED}


@pytest.mark.parametrize('default,value', [('monitor_stop_pct', 1.5), ('monitor_stop_pct', 0), ('monitor_stop_pct', None),
                                           ('monitor_add_pct', -2.0), ('monitor_add_pct', 0), ('monitor_add_pct', 'x')])
def test_a_configured_default_that_is_outside_the_domain_is_refused_like_a_value_that_was_typed(default, value):
    """The thresholds a call leaves out come from the configuration. A configured
    stop of +1.5 is as wrong as a typed one: nothing is tracked with it, and the
    refusal shows the value that was used."""
    engine = _engine()
    engine.TradingLoop.config[default] = value
    argument = default[len('monitor_'):]
    with pytest.raises(ValueError, match=f'^track_position: {argument} must be ') as refused:
        _track(engine, symbol='BHP', side='LONG', entry=50.15, qty=350)
    assert str(refused.value).endswith(f', got {value!r}') and _tracked(engine) == {}
    _track(engine, symbol='BHP', side='LONG', entry=50.15, qty=350, **{argument: SOUND[argument]})   # typed: accepted
    assert list(_tracked(engine)) == ['BHP']


def test_what_is_printed_is_the_confirmation_as_before_and_nothing_for_a_refusal(capsys):
    """The one line ``track_position`` prints for the agent - the call as it was
    typed - is unchanged; a refused call prints nothing (the ValueError says it)."""
    engine = _engine()
    _track(engine, symbol='BHP', side='long', entry='50.15', qty=350.9)
    assert capsys.readouterr().out == '[Position Monitor] Tracking BHP long 350.9@50.15 (stop: -1.5%, add: 2.0%)\n'
    with pytest.raises(ValueError):
        _track(engine, symbol='BHP', side='buy', entry=50.15, qty=350)
    assert capsys.readouterr().out == ''


def test_the_module_level_function_refuses_in_the_same_words():
    engine = _engine()
    with pytest.raises(ValueError) as refused:
        asyncio.run(engine.track_position('BHP', 'buy', 50.15, 350))
    assert str(refused.value) == "track_position: side must be 'LONG' or 'SHORT', got 'buy'"
    assert _tracked(engine) == {}


# --------------------------------------------------------------------------- what is in the domain is stored as ever

# (the argument, the value, what the record holds for it)
#
# AS EVER: every row of this table gave this very record before the repair as
# well (the table was run against the tree the repair started from).
AS_EVER = [
    ('symbol', 'BHP', None), ('symbol', 'BRK B', None), ('symbol', '0700', None), ('symbol', 'bhp', None),
    ('side', 'LONG', 'LONG'), ('side', 'SHORT', 'SHORT'), ('side', 'long', 'LONG'), ('side', 'short', 'SHORT'),
    ('side', 'Long', 'LONG'), ('side', 'sHoRt', 'SHORT'),
    ('entry', 50.15, 50.15), ('entry', 50, 50.0), ('entry', '50.15', 50.15), ('entry', ' 50.15 ', 50.15),
    ('entry', 1e-9, 1e-9), ('entry', 1e12, 1e12), ('entry', Decimal('50.15'), 50.15), ('entry', Fraction(201, 4), 50.25),
    ('qty', 350, 350), ('qty', 1, 1), ('qty', 1.0, 1), ('qty', 350.9, 350), ('qty', 1.999, 1), ('qty', '350', 350),
    ('qty', Decimal('350.9'), 350), ('qty', 10 ** 17 + 1, 10 ** 17 + 1), ('qty', 2 ** 70, 2 ** 70),
    ('qty', 1e22, 10 ** 22),
    ('stop_pct', -1.5, -1.5), ('stop_pct', -1, -1.0), ('stop_pct', '-1.5', -1.5), ('stop_pct', -1e-9, -1e-9),
    ('stop_pct', -100, -100.0), ('stop_pct', -250.0, -250.0),
    ('add_pct', 2.0, 2.0), ('add_pct', 2, 2.0), ('add_pct', '2.0', 2.0), ('add_pct', 1e-9, 1e-9), ('add_pct', 1000, 1000.0),
]
# NEW with the repair, both about the quantity and nothing else:
#  * less than one share is kept as the quantity. It used to be truncated like any
#    other and stored as 0 ("LONG 0@50000.00");
#  * a quantity typed as text is read as the number it spells, like the entry and
#    the thresholds always were. Text with a fraction or an exponent used to end in
#    int()'s own ValueError ("invalid literal for int()"), while the same number as
#    a float, and "350", were taken.
NEW = [
    ('qty', 0.4, 0.4), ('qty', 0.999, 0.999), ('qty', 1e-6, 1e-6), ('qty', Fraction(1, 4), 0.25),
    ('qty', '0.4', 0.4), ('qty', '350.9', 350), ('qty', '1e3', 1000),
]
INSIDE = AS_EVER + NEW


@pytest.mark.parametrize('argument,value,stored', INSIDE,
                         ids=[f'{argument}={value!r}'[:60] for argument, value, _ in INSIDE])
def test_a_value_inside_the_domain_is_stored_as_the_record_it_always_made(argument, value, stored):
    """The record is the one this function has always written for such a call: the
    side in capitals, the price and the thresholds as floats, whole shares as an int
    (truncated toward zero, and exact however large the number). The rows under NEW
    are the two things that changed."""
    engine = _engine()
    _track(engine, **{**SOUND, argument: value})
    symbol = value if argument == 'symbol' else 'BHP'
    expected = STORED if argument == 'symbol' else {**STORED, argument: stored}
    assert _tracked(engine) == {symbol: expected}
    record = _tracked(engine)[symbol]
    assert [type(record[name]) for name in ('side', 'entry', 'stop_pct', 'add_pct')] == [str, float, float, float]
    assert type(record['qty']) is (float if record['qty'] < 1 else int)


def test_tracking_a_symbol_again_replaces_its_record_and_no_other():
    engine = _engine()
    _track(engine, **SOUND)
    _track(engine, symbol='PLS', side='SHORT', entry=4.58, qty=3800)
    _track(engine, symbol='BHP', side='short', entry=51.0, qty=200, stop_pct=-3.0, add_pct=4.0)
    assert _tracked(engine) == {'BHP': {'side': 'SHORT', 'entry': 51.0, 'qty': 200, 'stop_pct': -3.0, 'add_pct': 4.0},
                                'PLS': {'side': 'SHORT', 'entry': 4.58, 'qty': 3800, 'stop_pct': -1.5, 'add_pct': 2.0}}


def test_a_fraction_of_a_share_is_watched_and_reported_as_the_fraction():
    """0.4 of a share (or of a coin) at 50,000: tracked, judged, and the alert says
    0.4 - not "LONG 0@50000.00", which is what a truncated quantity reads as."""
    engine = load_loop_engine(helpers=_Answers({'data': [{'symbol': 'BTC', 'last': 48_000.0}]}))
    _track(engine, symbol='BTC', side='LONG', entry=50_000.0, qty=0.4)
    assert asyncio.run(engine.TradingLoop._check_tracked_positions()) == [
        'STOP-LOSS BTC: LONG 0.4@50000.00, now 48000.00 (-4.00%). Threshold: -1.5%. Consider closing.']


class _Answers:
    def __init__(self, batch):
        self.batch = batch

    async def snapshots_batch(self, symbols, exchange='', currency=''):
        return self.batch


# --------------------------------------------------------------------------- accepted exactly when in the domain

def _number(value):
    """What the documentation calls a number, as a float - or None: an int or a
    float that is not a bool, or text that spells one; finite."""
    if isinstance(value, bool) or not isinstance(value, (int, float, str)):
        return None
    try:
        number = float(value)
    except (ValueError, OverflowError):
        return None
    return number if number == number and number not in (INF, -INF) else None


def _record_owed(symbol, side, entry, qty, stop_pct, add_pct):
    """The record a call is owed - or None when an argument is outside its domain.
    (For the two thresholds, and only for them, None is in the domain: it means the
    configured default, -1.5 and +2.0.)"""
    stop_pct = SOUND['stop_pct'] if stop_pct is None else stop_pct
    add_pct = SOUND['add_pct'] if add_pct is None else add_pct
    entry_n, qty_n, stop_n, add_n = _number(entry), _number(qty), _number(stop_pct), _number(add_pct)
    if not (isinstance(symbol, str) and symbol != ''):
        return None
    if not (isinstance(side, str) and side.upper() in ('LONG', 'SHORT')):
        return None
    if entry_n is None or not entry_n > 0 or qty_n is None or not qty_n > 0:
        return None
    if stop_n is None or not stop_n < 0 or add_n is None or not add_n > 0:
        return None
    whole = qty if isinstance(qty, int) else int(qty_n)             # truncated toward zero; an int is itself
    return {'side': side.upper(), 'entry': entry_n, 'qty': whole if qty_n >= 1 else qty_n, 'stop_pct': stop_n,
            'add_pct': add_n}


_garbage = st.sampled_from([None, True, False, [], [1.5], {}, 'n/a', '', 'nan', 'inf', NAN, INF, -INF, 10 ** 400])
_reals = st.floats(min_value=-1e6, max_value=1e6, allow_nan=False, allow_infinity=False)
_wholes = st.integers(min_value=-10 ** 6, max_value=10 ** 6)
_any_number = st.one_of(_reals, _wholes, _wholes.map(str), _reals.map(repr),
                        st.sampled_from([0, 0.0, -0.0, 1, -1, 0.4, -0.4, 1e-9, -1e-9, '0', 2 ** 60 + 1]))
_above_zero = st.one_of(st.floats(min_value=1e-6, max_value=1e6), st.integers(min_value=1, max_value=10 ** 6),
                        st.integers(min_value=1, max_value=10 ** 6).map(str),
                        st.floats(min_value=1e-6, max_value=1e6).map(repr), st.just(2 ** 60 + 1))
_below_zero = st.one_of(st.floats(min_value=-1e6, max_value=-1e-6), st.integers(min_value=-10 ** 6, max_value=-1),
                        st.floats(min_value=-1e6, max_value=-1e-6).map(repr))
_sound_side = st.sampled_from(['LONG', 'SHORT', 'long', 'Short', 'sHORT'])
_sound_symbol = st.sampled_from(['BHP', 'PLS', 'BRK B', '0700'])
# What an argument may be when it is not known to be sound: anything.
_anything = {
    'symbol': st.one_of(_sound_symbol, st.sampled_from(['', None, 265598, ['BHP'], True, 4.5])),
    'side': st.one_of(_sound_side, st.text(max_size=6),
                      st.sampled_from(['buy', 'sell', 'long ', ' SHORT', 'LONGS', '', None, 1, True, ['LONG']])),
    **{argument: st.one_of(_any_number, _garbage) for argument in ('entry', 'qty', 'stop_pct', 'add_pct')},
}


@st.composite
def calls(draw):
    """A call whose six arguments are in the domain, with none, one, two or three of
    them replaced by anything at all - so that calls that must be accepted and calls
    that must be refused are both common."""
    call = dict(symbol=draw(_sound_symbol), side=draw(_sound_side), entry=draw(_above_zero), qty=draw(_above_zero),
                stop_pct=draw(_below_zero), add_pct=draw(_above_zero))
    for argument in draw(st.lists(st.sampled_from(sorted(call)), max_size=3, unique=True)):
        call[argument] = draw(_anything[argument])
    return call


@_SETTINGS
@given(call=calls())
def test_a_call_is_accepted_exactly_when_every_argument_is_in_its_domain(call):
    """For EVERY combination: either all six are in the domain and the record is the
    one owed, or ValueError and an untouched watchlist. No third outcome - not
    another exception, not a record with a value in it that was never checked."""
    engine = _engine()
    owed = _record_owed(**call)
    try:
        _track(engine, **call)
    except ValueError as refused:
        assert type(refused) is ValueError and str(refused).startswith('track_position: ')
        assert owed is None, f'refused although every argument is in its domain: {refused}'
        assert _tracked(engine) == {}
        return
    assert owed is not None, 'accepted although an argument is outside its domain'
    assert _tracked(engine) == {call['symbol']: owed}
    assert type(_tracked(engine)[call['symbol']]['qty']) is type(owed['qty'])


def test_the_property_above_meets_both_outcomes_often():
    """A property that says "accepted exactly when ..." is only worth its strategy
    if that produces calls that must be accepted AND calls that must be refused, in
    numbers. Counted over a fixed sample of the same strategy."""
    owed = []

    @settings(max_examples=300, deadline=None, database=None, derandomize=True)
    @given(call=calls())
    def sample(call):
        owed.append(_record_owed(**call) is not None)

    sample()
    assert owed.count(True) >= 40 and owed.count(False) >= 40, (owed.count(True), owed.count(False))


# --------------------------------------------------------------------------- the calls the documents show

_CALL = re.compile(r'^\s*await ((?:TradingLoop\.)?track_position\(".*\))\s*(?:#.*)?$')


def _documented_calls() -> list:
    """Every ``await [TradingLoop.]track_position(...)`` line of the skill's own
    documentation (SKILL.md) and of the engine's docstrings, as (where, the call)."""
    shown = []
    for path in (REPO / 'skills' / 'mmr-loop-skill' / 'SKILL.md', ENGINE_PATH):
        for number, line in enumerate(path.read_text().splitlines(), start=1):
            match = _CALL.match(line)
            if match and 'ValueError' not in line:                # an example of a REFUSAL would say so
                shown.append((f'{path.name}:{number}', match.group(1)))
    return shown


DOCUMENTED = _documented_calls()


def test_the_documents_show_these_four_calls():
    """Three in SKILL.md ("Position Tracking") and one in the engine's own docstring.
    A call that is added to either is run by the test below as well."""
    shown = [call for _, call in DOCUMENTED]
    assert len(shown) >= 4
    for call in ('TradingLoop.track_position("BHP", "LONG", entry=50.15, qty=350, stop_pct=-1.5, add_pct=2.0)',
                 'TradingLoop.track_position("PLS", "SHORT", entry=4.58, qty=3800)',
                 'track_position("BHP", "LONG", 50.15, 350)',
                 'track_position("AAPL", "LONG", 185.50, 100, stop_pct=-2.0, add_pct=3.0)'):
        assert call in shown


@pytest.mark.parametrize('where,call', DOCUMENTED, ids=[where for where, _ in DOCUMENTED])
def test_every_call_the_documents_show_is_accepted(where, call):
    """Run as written. Whatever is shown to an agent as the way to track a position
    tracks one - with the record the call describes."""
    engine = _engine()
    asyncio.run(eval(call, {'TradingLoop': engine.TradingLoop, 'track_position': engine.track_position}))
    ((symbol, record),) = _tracked(engine).items()
    assert f'"{symbol}"' in call and record['side'] in ('LONG', 'SHORT') and f'"{record["side"]}"' in call.upper()
    assert record['entry'] > 0 and record['qty'] > 0 and record['stop_pct'] < 0 < record['add_pct']


@pytest.mark.parametrize('arguments,stored', [
    (('BHP', 'Long', 50.15, 350), STORED),                                      # the spelling upper-casing repairs
    (('BHP', 'short', 50.15, 350), {**STORED, 'side': 'SHORT'}),
    (('PLS', 'SHORT', 4.58, 3800, -3.0, 3.5), {'side': 'SHORT', 'entry': 4.58, 'qty': 3800, 'stop_pct': -3.0, 'add_pct': 3.5}),
    (('BHP', 'LONG', '50.15', '350'), STORED),                                  # numbers typed as text
], ids=['Long', 'short', 'a short with its own thresholds', 'text for the numbers'])
def test_four_calls_that_worked_before_and_still_do(arguments, stored):
    engine = _engine()
    asyncio.run(engine.track_position(*arguments))
    assert _tracked(engine) == {arguments[0]: stored}
