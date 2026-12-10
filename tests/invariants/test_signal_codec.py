"""What a strategy returns in its child process is what the parent acts on - or nothing.

A strategy's ``Signal`` crosses a pipe as JSON (``trader/trading/signal_codec.py``,
called from ``trader/strategy/callback_worker.py``). Three things must hold at
that boundary, and each is stated here over generated inputs:

1. **Nothing is lost or invented.** For EVERY valid signal, the parent rebuilds
   exactly the signal the strategy built - its instrument, its size, and its
   exit rule (``close_by_time``, ``max_hold_bars``). A flatten-by-time rule
   that does not survive the pipe leaves a position with no exit but its
   disaster stop.
2. **A number the executor cannot use never arrives.** For EVERY payload the
   parent can be handed, the result is a ``Signal`` whose probability, risk and
   quantity are real, finite numbers - or a refusal. A NaN probability is sized
   at FULL confidence by the executor (``max(0, min(1, nan))`` is 1), so "the
   worker failed" is the only safe outcome. It is refused on both sides
   independently: the child's sender raises and puts nothing on the pipe, and
   the parent will not accept it from a child that sent it all the same.
3. **A refusal names what was wrong**, and nothing but a signal's own fields is
   accepted.

The properties are stated on the codec - with one exception. What leaves the
child is written by ``callback_worker._send_json`` (every response of a child
goes through it), and the refusal of a non-finite number on the child's side is
that function's, not the codec's. So wherever a property says "the child
sends", it is that function that sends: a property that encoded the wire form
with an encoder of its own would hold whether or not the child refuses. A last
class holds the worker to the codec: ``callback_worker``'s two functions answer
exactly as the codec does, for every payload.

Two contracts the code does not keep today are pinned as ``xfail(strict)``:
``max_hold_bars`` is None or a positive whole number of bars (BUG-08), and
``close_by_time`` carries no timezone (BUG-40).
"""
import datetime as dt
import json
from dataclasses import fields, replace

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

from trader.objects import Action
from trader.strategy import callback_worker
from trader.trading import signal_codec
from trader.trading.signal_codec import (
    NUMERIC_FIELDS, first_non_finite, is_finite_number, signal_from_wire, signal_to_wire)
from trader.trading.strategy import Signal

_SETTINGS = settings(max_examples=300, deadline=None, suppress_health_check=list(HealthCheck))

# The fields of a Signal, written out: a field added to the dataclass must be a
# decision about this boundary, not something the codec picks up by itself.
SIGNAL_FIELDS = ('source_name', 'action', 'probability', 'risk', 'conid', 'quantity', 'date_time', 'metadata',
                 'max_hold_bars', 'close_by_time')

_REFUSALS = (ValueError, KeyError, TypeError, OverflowError)

_finite = st.floats(allow_nan=False, allow_infinity=False) | st.integers(min_value=-10 ** 12, max_value=10 ** 12)
_not_finite = st.sampled_from([float('nan'), float('inf'), float('-inf')])
_offsets = st.sampled_from([dt.timezone.utc, dt.timezone(dt.timedelta(hours=10)),
                            dt.timezone(dt.timedelta(hours=-5, minutes=-30))])
_json = st.recursive(
    st.none() | st.booleans() | st.integers() | st.floats(allow_nan=False, allow_infinity=False) | st.text(max_size=8),
    lambda children: st.lists(children, max_size=3) | st.dictionaries(st.text(max_size=5), children, max_size=3),
    max_leaves=6)
_any_json = st.recursive(
    st.none() | st.booleans() | st.integers() | st.floats() | st.text(max_size=8),
    lambda children: st.lists(children, max_size=3) | st.dictionaries(st.text(max_size=5), children, max_size=3),
    max_leaves=6)

_signals = st.builds(
    Signal,
    source_name=st.text(max_size=12),
    action=st.sampled_from(Action),
    probability=_finite, risk=_finite, quantity=_finite,
    conid=st.integers(min_value=0, max_value=10 ** 9),
    date_time=st.datetimes(min_value=dt.datetime(2000, 1, 1), max_value=dt.datetime(2100, 1, 1))
    | st.datetimes(min_value=dt.datetime(2000, 1, 1), max_value=dt.datetime(2100, 1, 1), timezones=_offsets),
    metadata=st.dictionaries(st.text(max_size=5), _json, max_size=3),
    max_hold_bars=st.none() | st.integers(min_value=1, max_value=10 ** 6),
    close_by_time=st.none() | st.times(),
)


class _ParentEnd:
    """The pipe as the child sees it: something to write frames to. It keeps
    every frame, so "nothing was sent" can be said of a refusal."""

    def __init__(self):
        self.frames = []

    def send_bytes(self, frame):
        self.frames.append(frame)


def _child_sends(pipe, wire):
    """One callback's result leaves the child, as it does in the worker: through
    ``callback_worker._send_json``, the child's only way to write to the pipe."""
    callback_worker._send_json(pipe, {'kind': 'result', 'signal': wire})


def _pipe(signal):
    """The child encodes and sends, the frame crosses, the parent decodes."""
    pipe = _ParentEnd()
    _child_sends(pipe, signal_to_wire(signal))
    frame, = pipe.frames
    return signal_from_wire(json.loads(frame)['signal'])


def _received(signal, **replaced):
    """What the parent is handed when the child sent ``signal`` with some fields
    replaced - including values the child's own encoder would have refused."""
    values = json.loads(json.dumps(signal_to_wire(signal), allow_nan=False))
    values.update(replaced)
    return values


def _usable(value):
    """A real, finite number - said without the function under test."""
    return type(value) in (int, float) and value == value and abs(value) != float('inf')


def _numbers_named(refusal):
    """Which of a signal's three numbers a refusal says it is about."""
    return [field for field in ('probability', 'risk', 'quantity') if field in str(refusal)]


# ---------------------------------------------------------------------------
# 1. Nothing is lost or invented.
# ---------------------------------------------------------------------------

class TestAValidSignalCrossesUnchanged:
    @_SETTINGS
    @given(_signals)
    def test_the_parent_rebuilds_exactly_the_signal_the_strategy_built(self, signal):
        assert _pipe(signal) == signal

    @_SETTINGS
    @given(_signals)
    def test_the_exit_rule_arrives_with_its_types(self, signal):
        crossed = _pipe(signal)
        assert crossed.max_hold_bars == signal.max_hold_bars
        assert type(crossed.max_hold_bars) is type(signal.max_hold_bars)
        assert crossed.close_by_time == signal.close_by_time
        assert type(crossed.close_by_time) is type(signal.close_by_time)

    @_SETTINGS
    @given(_signals)
    def test_the_wire_form_is_json_with_exactly_a_signals_fields(self, signal):
        wire = signal_to_wire(signal)
        assert set(wire) == set(SIGNAL_FIELDS)
        assert json.loads(json.dumps(wire, allow_nan=False)) == wire
        assert wire['action'] == signal.action.name and wire['date_time'] == signal.date_time.isoformat()

    def test_no_signal_is_no_signal(self):
        assert signal_to_wire(None) is None
        assert signal_from_wire(None) is None

    def test_midnight_is_a_time_of_day_and_not_no_rule(self):
        signal = Signal('s', Action.BUY, 0.6, 0.4, close_by_time=dt.time(0, 0))
        assert signal_to_wire(signal)['close_by_time'] == '00:00:00'
        assert _pipe(signal).close_by_time == dt.time(0, 0)

    def test_a_signal_has_the_fields_this_boundary_was_written_for(self):
        assert tuple(field.name for field in fields(Signal)) == (
            'source_name', 'action', 'probability', 'risk', 'conid', 'quantity', 'date_time', 'metadata',
            'max_hold_bars', 'close_by_time')
        assert NUMERIC_FIELDS == ('probability', 'risk', 'quantity')

    def test_the_parents_copy_does_not_alias_the_payload(self):
        payload = _received(Signal('s', Action.BUY, 0.6, 0.4, metadata={'k': 1}))
        before = json.dumps(payload, sort_keys=True)
        signal_from_wire(payload)
        assert json.dumps(payload, sort_keys=True) == before


# ---------------------------------------------------------------------------
# 2. A number the executor cannot use never arrives.
# ---------------------------------------------------------------------------

class TestANumberTheExecutorCannotUseNeverArrives:
    @_SETTINGS
    @given(signal=_signals, replaced=st.dictionaries(st.sampled_from(SIGNAL_FIELDS), _any_json, max_size=4))
    def test_whatever_the_payload_the_result_is_well_formed_or_a_refusal(self, signal, replaced):
        try:
            crossed = signal_from_wire(_received(signal, **replaced))
        except _REFUSALS:
            return
        assert isinstance(crossed, Signal)
        assert _usable(crossed.probability) and _usable(crossed.risk) and _usable(crossed.quantity)
        assert type(crossed.source_name) is str and type(crossed.metadata) is dict
        assert isinstance(crossed.action, Action) and isinstance(crossed.date_time, dt.datetime)
        assert crossed.close_by_time is None or isinstance(crossed.close_by_time, dt.time)

    @_SETTINGS
    @given(_any_json)
    def test_a_payload_that_is_not_a_signal_at_all_is_refused(self, payload):
        if payload is None:
            assert signal_from_wire(payload) is None
            return
        with pytest.raises(ValueError):
            signal_from_wire(payload)

    @_SETTINGS
    @given(signal=_signals, field=st.sampled_from(NUMERIC_FIELDS), value=_not_finite)
    def test_the_child_cannot_send_a_number_that_is_not_finite(self, signal, field, value):
        """Through the worker's own sender. The codec does not launder the number
        (it is still in the wire form), the sender refuses to encode it, and not
        one byte of the refused result is on the pipe."""
        pipe = _ParentEnd()
        with pytest.raises(ValueError):
            _child_sends(pipe, signal_to_wire(replace(signal, **{field: value})))
        assert pipe.frames == []

    @_SETTINGS
    @given(signal=_signals, field=st.sampled_from(NUMERIC_FIELDS),
           value=_not_finite | st.none() | st.booleans() | st.text(max_size=5) | st.lists(_finite, max_size=2))
    def test_the_parent_refuses_it_even_when_the_child_did_send_it(self, signal, field, value):
        with pytest.raises(ValueError) as refusal:
            signal_from_wire(_received(signal, **{field: value}))
        assert _numbers_named(refusal.value) == [field]

    @_SETTINGS
    @given(signal=_signals, bad=st.lists(st.sampled_from(NUMERIC_FIELDS), min_size=1, max_size=3, unique=True))
    def test_the_refusal_names_the_first_number_that_is_wrong_and_no_other(self, signal, bad):
        with pytest.raises(ValueError) as refusal:
            signal_from_wire(_received(signal, **{field: float('nan') for field in bad}))
        assert _numbers_named(refusal.value) == [next(field for field in NUMERIC_FIELDS if field in bad)]

    @pytest.mark.parametrize('field', NUMERIC_FIELDS)
    def test_a_whole_number_too_large_to_judge_is_refused(self, field):
        with pytest.raises(OverflowError):
            signal_from_wire(_received(Signal('s', Action.BUY, 0.6, 0.4), **{field: 10 ** 400}))


class TestTheNumericAdmission:
    @_SETTINGS
    @given(st.floats() | st.integers(min_value=-10 ** 30, max_value=10 ** 30))
    def test_a_number_is_admitted_exactly_when_it_is_finite(self, value):
        assert is_finite_number(value) is _usable(value)

    @pytest.mark.parametrize('value', [True, False, None, '0.5', '', [0.5], (0.5,), {'p': 0.5}, b'1', 1j,
                                       object()])
    def test_nothing_else_is_a_number(self, value):
        assert is_finite_number(value) is False

    @pytest.mark.parametrize('value', [0, 1, -1, 0.0, -0.0, 0.5, 1e308, -1e308, 5e-324, 2 ** 53 + 1])
    def test_every_ordinary_number_is(self, value):
        assert is_finite_number(value) is True

    def test_a_whole_number_beyond_the_floats_cannot_be_judged(self):
        with pytest.raises(OverflowError):
            is_finite_number(10 ** 400)

    @_SETTINGS
    @given(st.tuples(*[st.floats() | st.integers(-5, 5) | st.booleans() | st.none() | st.text(max_size=2)] * 3))
    def test_the_first_unusable_of_three_is_the_one_named(self, numbers):
        expected = next((name for name, value in zip(('probability', 'risk', 'quantity'), numbers)
                         if not _usable(value)), None)
        assert first_non_finite(*numbers) == expected

    @pytest.mark.parametrize('numbers, expected', [
        ((0.6, 0.4, 10), None), ((0, 0, 0), None),
        ((float('nan'), 0.4, 10), 'probability'), ((0.6, float('inf'), 10), 'risk'),
        ((0.6, 0.4, float('-inf')), 'quantity'), ((0.6, True, float('nan')), 'risk'),
        ((None, None, None), 'probability'), ((0.6, 0.4, '10'), 'quantity')])
    def test_examples(self, numbers, expected):
        assert first_non_finite(*numbers) == expected

    def test_a_number_after_the_first_unusable_one_is_not_judged(self):
        assert first_non_finite(float('nan'), 10 ** 400, 10 ** 400) == 'probability'
        with pytest.raises(OverflowError):
            first_non_finite(0.5, 10 ** 400, float('nan'))


# ---------------------------------------------------------------------------
# 3. Refusals: what each one is, and in what order.
# ---------------------------------------------------------------------------

BASE = Signal('orb', Action.BUY, 0.62, 0.31, conid=265598, quantity=7.0,
              date_time=dt.datetime(2026, 9, 8, 14, 30, 5), metadata={'k': [1, 2]},
              max_hold_bars=20, close_by_time=dt.time(15, 45))


class TestRefusals:
    @pytest.mark.parametrize('returned', [{'action': 'BUY'}, 'BUY', 1, 0.5, ('BUY', 0.5), [], object()])
    def test_the_child_refuses_anything_that_is_not_a_signal_and_says_what_it_got(self, returned):
        with pytest.raises(TypeError) as refusal:
            signal_to_wire(returned)
        assert type(returned).__name__ in str(refusal.value)

    @pytest.mark.parametrize('field', SIGNAL_FIELDS)
    def test_a_missing_field(self, field):
        payload = _received(BASE)
        del payload[field]
        with pytest.raises(ValueError):
            signal_from_wire(payload)

    @pytest.mark.parametrize('extra', ['order_type', 'limit_price', ''])
    def test_a_field_a_signal_does_not_have(self, extra):
        with pytest.raises(ValueError):
            signal_from_wire(_received(BASE, **{extra: 1}))

    @pytest.mark.parametrize('field, value', [('source_name', None), ('source_name', 7), ('source_name', ['orb']),
                                              ('metadata', None), ('metadata', 'x'), ('metadata', [1, 2]),
                                              ('metadata', 7)])
    def test_a_name_that_is_not_text_or_metadata_that_is_not_a_mapping(self, field, value):
        with pytest.raises(ValueError) as refusal:
            signal_from_wire(_received(BASE, **{field: value}))
        assert _numbers_named(refusal.value) == [], 'refused for its type, before any number is looked at'

    @pytest.mark.parametrize('value, error', [('HOLD', KeyError), ('buy', KeyError), ('', KeyError),
                                              (None, KeyError), (1, KeyError), (['BUY'], TypeError)])
    def test_an_action_that_is_not_an_action(self, value, error):
        with pytest.raises(error):
            signal_from_wire(_received(BASE, action=value))

    @pytest.mark.parametrize('name', [action.name for action in Action])
    def test_every_action_name_is_accepted(self, name):
        assert signal_from_wire(_received(BASE, action=name)).action is Action[name]

    @pytest.mark.parametrize('field, value, error', [
        ('date_time', 'yesterday', ValueError), ('date_time', '', ValueError), ('date_time', None, TypeError),
        ('date_time', 1757341805, TypeError), ('close_by_time', '25:00', ValueError),
        ('close_by_time', 'soon', ValueError), ('close_by_time', 1545, TypeError),
        ('close_by_time', [15, 45], TypeError)])
    def test_a_date_or_time_that_is_not_iso_text(self, field, value, error):
        with pytest.raises(error):
            signal_from_wire(_received(BASE, **{field: value}))

    def test_what_is_wrong_first_is_what_is_reported(self):
        wrong = dict(action='HOLD', date_time='yesterday', close_by_time='soon', source_name=None,
                     probability=float('nan'))
        with pytest.raises(KeyError):
            signal_from_wire(_received(BASE, **wrong))
        del wrong['action']
        with pytest.raises(ValueError, match='yesterday'):
            signal_from_wire(_received(BASE, **wrong))
        del wrong['date_time']
        with pytest.raises(ValueError, match='soon'):
            signal_from_wire(_received(BASE, **wrong))
        del wrong['close_by_time']
        with pytest.raises(ValueError) as refusal:
            signal_from_wire(_received(BASE, **wrong))
        assert _numbers_named(refusal.value) == [], 'the name is refused before the number is looked at'
        del wrong['source_name']
        with pytest.raises(ValueError) as refusal:
            signal_from_wire(_received(BASE, **wrong))
        assert _numbers_named(refusal.value) == ['probability']


# ---------------------------------------------------------------------------
# The worker answers as the codec does.
# ---------------------------------------------------------------------------

def _outcome(function, argument):
    try:
        return 'returned', function(argument)
    except Exception as refusal:                                  # noqa: BLE001 - the outcome IS the exception
        return type(refusal).__name__, str(refusal)


class TestTheWorkerUsesTheCodec:
    @_SETTINGS
    @given(signal=_signals, replaced=st.dictionaries(st.sampled_from(SIGNAL_FIELDS), _any_json, max_size=3))
    def test_the_parent_side(self, signal, replaced):
        payload = _received(signal, **replaced)
        assert _outcome(callback_worker._signal_from_dict, payload) == _outcome(signal_from_wire, payload)

    @_SETTINGS
    @given(st.one_of(_signals, st.none(), _any_json))
    def test_the_child_side(self, returned):
        assert _outcome(callback_worker._signal_dict, returned) == _outcome(signal_to_wire, returned)

    def test_what_the_worker_sends_and_accepts_is_decided_in_the_codec_alone(self, monkeypatch):
        """Replace the codec's two functions and the worker's answers follow: there
        is no second copy of the rules in the worker to drift from this one."""
        monkeypatch.setattr(signal_codec, 'signal_to_wire', lambda signal: {'sent': signal})
        monkeypatch.setattr(signal_codec, 'signal_from_wire', lambda values: ('accepted', values))
        assert callback_worker._signal_dict('anything') == {'sent': 'anything'}
        assert callback_worker._signal_from_dict({'x': 1}) == ('accepted', {'x': 1})


# ---------------------------------------------------------------------------
# What the boundary does not keep today.
# ---------------------------------------------------------------------------

_not_a_holding_period = (st.integers(max_value=0) | st.booleans() | st.floats(allow_nan=False, allow_infinity=False)
                         | st.text(max_size=4) | st.lists(st.integers(1, 50), max_size=2)
                         | st.dictionaries(st.text(max_size=2), st.integers(), max_size=1))


class TestTheExitRuleIsWellTyped:
    @pytest.mark.xfail(strict=True, reason=(
        'BUG-08: max_hold_bars is validated nowhere. A value the store cannot hold as a whole number of '
        'bars crosses the pipe, the BUY fills, and apply_fill then raises on every management pass'))
    @_SETTINGS
    @given(signal=_signals, value=_not_a_holding_period)
    def test_a_holding_period_that_is_not_a_positive_whole_number_of_bars_is_refused(self, signal, value):
        with pytest.raises(_REFUSALS):
            signal_from_wire(_received(signal, max_hold_bars=value))

    @pytest.mark.xfail(strict=True, reason='BUG-08: the same, one value at a time')
    @pytest.mark.parametrize('value', [[20], '20', 2.5, True, 0, -3, {'bars': 20}])
    def test_examples_of_holding_periods_that_must_not_arrive(self, value):
        with pytest.raises(_REFUSALS):
            signal_from_wire(_received(BASE, max_hold_bars=value))

    @_SETTINGS
    @given(signal=_signals, value=st.none() | st.integers(min_value=1, max_value=10 ** 6))
    def test_control_a_positive_whole_number_of_bars_or_none_does_arrive(self, signal, value):
        assert signal_from_wire(_received(signal, max_hold_bars=value)).max_hold_bars == value

    @pytest.mark.xfail(strict=True, reason=(
        'BUG-40: a timezone-aware close_by_time crosses the pipe; the position opens and every later '
        'time-exit check raises TypeError comparing offset-naive and offset-aware times'))
    @_SETTINGS
    @given(signal=_signals, close_by=st.times(timezones=_offsets))
    def test_a_close_by_time_never_arrives_carrying_a_timezone(self, signal, close_by):
        try:
            crossed = _pipe(replace(signal, close_by_time=close_by))
        except _REFUSALS:
            return
        assert crossed.close_by_time is None or crossed.close_by_time.tzinfo is None

    @_SETTINGS
    @given(signal=_signals, close_by=st.times())
    def test_control_a_wall_clock_close_by_time_arrives_as_it_was(self, signal, close_by):
        crossed = _pipe(replace(signal, close_by_time=close_by))
        assert crossed.close_by_time == close_by and crossed.close_by_time.tzinfo is None
