"""proposal_expiry: the contracts, what they must not change, and the wording.

``tests/invariants/test_proposal_expiry_rule.py`` is the spec of the proposal
age rule: it names the harms and is silent about how the module prevents them.
This file holds what a spec must not - the mechanism:

  1. The ``deal`` contracts on ``is_expired`` and ``proposal_ttl`` hold on
     generated inputs and are live on every call.

  2. What the contracts change, exactly. They were added to functions the
     trader runs on its executor thread and the approval path runs before
     every order, so the claim has to be precise:

       * a call that RETURNED before the decorators existed returns the same
         value - for EVERY argument, of the documented types or not. The
         postconditions read an argument only where it is ``None`` or an exact
         builtin (``type(x) is str / int / float / datetime / timedelta``), so
         checking them runs no method an argument could override. (An earlier
         form used ``isinstance`` and ``==``: a float subclass whose
         ``__float__`` disagrees with its ordering, a value that answers
         ``== ''`` differently the second time, or a pandas index in place of
         an instant then turned a returning call into one that raised. Those
         are pinned in section 2b.)
       * a call that RAISED raises the same exception, type and text, when
         its exact type is one of those declared - which covers everything a
         call outside the signature raises (``TypeError``, ``AttributeError``)
         and every documented refusal;
       * nothing in the process is replaced while a call runs (no
         ``@deal.has()``, which swaps the process-wide ``sys.stdout``,
         ``sys.stderr`` and ``socket.socket`` for stand-ins that raise).

     Two differences remain. Both are inherent in ``deal``, neither can be
     removed by a contract, and both are pinned in section 2c rather than
     left to be found:

       (a) ``@deal.raises`` compares exception types EXACTLY. An exception of
           any other exact type - a SUBCLASS of a declared one included -
           reaches the caller as ``deal.RaisesContractError`` (an
           AssertionError with an empty message) with the original chained.
           In both functions it takes an argument whose own method raises
           (``__eq__``, ``__float__``, ``__repr__``; a ``tzinfo``), the
           abstract ``datetime.tzinfo()``, or a third-party type (pandas'
           ``OutOfBoundsDatetime`` is a ``ValueError``) to produce one.
       (b) ``deal`` keeps ONE process-wide switch (``deal.state.debug``) and
           turns it off while it checks a call's contracts, twice per call.
           Nothing is replaced and no result changes; a contracted function
           called on another thread in that instant runs unchecked.

  3. What declaring those two types costs: CrossHair no longer reports them.
     "The documented argument types never raise them" - which is what
     ``_naive()`` exists for - is held here by properties over naive and
     tz-aware instants, and over every value a configuration can deliver.

  4. The exact wording of the two refusals and of ``describe_ttl``. Display
     text: it changes together with these tests, without a spec revision.

The file is in the mutation oracle (pyproject.toml): the string mutants of the
module die here.
"""
from __future__ import annotations

import datetime as dt
import inspect
import math
import socket
import sys
import weakref
from zoneinfo import ZoneInfo

import deal
import numpy as np
import pandas as pd
import pytest
from hypothesis import given, settings, strategies as st

from trader.data import proposal_expiry
from trader.data.proposal_expiry import describe_ttl, is_expired, proposal_ttl

DAY = dt.timedelta(hours=24)
CREATED = dt.datetime(2026, 11, 5, 12)
FOUR_DAYS_LATER = dt.datetime(2026, 11, 9, 12)

# No per-example deadline: these examples take microseconds, and on a busy
# machine one scheduler stall would be reported as an unreliable test.
_PURE = settings(deadline=None)

# The two functions as they were before any contract was attached.
# (Under scripts/run_mutation.py every function is wrapped once more by mutmut's
# trampoline, and unwrap stops there: in that sandbox the comparisons with the
# bare function below compare like with like and prove nothing. They are tests
# of the ordinary suite; the mutants are killed by the others.)
BARE_IS_EXPIRED = deal.introspection.unwrap(is_expired)
BARE_PROPOSAL_TTL = deal.introspection.unwrap(proposal_ttl)

# The same two as plain Python, with nothing between the caller and the body.
# In the ordinary suite these ARE the two above. In the mutation sandbox the
# trampoline dispatches to copies that carry the contracts again, so there a
# call passes TWO layers of contracts and only the end of the __wrapped__ chain
# is the body itself; the tests of section 2c, which are about what a contract
# layer adds, need that one.
PLAIN_IS_EXPIRED = inspect.unwrap(is_expired)
PLAIN_PROPOSAL_TTL = inspect.unwrap(proposal_ttl)
CONTRACT_LAYERS = 1 if PLAIN_IS_EXPIRED is BARE_IS_EXPIRED else 2


def _outcome(function, *args, **kwargs):
    """What a call does, comparably: the value, or the exception's exact type and text."""
    try:
        value = function(*args, **kwargs)
    except Exception as error:      # noqa: BLE001 - every exception is an outcome here
        return ('raised', type(error).__name__, str(error))
    return ('returned', type(value).__name__, repr(value))


# --------------------------------------------------------------------------
# 1. The contracts exist, hold, and are live
# --------------------------------------------------------------------------

def test_both_functions_carry_contracts():
    """Without them every comparison below would be of a function with itself."""
    assert BARE_IS_EXPIRED is not is_expired and BARE_PROPOSAL_TTL is not proposal_ttl
    for function in (is_expired, proposal_ttl):
        kinds = {type(contract).__name__ for contract in deal.introspection.get_contracts(function)}
        assert {'Ensure', 'Raises'} <= kinds


def test_the_contracts_hold_on_generated_inputs():
    """deal's own Hypothesis driver: generate arguments from the signatures,
    call the functions, and let the contracts (postconditions and the declared
    exception types) judge every call."""
    unhurried = dict(deadline=None, database=None)
    deal.cases(is_expired, settings=settings(max_examples=200, **unhurried))()
    anything_a_config_can_hold = st.one_of(
        st.none(), st.booleans(), st.integers(), st.floats(), st.text(max_size=8),
        st.lists(st.integers(), max_size=2), st.dictionaries(st.text(max_size=2), st.integers(), max_size=1))
    deal.cases(proposal_ttl, kwargs=dict(hours=anything_a_config_can_hold),
               settings=settings(max_examples=300, **unhurried))()


def test_the_contract_on_is_expired_is_enforced_at_runtime(monkeypatch):
    """Not decoration: if the answer were wrong, the call would raise. Shown
    by making the helper the rule depends on return a wrong reading."""
    assert is_expired(CREATED, FOUR_DAYS_LATER, DAY) is True
    monkeypatch.setattr(proposal_expiry, '_naive', lambda ts: CREATED)        # every age reads as zero
    with pytest.raises(deal.PostContractError, match='STRICTLY older'):
        is_expired(CREATED, FOUR_DAYS_LATER, DAY)


def test_the_contract_on_proposal_ttl_is_enforced_at_runtime(monkeypatch):
    """A default of zero hours would switch the rule off for every installation
    that never configured it. The contract refuses to hand that back."""
    assert proposal_ttl(None) == DAY
    monkeypatch.setattr(proposal_expiry, 'DEFAULT_PROPOSAL_TTL_HOURS', 0)
    with pytest.raises(deal.PostContractError, match='never "expiry disabled"'):
        proposal_ttl(None)


# --------------------------------------------------------------------------
# 2. The contracts change nothing
# --------------------------------------------------------------------------

_OUTSIDE_IS_EXPIRED = [
    pytest.param((CREATED, None, DAY), {}, AttributeError, id='now is None'),
    pytest.param((CREATED, '2026-11-09 12:00:00', DAY), {}, AttributeError, id='now is text'),
    pytest.param((CREATED, 1762689600, DAY), {}, AttributeError, id='now is a unix timestamp'),
    pytest.param((CREATED, dt.date(2026, 11, 9), DAY), {}, AttributeError, id='now is a date'),
    pytest.param(('2026-11-05', FOUR_DAYS_LATER, DAY), {}, AttributeError, id='created_at is text'),
    pytest.param((object(), FOUR_DAYS_LATER, DAY), {}, AttributeError, id='created_at is an object'),
    pytest.param((CREATED, FOUR_DAYS_LATER, 24), {}, TypeError, id='ttl is a number of hours'),
    pytest.param((CREATED, FOUR_DAYS_LATER, 24.0), {}, TypeError, id='ttl is a float'),
    pytest.param((CREATED, FOUR_DAYS_LATER, '24'), {}, TypeError, id='ttl is text'),
    pytest.param((), {}, TypeError, id='no arguments'),
    pytest.param((None, FOUR_DAYS_LATER), {}, TypeError, id='ttl missing'),
    pytest.param((None, FOUR_DAYS_LATER, None, 4), {}, TypeError, id='one argument too many'),
    pytest.param((), {'created': CREATED, 'now': FOUR_DAYS_LATER, 'ttl': DAY}, TypeError, id='a misspelt keyword'),
]

_OUTSIDE_PROPOSAL_TTL = [
    pytest.param((), {}, id='no argument'),
    pytest.param((5, 6), {}, id='two arguments'),
    pytest.param((), {'ttl_hours': 5}, id='a misspelt keyword'),
    pytest.param((pd.NA,), {}, id='pandas.NA'),              # its comparison with '' has no truth value
]


@pytest.mark.parametrize('args, kwargs, raised', _OUTSIDE_IS_EXPIRED)
def test_a_call_outside_the_signature_of_is_expired_raises_what_it_always_did(args, kwargs, raised):
    """Python's own error, type and text - not a contract error with an empty
    message. No production caller makes such a call; one that ever did would
    lose the message that says what it got wrong."""
    with pytest.raises(raised) as error:
        is_expired(*args, **kwargs)
    assert type(error.value) is raised and str(error.value)
    assert not isinstance(error.value, deal.ContractError)
    assert _outcome(is_expired, *args, **kwargs) == _outcome(BARE_IS_EXPIRED, *args, **kwargs)


@pytest.mark.parametrize('args, kwargs', _OUTSIDE_PROPOSAL_TTL)
def test_a_call_outside_the_signature_of_proposal_ttl_raises_what_it_always_did(args, kwargs):
    with pytest.raises(TypeError) as error:
        proposal_ttl(*args, **kwargs)
    assert type(error.value) is TypeError and str(error.value)
    assert _outcome(proposal_ttl, *args, **kwargs) == _outcome(BARE_PROPOSAL_TTL, *args, **kwargs)


_ZONES = st.one_of(
    st.none(),
    st.integers(min_value=-14 * 60, max_value=14 * 60).map(lambda m: dt.timezone(dt.timedelta(minutes=m))),
    st.sampled_from(['Australia/Sydney', 'America/New_York', 'Asia/Tokyo', 'Europe/London', 'UTC']).map(ZoneInfo))
# Away from the two ends of the calendar, where a zone conversion has nowhere to go.
_INSTANTS = st.datetimes(min_value=dt.datetime(1990, 1, 1), max_value=dt.datetime(2200, 1, 1), timezones=_ZONES)
_ANYTHING = st.one_of(st.none(), _INSTANTS, st.dates(), st.timedeltas(), st.booleans(), st.integers(),
                      st.floats(), st.text(max_size=6))


@_PURE
@given(created=_ANYTHING, now=_ANYTHING, ttl=_ANYTHING)
def test_the_contracts_change_no_outcome_of_is_expired(created, now, ttl):
    """For ALL arguments, of the documented types or not: the contracted
    function returns what the bare one returns, or raises the same exception
    with the same text."""
    assert _outcome(is_expired, created, now, ttl) == _outcome(BARE_IS_EXPIRED, created, now, ttl)


_VALUES = st.one_of(
    st.none(), st.booleans(), st.integers(), st.floats(), st.text(max_size=8), st.decimals(), st.fractions(),
    st.complex_numbers(), st.binary(max_size=4), st.dates(), st.timedeltas(),
    st.lists(st.integers(), max_size=2), st.dictionaries(st.text(max_size=2), st.integers(), max_size=1))


@_PURE
@given(hours=_VALUES)
def test_the_contracts_change_no_outcome_of_proposal_ttl(hours):
    assert _outcome(proposal_ttl, hours) == _outcome(BARE_PROPOSAL_TTL, hours)


# --------------------------------------------------------------------------
# 2b. Values that misbehave: a call that returned still returns
# --------------------------------------------------------------------------
# None of these is a value a configuration, the proposal store or the clock can
# deliver. Each one made a contract of this module - in the form it first had -
# raise out of a call that returns without contracts, because a postcondition
# asked the VALUE a question the body had already asked it (or asked for the
# truth of an answer that has none). The postconditions now look only at None
# and at exact builtins, and every one of these calls returns what it returned.

class _LyingFloat(float):
    """5.0 by every comparison; -1.0 when asked to be a float."""

    def __float__(self):
        return -1.0


class _LyingInt(int):
    def __float__(self):
        return -1.0


class _BackwardsFloat(float):
    """An honest ``float()`` and an ordering that is the wrong way round."""

    def __le__(self, other):
        return not float.__le__(self, other)


class _SecondThoughts:
    """Not the empty string the first time it is asked; the empty string afterwards."""

    __hash__ = None     # type: ignore[assignment]

    def __init__(self):
        self.asked = 0

    def __eq__(self, other):
        self.asked += 1
        return self.asked > 1

    def __float__(self):
        return 6.0


class _FirstThoughts(_SecondThoughts):
    """The empty string the first time it is asked, and never again."""

    def __eq__(self, other):
        self.asked += 1
        return self.asked == 1


class _EmptyLookalike(str):
    """A str subclass that says it equals everything."""

    __hash__ = str.__hash__

    def __eq__(self, other):
        return True


_MISBEHAVING_HOURS = [
    pytest.param(lambda: _LyingFloat(5.0), None, id='a float whose __float__ says -1'),
    pytest.param(lambda: _LyingInt(5), None, id='an int whose __float__ says -1'),
    pytest.param(lambda: _BackwardsFloat(5.0), dt.timedelta(hours=5), id='a float ordered backwards, positive'),
    pytest.param(lambda: _BackwardsFloat(-5.0), None, id='a float ordered backwards, negative'),
    pytest.param(_SecondThoughts, dt.timedelta(hours=6), id="== '' only the second time it is asked"),
    pytest.param(_FirstThoughts, DAY, id="== '' only the first time it is asked"),
    pytest.param(lambda: _EmptyLookalike('6'), DAY, id='a str subclass that equals everything'),
    pytest.param(lambda: np.float64(5.0), dt.timedelta(hours=5), id='numpy.float64(5)'),
    pytest.param(lambda: np.float64(-5.0), None, id='numpy.float64(-5)'),
    pytest.param(lambda: np.int64(7), dt.timedelta(hours=7), id='numpy.int64(7)'),
    pytest.param(lambda: np.array(['']), DAY, id="a one-element array that equals ''"),
]


@pytest.mark.parametrize('make, expected', _MISBEHAVING_HOURS)
def test_a_ttl_value_that_misbehaves_gets_the_answer_it_got_without_contracts(make, expected):
    """What the body decides on is ``float(hours)`` and the first answer to
    ``hours == ''``; the result follows from those and nothing else. (Each
    value is built afresh for each call: some of them keep count.)"""
    assert proposal_ttl(make()) == expected
    assert _outcome(proposal_ttl, make()) == _outcome(BARE_PROPOSAL_TTL, make())
    assert _outcome(proposal_expiry.proposal_ttl_from_config, {'proposal_ttl_hours': make()}) == _outcome(
        BARE_PROPOSAL_TTL, make())


class _InstantReadOnce(dt.datetime):
    """A naive instant whose zone can be read once - which is how often the rule reads it."""

    def __new__(cls, *args, **kwargs):
        self = super().__new__(cls, *args, **kwargs)
        self.reads = 0
        return self

    @property
    def tzinfo(self):
        self.reads += 1
        if self.reads > 1:
            raise RuntimeError('the zone was read a second time')
        return None


class _ComparedOnce(dt.timedelta):
    """A TTL that can be compared once - which is how often the rule compares it."""

    def __new__(cls, *args, **kwargs):
        self = super().__new__(cls, *args, **kwargs)
        self.asked = 0
        return self

    def __lt__(self, other):
        self.asked += 1
        if self.asked > 1:
            raise RuntimeError('the TTL was compared a second time')
        return dt.timedelta.__lt__(self, other)


_MISBEHAVING_INSTANTS = [
    pytest.param(lambda: (CREATED, _InstantReadOnce(2026, 11, 9, 12), DAY), 'True', id='a zone that can be read once'),
    pytest.param(lambda: (CREATED, FOUR_DAYS_LATER, _ComparedOnce(hours=24)), 'True',
                 id='a TTL that can be compared once'),
    pytest.param(lambda: (CREATED, pd.DatetimeIndex([FOUR_DAYS_LATER, CREATED]), DAY), 'array([ True, False])',
                 id='a pandas index of two instants'),
    pytest.param(lambda: (CREATED, FOUR_DAYS_LATER, pd.TimedeltaIndex([DAY, 5 * DAY])), 'array([ True, False])',
                 id='a pandas index of two TTLs'),
    pytest.param(lambda: (CREATED, FOUR_DAYS_LATER, np.array([1, 5], dtype='timedelta64[D]')),
                 'array([ True, False])', id='a numpy array of two TTLs'),
    pytest.param(lambda: (CREATED, FOUR_DAYS_LATER, pd.NA), '<NA>', id='pandas.NA as the TTL'),
    pytest.param(lambda: (pd.Timestamp(CREATED), pd.Timestamp(FOUR_DAYS_LATER), pd.Timedelta(days=1)), 'True',
                 id='pandas scalars throughout'),
    pytest.param(lambda: (CREATED, pd.NaT, DAY), 'False', id='pandas.NaT as now'),
]


@pytest.mark.parametrize('make, shown', _MISBEHAVING_INSTANTS)
def test_an_instant_or_a_ttl_that_misbehaves_gets_the_answer_it_got_without_contracts(make, shown):
    """``is_expired`` returns whatever the arithmetic of its arguments returns
    - for a pandas index that is an ARRAY of answers, for ``pandas.NA`` it is
    ``NA``. A postcondition that compared such a result again asked for its
    truth value, and raised."""
    assert repr(is_expired(*make())) == shown
    assert _outcome(is_expired, *make()) == _outcome(BARE_IS_EXPIRED, *make())


# --------------------------------------------------------------------------
# 2c. The two differences that remain
# --------------------------------------------------------------------------

class _OwnValueError(ValueError):
    pass


class _OwnTypeError(TypeError):
    pass


class _OwnOverflowError(OverflowError):
    pass


class _OwnAttributeError(AttributeError):
    pass


class _EqRaises:
    __hash__ = None     # type: ignore[assignment]

    def __init__(self, error):
        self.error = error

    def __eq__(self, other):
        raise self.error


class _FloatRaises:
    def __init__(self, error):
        self.error = error

    def __float__(self):
        raise self.error


class _ReprRaises:
    def __repr__(self):
        raise RuntimeError('this value cannot be shown')


class _Gone:
    pass


def _a_weak_reference_to_an_object_that_is_gone():
    target = _Gone()
    proxy = weakref.proxy(target)
    del target
    return proxy


class _ZoneThatRaises(dt.tzinfo):
    def __init__(self, error):
        self.error = error

    def utcoffset(self, when):
        raise self.error


def _in_zone(zone):
    return FOUR_DAYS_LATER.replace(tzinfo=zone)


_UNDECLARED_FROM_PROPOSAL_TTL = [
    pytest.param(lambda: _FloatRaises(RuntimeError('the value itself refused to be a number')), RuntimeError,
                 id='__float__ raises RuntimeError'),
    pytest.param(lambda: _FloatRaises(_OwnOverflowError('own')), _OwnOverflowError,
                 id='__float__ raises a SUBCLASS of OverflowError'),
    pytest.param(lambda: _EqRaises(_OwnValueError('own')), _OwnValueError, id='__eq__ raises a SUBCLASS of ValueError'),
    pytest.param(lambda: _EqRaises(_OwnTypeError('own')), _OwnTypeError, id='__eq__ raises a SUBCLASS of TypeError'),
    pytest.param(lambda: _EqRaises(KeyError('own')), KeyError, id='__eq__ raises KeyError'),
    pytest.param(_ReprRaises, RuntimeError, id='__repr__ raises while the value is being refused'),
    pytest.param(_a_weak_reference_to_an_object_that_is_gone, ReferenceError,
                 id='a weak reference to an object that is gone'),
]

_UNDECLARED_FROM_IS_EXPIRED = [
    pytest.param(lambda: (CREATED, _in_zone(dt.tzinfo()), DAY), NotImplementedError,
                 id='now in the abstract datetime.tzinfo()'),
    pytest.param(lambda: (_in_zone(dt.tzinfo()), FOUR_DAYS_LATER, DAY), NotImplementedError,
                 id='created_at in the abstract datetime.tzinfo()'),
    pytest.param(lambda: (CREATED, _in_zone(_ZoneThatRaises(_OwnValueError('own'))), DAY), _OwnValueError,
                 id='a zone raises a SUBCLASS of ValueError'),
    pytest.param(lambda: (CREATED, _in_zone(_ZoneThatRaises(_OwnTypeError('own'))), DAY), _OwnTypeError,
                 id='a zone raises a SUBCLASS of TypeError'),
    pytest.param(lambda: (CREATED, _in_zone(_ZoneThatRaises(_OwnOverflowError('own'))), DAY), _OwnOverflowError,
                 id='a zone raises a SUBCLASS of OverflowError'),
    pytest.param(lambda: (CREATED, _in_zone(_ZoneThatRaises(_OwnAttributeError('own'))), DAY), _OwnAttributeError,
                 id='a zone raises a SUBCLASS of AttributeError'),
    pytest.param(lambda: (CREATED, _in_zone(_ZoneThatRaises(KeyError('own'))), DAY), KeyError,
                 id='a zone raises KeyError'),
    pytest.param(lambda: (pd.Timestamp.min, pd.Timestamp.max, DAY), pd.errors.OutOfBoundsDatetime,
                 id='pandas: OutOfBoundsDatetime, a SUBCLASS of ValueError'),
    pytest.param(lambda: (CREATED, _a_weak_reference_to_an_object_that_is_gone(), DAY), ReferenceError,
                 id='a weak reference to an object that is gone'),
]


def _assert_replaced_by_a_contract_error(contracted, bare, make_arguments, original):
    with pytest.raises(original) as without_contracts:
        bare(*make_arguments())
    assert type(without_contracts.value) is original, 'the scenario: the function itself raises exactly this'
    with pytest.raises(deal.RaisesContractError) as violation:
        contracted(*make_arguments())
    cause = violation.value.__cause__
    assert type(cause) is original and str(cause) == str(without_contracts.value), 'the original is chained, intact'
    assert isinstance(violation.value, AssertionError) and not isinstance(violation.value, original)


@pytest.mark.parametrize('make, original', _UNDECLARED_FROM_PROPOSAL_TTL)
def test_difference_a_in_proposal_ttl_an_undeclared_exact_type_is_a_contract_error(make, original):
    """Pinned so that it is not rediscovered. ``deal`` compares exception types
    EXACTLY, so an exception of any type that is not literally ``ValueError``,
    ``OverflowError`` or ``TypeError`` - a subclass of one of them included -
    reaches the caller as ``deal.RaisesContractError`` with the original
    chained. Here only the value's own methods can raise one; no value a
    configuration can deliver does (section 3)."""
    _assert_replaced_by_a_contract_error(proposal_ttl, PLAIN_PROPOSAL_TTL, lambda: (make(),), original)


@pytest.mark.parametrize('make, original', _UNDECLARED_FROM_IS_EXPIRED)
def test_difference_a_in_is_expired_an_undeclared_exact_type_is_a_contract_error(make, original):
    """The same in ``is_expired``: the abstract ``datetime.tzinfo()`` (its
    ``utcoffset`` raises NotImplementedError), a zone or another argument
    whose own method raises, a third-party subclass of a declared type. No
    datetime the store or the clock delivers does this (section 3)."""
    _assert_replaced_by_a_contract_error(is_expired, PLAIN_IS_EXPIRED, make, original)


@pytest.mark.parametrize('error', [_OwnValueError('own'), _OwnTypeError('own'), UnicodeError('own')],
                         ids=lambda error: type(error).__name__)
def test_a_type_or_value_error_from_the_conversion_is_the_documented_refusal_whatever_its_subclass(error):
    """The other side of difference (a), so that it is not overstated: what
    ``float()`` raises is caught by the function itself - subclasses included
    - and becomes the documented ValueError before deal sees it."""
    with pytest.raises(ValueError) as refusal:
        proposal_ttl(_FloatRaises(error))
    assert type(refusal.value) is ValueError and 'proposal_ttl_hours must be a number of hours' in str(refusal.value)
    assert _outcome(proposal_ttl, _FloatRaises(error))[:2] == _outcome(BARE_PROPOSAL_TTL, _FloatRaises(error))[:2]


class _RecordedSwitch:
    """Stands in for deal's ``debug`` slot and records every write to it."""

    def __init__(self, slot, writes):
        self.slot, self.writes = slot, writes

    def __get__(self, instance, owner):
        return self.slot.__get__(instance, owner)

    def __set__(self, instance, value):
        self.writes.append(value)
        self.slot.__set__(instance, value)


def test_difference_b_every_checked_call_turns_the_process_wide_switch_off_and_on(monkeypatch):
    """``deal`` has one switch for the whole process (``deal.state.debug``)
    and turns it off while it checks contracts: once before the body (even
    with no precondition to check) and once for the postconditions. A
    contracted function - any in the kernel - called on ANOTHER thread in one
    of those windows runs unchecked. Before the contracts this module never
    touched the switch.

    Stated, not solved: it is inherent in ``deal`` and no contract removes it.
    What it costs here is two such windows per call of these two functions,
    which the trader's executor thread makes for every PENDING and APPROVED
    row on every sweep. No result changes and nothing is replaced."""
    from deal._state import state
    writes: list = []
    monkeypatch.setattr(type(state), 'debug', _RecordedSwitch(type(state).__dict__['debug'], writes))
    assert state.debug is True, 'contracts are live in this process'
    off_and_on = [False, True] * CONTRACT_LAYERS          # once per layer of contracts a call passes (one)

    assert is_expired(CREATED, FOUR_DAYS_LATER, DAY) is True
    assert writes == off_and_on * 2 and state.debug is True

    del writes[:]
    assert proposal_ttl(6) == dt.timedelta(hours=6)
    assert writes == off_and_on * 2 and state.debug is True

    del writes[:]
    with pytest.raises(ValueError):
        proposal_ttl('soon')                       # a refusal: the body raises, no postcondition is checked
    assert writes == off_and_on and state.debug is True

    del writes[:]
    assert PLAIN_IS_EXPIRED(CREATED, FOUR_DAYS_LATER, DAY) is True
    assert PLAIN_PROPOSAL_TTL(6) == dt.timedelta(hours=6)
    assert writes == [], 'the functions without their contracts do not touch the switch'


class _WatchfulInstant(dt.datetime):
    """A datetime that looks at the process whenever the rule reads its zone."""

    @property
    def tzinfo(self):
        self.seen.append((sys.stdout, sys.stderr, socket.socket))
        return None


class _WatchfulHours:
    """Six hours, looking at the process whenever the rule compares or converts it."""

    __hash__ = None     # type: ignore[assignment]

    def __init__(self):
        self.seen: list = []

    def __eq__(self, other):
        self.seen.append((sys.stdout, sys.stderr, socket.socket))
        return False

    def __float__(self):
        self.seen.append((sys.stdout, sys.stderr, socket.socket))
        return 6.0


def test_nothing_in_the_process_is_replaced_while_the_rule_runs():
    """``@deal.has()`` would swap ``sys.stdout``, ``sys.stderr`` and
    ``socket.socket`` for stand-ins that raise, for the duration of every call
    - process-wide, so also under the event loop's feet while the executor
    thread sweeps the proposal store. Watched from INSIDE both functions: the
    three are the real ones throughout."""
    real = (sys.stdout, sys.stderr, socket.socket)
    now = _WatchfulInstant(2026, 11, 9, 12)
    now.seen = []
    hours = _WatchfulHours()

    assert is_expired(CREATED, now, DAY) is True
    assert proposal_ttl(hours) == dt.timedelta(hours=6)

    assert now.seen and hours.seen, 'the probes must have been read during the calls'
    for seen in now.seen + hours.seen:
        assert all(observed is expected for observed, expected in zip(seen, real))
    assert (sys.stdout, sys.stderr, socket.socket) == real


# --------------------------------------------------------------------------
# 3. For the documented argument types: an answer, or a documented refusal
# --------------------------------------------------------------------------

@_PURE
@given(created=st.one_of(st.none(), _INSTANTS), now=_INSTANTS, ttl=st.one_of(st.none(), st.timedeltas()))
def test_instants_and_a_ttl_always_get_an_answer(created, now, ttl):
    """For ALL instants - naive, or tz-aware in any zone, in ANY combination -
    and ALL TTLs: True or False, never an exception. Subtracting a naive
    datetime from an aware one raises TypeError; ``_naive()`` is what stands
    between the rule and that error."""
    answer = is_expired(created, now, ttl)
    assert answer is True or answer is False


@pytest.mark.parametrize('edge', [
    dt.datetime.min.replace(tzinfo=dt.timezone(dt.timedelta(hours=14))),      # an instant before year 1
    dt.datetime.max.replace(tzinfo=dt.timezone(dt.timedelta(hours=-12))),     # an instant after year 9999
], ids=['before year 1', 'after year 9999'])
@pytest.mark.parametrize('position', ['created_at', 'now'])
def test_a_tz_aware_instant_off_the_end_of_the_calendar_is_refused_not_miscounted(edge, position):
    """The one way the documented types can raise: the instant cannot be
    written as local time at all. OverflowError (the C datetime) or ValueError
    (the pure-Python one) - whichever, it is one of the two declared."""
    arguments = (edge, FOUR_DAYS_LATER, DAY) if position == 'created_at' else (CREATED, edge, DAY)
    try:
        answer = is_expired(*arguments)
    except (OverflowError, ValueError) as refusal:
        assert type(refusal) in (OverflowError, ValueError)
        return
    assert answer is True or answer is False       # a machine whose own zone can hold the instant


# What YAML, an environment variable or a CLI flag can deliver.
_CONFIGURABLE = st.one_of(
    st.none(), st.booleans(), st.integers(), st.floats(), st.text(max_size=10), st.dates(), st.datetimes(),
    st.binary(max_size=4), st.lists(st.one_of(st.integers(), st.text(max_size=3)), max_size=3),
    st.dictionaries(st.text(max_size=3), st.integers(), max_size=2))


@_PURE
@given(value=_CONFIGURABLE)
def test_a_configured_value_is_a_ttl_or_a_documented_refusal_and_nothing_else(value):
    """For ALL values a configuration can hold: None ("disabled"), a
    non-negative duration, or exactly ValueError / OverflowError with a
    message. Never a TypeError, never a contract error."""
    try:
        ttl = proposal_ttl(value)
    except (ValueError, OverflowError) as refusal:
        assert type(refusal) in (ValueError, OverflowError) and str(refusal)
        return
    assert ttl is None or (type(ttl) is dt.timedelta and ttl >= dt.timedelta(0))


# --------------------------------------------------------------------------
# 4. The wording
# --------------------------------------------------------------------------

_NOT_A_NUMBER_OF_HOURS = [
    pytest.param(True, id='True'), pytest.param(False, id='False'), pytest.param('soon', id='soon'),
    pytest.param(' ', id='blank'), pytest.param('24h', id='24h'), pytest.param('1,5', id='decimal comma'),
    pytest.param([24], id='list'), pytest.param((24,), id='tuple'), pytest.param({'hours': 24}, id='mapping'),
    pytest.param(object(), id='object'), pytest.param(b'x', id='bytes'),
    pytest.param(dt.timedelta(hours=24), id='timedelta'), pytest.param(2 + 0j, id='complex'),
]
_NOT_FINITE = [float('nan'), float('inf'), float('-inf'), 'nan', 'inf', '-inf', 'NaN', 'Infinity']


@pytest.mark.parametrize('bad', _NOT_A_NUMBER_OF_HOURS)
def test_the_wording_of_a_malformed_ttl(bad):
    with pytest.raises(ValueError) as refusal:
        proposal_ttl(bad)
    assert str(refusal.value) == f'proposal_ttl_hours must be a number of hours, got {bad!r}'
    assert type(refusal.value) is ValueError, "the function's own refusal, not a contract error"


@pytest.mark.parametrize('bad', _NOT_FINITE, ids=repr)
def test_the_wording_of_a_non_finite_ttl(bad):
    with pytest.raises(ValueError) as refusal:
        proposal_ttl(bad)
    assert str(refusal.value) == f'proposal_ttl_hours must be finite, got {bad!r}'
    assert type(refusal.value) is ValueError


def test_describe_says_disabled_or_the_hours():
    assert describe_ttl(None) == 'disabled'
    assert describe_ttl(DAY) == '24h'
    assert describe_ttl(dt.timedelta(minutes=30)) == '0.5h'
    assert describe_ttl(dt.timedelta(days=3, hours=1)) == '73h'


@_PURE
@given(hours=st.floats(min_value=0.01, max_value=1e5))
def test_describe_round_trips_to_the_same_ttl_within_its_six_digits(hours):
    text = describe_ttl(proposal_ttl(hours))
    assert text.endswith('h') and text != 'disabled'
    assert math.isclose(float(text[:-1]), hours, rel_tol=1e-5)
