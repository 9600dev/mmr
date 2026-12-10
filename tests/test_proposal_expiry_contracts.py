"""proposal_expiry: the contracts, what they must not change, and the wording.

``tests/invariants/test_proposal_expiry_rule.py`` is the spec of the proposal
age rule: it names the harms and is silent about how the module prevents them.
This file holds what a spec must not - the mechanism:

  1. The ``deal`` contracts on ``is_expired`` and ``proposal_ttl`` hold on
     generated inputs and are live on every call.

  2. The contracts change nothing. They were added to functions the trader runs
     on its executor thread and the approval path runs before every order, so
     a call must return what it returned, and raise what it raised, before the
     decorators existed - arguments outside the signature included - and
     nothing in the process may be replaced while it runs. Two things ``deal``
     does by default would break that, and are therefore absent:
       * ``@deal.has()`` swaps the process-wide ``sys.stdout``, ``sys.stderr``
         and ``socket.socket`` for stand-ins that raise, for the duration of
         every call;
       * ``@deal.raises`` compares exception types exactly and replaces an
         undeclared one with ``deal.RaisesContractError`` - an AssertionError
         with an empty message. ``TypeError`` and ``AttributeError`` are
         declared, because they are what a call outside the signature raises.
     One difference remains and is pinned below rather than left to be found.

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
import math
import socket
import sys
from zoneinfo import ZoneInfo

import deal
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


class _RefusesToBeANumber:
    """A value whose own conversion fails with an error deal has not been told about."""

    def __float__(self):
        raise RuntimeError('the value itself refused to be a number')


def test_the_one_difference_an_undeclared_error_from_the_value_itself_is_a_contract_error():
    """Pinned so that it is not rediscovered. deal compares exception types
    EXACTLY, so an error of any other type - here a RuntimeError raised by the
    argument's own ``__float__``, which the function without contracts lets
    through as it is - reaches the caller as ``deal.RaisesContractError`` with
    the original chained. No value a configuration can deliver does this
    (section 3)."""
    with pytest.raises(deal.RaisesContractError) as violation:
        proposal_ttl(_RefusesToBeANumber())
    assert isinstance(violation.value.__cause__, RuntimeError)
    assert 'refused to be a number' in str(violation.value.__cause__)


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
