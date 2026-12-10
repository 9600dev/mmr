"""Invariant of record: a proposal has an age, and past its TTL it cannot open.

A PENDING proposal carries the prices, the sizing and the reasoning of the
moment it was written (field incident 2026-11-05: 44 MARKET proposals written
five weeks earlier were still approvable, sized from month-old prices). The
rule lives in ``trader/data/proposal_expiry.py`` and is applied by the store
sweep, by ``MMR.approve`` / ``MMR.proposals`` and by the server's proposal
authorization. The harms:

  * a STALE proposal is approved - the rule is off by its boundary, forgets a
    proposal it cannot date, or un-expires one as time passes;
  * the rule is switched off without anyone asking: a typo in
    ``proposal_ttl_hours`` read as "disabled", or a missing key read as
    anything but the default;
  * the opposite harm, smaller: a fresh proposal refused.

Stated as documented (module docstring; CLAUDE.md "Proposal expiry"; the
written-out oracle below is not imported from the implementation):

    expired(created, now, ttl)  <=>  ttl is set  and  (created is unknown  or  now - created > ttl)
    ttl(hours): missing -> 24h;  a number <= 0 -> disabled;  a number > 0 -> that many hours;
                anything else -> ValueError naming the setting and the value.

The same statements are ``deal`` contracts on ``is_expired`` / ``proposal_ttl``
(checked symbolically by ``scripts/crosshair_check.py``); the last section
runs the rule where it matters, through ``MMR.approve`` and the sweep.
"""
from __future__ import annotations

import datetime as dt
import math

import deal
import pytest
from hypothesis import HealthCheck, assume, example, given, settings, strategies as st

from approve_pipeline_fakes import BHP, CATALOGUE, RecordingRpc, backdate, make_sdk, scratch_duckdb, sent
from trader.data import proposal_expiry
from trader.data.proposal_expiry import (
    DEFAULT_PROPOSAL_TTL_HOURS, describe_ttl, is_expired, proposal_ttl, proposal_ttl_from_config,
)

DAY = dt.timedelta(hours=24)

# No per-example deadline: these examples take microseconds, and on a busy
# machine one scheduler stall would be reported as an unreliable test.
_PURE = settings(deadline=None)

# Any instant a proposal can carry, to the microsecond, away from the two ends
# of the calendar (where a time zone conversion has nowhere to go).
instants = st.datetimes(min_value=dt.datetime(1990, 1, 1), max_value=dt.datetime(2200, 1, 1))
spans = st.timedeltas(min_value=dt.timedelta(0), max_value=dt.timedelta(days=4000))
ttls = st.timedeltas(min_value=dt.timedelta(microseconds=1), max_value=dt.timedelta(days=4000))
any_ttl = st.timedeltas(min_value=dt.timedelta(days=-4000), max_value=dt.timedelta(days=4000))
zones = st.integers(min_value=-14 * 60, max_value=14 * 60).map(lambda m: dt.timezone(dt.timedelta(minutes=m)))


# --------------------------------------------------------------------------
# is_expired
# --------------------------------------------------------------------------

@_PURE
@given(created=instants, age=spans, ttl=ttls)
@example(created=dt.datetime(2026, 11, 5, 12), age=DAY, ttl=DAY)                              # exactly the TTL
@example(created=dt.datetime(2026, 11, 5, 12), age=DAY + dt.timedelta(microseconds=1), ttl=DAY)
@example(created=dt.datetime(2026, 11, 5, 12), age=DAY - dt.timedelta(microseconds=1), ttl=DAY)
def test_expired_means_strictly_older_than_the_ttl(created, age, ttl):
    """For ALL (created, age, ttl): a proposal ``age`` old is expired exactly
    when ``age > ttl`` - to the microsecond, and not AT the TTL."""
    assert is_expired(created, created + age, ttl) is (age > ttl)


@_PURE
@given(created=instants, early=spans, later=spans, ttl=ttls)
def test_a_proposal_never_un_expires_as_time_passes(created, early, later, ttl):
    """For ALL instants: once expired, expired at every later instant; and a
    proposal that is fresh now was fresh at every earlier one."""
    first, second = sorted((early, later))
    if is_expired(created, created + first, ttl):
        assert is_expired(created, created + second, ttl)
    if not is_expired(created, created + second, ttl):
        assert not is_expired(created, created + first, ttl)


@_PURE
@given(created=instants, age=spans, short=ttls, long=ttls)
def test_a_shorter_ttl_never_keeps_alive_what_a_longer_one_expires(created, age, short, long):
    short, long = sorted((short, long))
    if is_expired(created, created + age, long):
        assert is_expired(created, created + age, short)


@_PURE
@given(created=st.one_of(st.none(), instants), now=instants)
def test_with_expiry_disabled_nothing_expires(created, now):
    """ttl None is "expiry disabled": nothing is expired, datable or not."""
    assert is_expired(created, now, None) is False


@_PURE
@given(now=instants, ttl=any_ttl)
def test_a_proposal_that_cannot_be_dated_is_expired(now, ttl):
    """For ALL instants and ALL TTLs: with no ``created_at`` the proposal
    cannot be shown to be fresh, so it is expired - never assumed new."""
    assert is_expired(None, now, ttl) is True


@_PURE
@given(created=instants, age=spans, ttl=ttls)
def test_a_created_in_the_future_proposal_is_not_expired(created, age, ttl):
    """A clock that ran backwards (created after now) yields a non-positive
    age, which no positive TTL calls expired."""
    assert is_expired(created + age, created, ttl) is False


def _same_offset(first: dt.datetime, second: dt.datetime) -> bool:
    return first.astimezone().utcoffset() == second.astimezone().utcoffset()


@settings(deadline=None, suppress_health_check=[HealthCheck.filter_too_much])
@given(created=instants, age=spans, ttl=ttls, zone=zones)
def test_an_aware_now_is_an_instant_whatever_zone_it_is_written_in(created, age, ttl, zone):
    """Stored timestamps are naive LOCAL time (``dt.datetime.now()``). A caller
    that passes a tz-aware ``now`` names an instant: the answer must be the one
    for that instant's local reading, whichever zone it was expressed in -
    never the bare digits of a foreign wall clock.

    (Instants on either side of a daylight-saving change of the local zone are
    left out: there the naive local arithmetic the store relies on is itself
    off by the shift.)
    """
    now_local = created + age
    assume(_same_offset(created, now_local))
    aware_now = now_local.astimezone().astimezone(zone)       # the same instant, written in `zone`
    assume(aware_now.astimezone().replace(tzinfo=None) == now_local)

    assert is_expired(created, aware_now, ttl) is (age > ttl)
    # ... and an aware created_at likewise.
    aware_created = created.astimezone().astimezone(zone)
    assume(aware_created.astimezone().replace(tzinfo=None) == created)
    assert is_expired(aware_created, aware_now, ttl) is (age > ttl)
    assert is_expired(aware_created, now_local, ttl) is (age > ttl)


def test_a_far_zone_does_not_shift_the_age():
    """The pinned case: one hour after creation, written in UTC+14 and in
    UTC-12. Read as bare wall-clock digits one of the two would be most of a
    day away from local time, and a 2h TTL would have expired - or a 30h-old
    proposal would look fresh."""
    created = dt.datetime(2026, 11, 5, 12, 0)
    for hours in (14, -12):
        zone = dt.timezone(dt.timedelta(hours=hours))
        an_hour_later = (created + dt.timedelta(hours=1)).astimezone().astimezone(zone)
        thirty_hours_later = (created + dt.timedelta(hours=30)).astimezone().astimezone(zone)
        assert is_expired(created, an_hour_later, dt.timedelta(hours=2)) is False
        assert is_expired(created, thirty_hours_later, DAY) is True


# --------------------------------------------------------------------------
# proposal_ttl
# --------------------------------------------------------------------------

_numbers = st.one_of(
    st.integers(min_value=-10**6, max_value=10**6),
    st.floats(min_value=-1e6, max_value=1e6, allow_nan=False, allow_infinity=False))


@_PURE
@given(hours=_numbers)
@example(hours=0)
@example(hours=-0.0)
@example(hours=24)
@example(hours=0.5)
def test_a_number_of_hours_is_that_ttl_and_only_a_non_positive_one_disables(hours):
    """For ALL finite numbers: <= 0 disables expiry (None); > 0 is that many
    hours. A positive number NEVER disables the rule."""
    ttl = proposal_ttl(hours)
    if hours <= 0:
        assert ttl is None
    else:
        assert ttl == dt.timedelta(hours=float(hours))
        assert ttl >= dt.timedelta(0)


@_PURE
@given(hours=_numbers)
def test_a_numeric_string_is_read_as_its_number(hours):
    """trader.yaml and environment overrides deliver text: '6' is six hours."""
    assert proposal_ttl(repr(hours)) == proposal_ttl(hours)
    assert proposal_ttl(f'  {hours!r} ') == proposal_ttl(hours)


@pytest.mark.parametrize('missing', [None, ''])
def test_a_missing_ttl_is_the_default_never_disabled(missing):
    assert DEFAULT_PROPOSAL_TTL_HOURS == 24.0
    assert proposal_ttl(missing) == DAY


_NOT_A_NUMBER_OF_HOURS = [True, False, 'soon', ' ', '24h', '1,5', [24], (24,), {'hours': 24}, object(), b'x',
                          dt.timedelta(hours=24), 2 + 0j]
_NOT_FINITE = [float('nan'), float('inf'), float('-inf'), 'nan', 'inf', '-inf', 'NaN', 'Infinity']


@pytest.mark.parametrize('bad', _NOT_A_NUMBER_OF_HOURS, ids=repr)
def test_a_malformed_ttl_fails_loudly_and_names_the_setting(bad):
    """A typo in a safety setting must not silently disable the rule: it
    raises, and the message names the setting and shows the value."""
    with pytest.raises(ValueError) as refusal:
        proposal_ttl(bad)
    assert str(refusal.value) == f'proposal_ttl_hours must be a number of hours, got {bad!r}'
    assert not isinstance(refusal.value, deal.ContractError)


@pytest.mark.parametrize('bad', _NOT_FINITE, ids=repr)
def test_a_non_finite_ttl_fails_loudly_and_names_the_setting(bad):
    """NaN and infinity are numbers to ``float()`` and would otherwise make a
    TTL that nothing ever exceeds (or everything does)."""
    with pytest.raises(ValueError) as refusal:
        proposal_ttl(bad)
    assert str(refusal.value) == f'proposal_ttl_hours must be finite, got {bad!r}'


@_PURE
@given(text=st.one_of(st.text(max_size=12), st.from_regex(r'[+-]?[0-9]{1,4}(\.[0-9]{1,3})?([eE][+-]?[0-9]{1,3})?',
                                                         fullmatch=True)))
@example(text='1E100')          # a number too large for a timedelta: OverflowError, still a refusal
@example(text='-0')
@example(text='1e-300')
def test_no_text_is_read_as_disabled_unless_it_is_a_non_positive_number(text):
    """For ALL strings: the result is the default (empty), a TTL, a refusal -
    or None ONLY when the text is a number that is not positive."""
    try:
        ttl = proposal_ttl(text)
    except (ValueError, OverflowError):
        return
    if text == '':
        assert ttl == DAY
    elif ttl is None:
        assert float(text) <= 0
    else:
        assert float(text) > 0 and ttl == dt.timedelta(hours=float(text))


@pytest.mark.parametrize('huge', [2.4e10, 1e300, 10**400])
def test_a_ttl_too_large_to_represent_raises_rather_than_wrapping(huge):
    """Today's behaviour at the far end: OverflowError (not the ValueError the
    other malformed values get) - loud either way, never a silent TTL."""
    with pytest.raises((OverflowError, ValueError)):
        proposal_ttl(huge)


# --------------------------------------------------------------------------
# proposal_ttl_from_config, describe_ttl
# --------------------------------------------------------------------------

def test_a_config_without_the_key_means_the_default():
    assert proposal_ttl_from_config({}) == DAY
    assert proposal_ttl_from_config({'duckdb_path': '/x', 'proposal_ttl': 1}) == DAY
    assert proposal_ttl_from_config({'proposal_ttl_hours': None}) == DAY


@_PURE
@given(hours=_numbers, other=st.dictionaries(st.sampled_from(['duckdb_path', 'ttl', 'hours']), st.integers()))
def test_the_config_key_is_the_ttl(hours, other):
    assert proposal_ttl_from_config({**other, 'proposal_ttl_hours': hours}) == proposal_ttl(hours)


def test_a_malformed_config_value_fails_loudly():
    with pytest.raises(ValueError, match='proposal_ttl_hours'):
        proposal_ttl_from_config({'proposal_ttl_hours': 'tomorrow'})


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


# --------------------------------------------------------------------------
# The contracts are these statements, live on every call
# --------------------------------------------------------------------------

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


def test_the_contracts_are_enforced_at_runtime(monkeypatch):
    """Not decoration: if the answer were wrong, the call would raise. Shown
    by making the helper the rule depends on return a wrong reading."""
    created, now = dt.datetime(2026, 11, 5, 12), dt.datetime(2026, 11, 9, 12)
    assert is_expired(created, now, DAY) is True
    monkeypatch.setattr(proposal_expiry, '_naive', lambda ts: created)        # every age reads as zero
    with pytest.raises(deal.PostContractError, match='STRICTLY older'):
        is_expired(created, now, DAY)


# --------------------------------------------------------------------------
# The rule where it matters: approval, the listing, the sweep
# --------------------------------------------------------------------------

_MARGIN = dt.timedelta(minutes=5)       # the test's own run time must not sit on the boundary


@settings(max_examples=20, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(instrument=st.sampled_from(CATALOGUE),
       ttl_hours=st.one_of(st.integers(1, 200), st.floats(min_value=0.5, max_value=200)),
       age_fraction=st.one_of(st.floats(min_value=0.0, max_value=0.9), st.floats(min_value=1.1, max_value=30.0)),
       via=st.sampled_from(['approve', 'listing', 'sweep']))
@example(instrument=BHP, ttl_hours=24, age_fraction=35.0, via='approve')
def test_no_proposal_older_than_its_ttl_is_ever_placed(instrument, ttl_hours, age_fraction, via):
    """For ALL (ttl, age): a PENDING proposal older than the TTL places no
    order and ends EXPIRED - whether approval meets it first, or a listing, or
    the sweep; and one younger than the TTL is placed. (Ages within 10% of the
    TTL are not generated: the clock keeps running during the test.)"""
    ttl = dt.timedelta(hours=float(ttl_hours))
    age = ttl * age_fraction
    stale = age > ttl
    assume(abs(age - ttl) > _MARGIN)
    with scratch_duckdb() as path:
        rpc = RecordingRpc()
        sdk = make_sdk(path, rpc, proposal_ttl_hours=ttl_hours)
        proposal_id, _, _ = sdk.propose(instrument.symbol, 'BUY', quantity=3.0, **instrument.hints)
        backdate(sdk._proposal_store(), proposal_id, age, fields=('created_at',))
        if via == 'listing':
            sdk.proposals(status='PENDING')
        elif via == 'sweep':
            sdk.expire_stale_proposals()

        reply = sdk.approve(proposal_id)

        row = sdk._proposal_store().get(proposal_id)
        if stale:
            assert sent(rpc) == [] and not reply.is_success()
            assert row.status == 'EXPIRED' and row.order_ids == []
        else:
            assert reply.is_success(), reply.error
            assert len(sent(rpc)) == 1 and row.status == 'EXECUTED'


@pytest.mark.parametrize('disabled', [0, -1, '0'])
def test_with_expiry_disabled_an_old_proposal_is_still_approvable(tmp_duckdb_path, disabled):
    """``proposal_ttl_hours: 0`` is the documented off switch - and it is the
    only kind of value that is."""
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc, proposal_ttl_hours=disabled)
    proposal_id, _, _ = sdk.propose('BHP', 'BUY', quantity=40.0, **BHP.hints)
    backdate(sdk._proposal_store(), proposal_id, dt.timedelta(days=400))

    assert sdk.expire_stale_proposals()['expired'] == []
    assert sdk.approve(proposal_id).is_success() and len(sent(rpc)) == 1


def test_a_malformed_configured_ttl_stops_approval_before_anything_is_claimed(tmp_duckdb_path):
    """A typo in the setting does not approve on "no rule": approval raises
    before the proposal is claimed, and nothing is sent."""
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc, proposal_ttl_hours='24 hours')
    proposal_id, _, _ = sdk.propose('BHP', 'BUY', quantity=40.0, **BHP.hints)

    with pytest.raises(ValueError, match='proposal_ttl_hours'):
        sdk.approve(proposal_id)

    assert sent(rpc) == [] and sdk._proposal_store().get(proposal_id).status == 'PENDING'
