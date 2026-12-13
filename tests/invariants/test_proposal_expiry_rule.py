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

Stated as documented (the module docstring of ``proposal_expiry``; the comment
on ``proposal_ttl_hours`` in ``config_defaults/trader.yaml``; the written-out
oracle below is not imported from the implementation):

    expired(created, now, ttl)  <=>  ttl is set  and  (created is unknown  or  now - created > ttl)
    ttl(hours): missing -> 24h;  a number <= 0 -> disabled;  a number > 0 -> that many hours;
                anything else -> ValueError naming the setting and the value.

The last section runs the rule where it matters, through ``MMR.approve``, a
listing and the sweep.
(The section after that one does the same for an SDK that was never told a
TTL at all, and for an approval that is asked to "resume" a row nobody ever
claimed.)
(Among the writers of those sections is the one caller that does ask to
resume: a strategy's executor, with everything it attaches to a proposal and
the way it signs the row.)

This file is silent about HOW the module does it. The contracts the two
functions carry, the exact wording of a refusal and the display helper
``describe_ttl`` are mechanism and display: they are tested in
``tests/test_proposal_expiry_contracts.py`` and may change without a revision
here.
"""
from __future__ import annotations

import datetime as dt

import pytest
from hypothesis import HealthCheck, assume, example, given, settings, strategies as st

from approve_pipeline_fakes import (
    AAPL_CALL, BHP, CATALOGUE, RecordingRpc, backdate, make_sdk, scratch_duckdb, sent,
)
from approve_pipeline_fakes import SHOP, executor_proposal
from trader.data.proposal_expiry import (
    DEFAULT_PROPOSAL_TTL_HOURS, is_expired, proposal_ttl, proposal_ttl_from_config,
)
from trader.sdk import MMR
from trader.trading.proposal import ExecutionSpec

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


class _SomeObject:
    """Any object at all. (``object()`` itself prints with its memory address,
    which would make the test's id differ from one run to the next.)"""

    def __repr__(self):
        return '<some object>'


_NOT_A_NUMBER_OF_HOURS = [True, False, 'soon', ' ', '24h', '1,5', [24], (24,), {'hours': 24}, _SomeObject(), b'x',
                          dt.timedelta(hours=24), 2 + 0j]
_NOT_FINITE = [float('nan'), float('inf'), float('-inf'), 'nan', 'inf', '-inf', 'NaN', 'Infinity']


def _names_the_setting_and_shows_the_value(refusal: ValueError, bad) -> None:
    """Whoever reads the refusal can find the line to fix: the name of the
    setting and the value it was given are both in it. (The wording around
    them, and whether the value is shown quoted, are not specified.)"""
    message = str(refusal)
    assert 'proposal_ttl_hours' in message, f'the refusal does not name the setting: {message!r}'
    assert repr(bad) in message or str(bad) in message, (
        f'the refusal does not show the value it was given: {message!r}')


@pytest.mark.parametrize('bad', _NOT_A_NUMBER_OF_HOURS, ids=repr)
def test_a_malformed_ttl_fails_loudly_and_names_the_setting(bad):
    """A typo in a safety setting must not silently disable the rule: it
    raises, and the message names the setting and shows the value."""
    with pytest.raises(ValueError) as refusal:
        proposal_ttl(bad)
    _names_the_setting_and_shows_the_value(refusal.value, bad)


@pytest.mark.parametrize('bad', _NOT_FINITE, ids=repr)
def test_a_non_finite_ttl_fails_loudly_and_names_the_setting(bad):
    """NaN and infinity are numbers to ``float()`` and would otherwise make a
    TTL that nothing ever exceeds (or everything does)."""
    with pytest.raises(ValueError) as refusal:
        proposal_ttl(bad)
    _names_the_setting_and_shows_the_value(refusal.value, bad)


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
# proposal_ttl_from_config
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
@example(instrument=BHP, ttl_hours=24, age_fraction=35.0, via='listing')
@example(instrument=BHP, ttl_hours=24, age_fraction=35.0, via='sweep')
@example(instrument=BHP, ttl_hours=24, age_fraction=0.5, via='listing')
@example(instrument=BHP, ttl_hours=24, age_fraction=0.5, via='sweep')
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
        # A listing and the sweep retire a stale row THEMSELVES - it is not left
        # on offer until someone tries to approve it - and a listing shows
        # exactly the proposals that can still be approved.
        if via == 'listing':
            listed = sdk.proposals(status='PENDING')
            on_offer = set(listed['id']) if len(listed) else set()
            assert (proposal_id in on_offer) is (not stale), 'a listing offered a proposal that cannot be approved'
        elif via == 'sweep':
            sdk.expire_stale_proposals()
        if via != 'approve':
            assert sdk._proposal_store().get(proposal_id).status == ('EXPIRED' if stale else 'PENDING'), via

        reply = sdk.approve(proposal_id)

        row = sdk._proposal_store().get(proposal_id)
        if stale:
            assert sent(rpc) == [] and not reply.is_success()
            assert row.status == 'EXPIRED' and row.order_ids == []
        else:
            assert reply.is_success(), reply.error
            assert len(sent(rpc)) == 1 and row.status == 'EXECUTED'


class _TheExecutorsOwn:
    """Stands for ALL a strategy's executor attaches to a proposal it writes
    (``auto_executor.py::AutoExecutor._submit_intent``): not the two keys of
    the strategy-written proposal below alone, but also that it is
    auto-executed, the conId of its listing under both spellings, the signal's
    risk level and bar, and the reason of a close. The listing is known only
    once the proposal is: ``_as_written`` fills it in."""

    def __repr__(self):
        return "<the executor's own metadata>"


_THE_EXECUTORS_OWN = _TheExecutorsOwn()


def _as_written(writer, instrument, side):
    """What ``writer`` attaches to a proposal to buy or sell ``instrument``.
    The executor's own is built by the model of its ``propose`` call (which
    ``tests/test_approve_pipeline_citations.py`` holds to the executor's
    source): a BUY is its opening, a SELL its close, for a reason. Every
    other writer's is what it is."""
    if writer is _THE_EXECUTORS_OWN:
        return executor_proposal(instrument, side, reason=None if side == 'BUY' else 'time exit')['metadata']
    return writer


# Who wrote the proposal. A strategy's carries the strategy's name (the owner
# label of its order) and the intent id its executor journals the submission
# under; any other writer may name itself, or attach a note, or say nothing.
_WRITERS = st.sampled_from([
    None,
    {'strategy': 'orb_bhp', 'client_intent_id': 'orb_bhp:open:7c1'},
    {'strategy': 'llm'},
    {'note': 'momentum screen', 'batch': 3},
    _THE_EXECUTORS_OWN,
])
_SIZES = st.one_of(st.integers(1, 900).map(lambda quantity: {'quantity': float(quantity)}),
                   st.integers(150_000, 900_000).map(lambda amount: {'amount': float(amount)}))
_STRATEGY_WRITTEN = {'strategy': 'orb_bhp', 'client_intent_id': 'orb_bhp:open:7c1'}


@settings(max_examples=30, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(instrument=st.sampled_from(CATALOGUE), side=st.sampled_from(['BUY', 'SELL']), size=_SIZES,
       writer=_WRITERS, order_type=st.sampled_from(['MARKET', 'LIMIT']),
       ttl_hours=st.one_of(st.integers(1, 200), st.floats(min_value=0.5, max_value=200)),
       age_fraction=st.one_of(st.floats(min_value=0.0, max_value=0.9), st.floats(min_value=1.1, max_value=30.0)))
# The field incident's shape - a MARKET proposal five weeks old - for each kind
# of proposal the rule could be forgotten for: a strategy's, an amount-sized
# one, a SELL, a limit order, an option; and the opposite kind, fresh.
@example(instrument=BHP, side='BUY', size={'quantity': 40.0}, writer=_STRATEGY_WRITTEN, order_type='MARKET',
         ttl_hours=24, age_fraction=35.0)
@example(instrument=BHP, side='BUY', size={'amount': 300_000.0}, writer=None, order_type='MARKET',
         ttl_hours=24, age_fraction=35.0)
@example(instrument=BHP, side='SELL', size={'quantity': 40.0}, writer=None, order_type='MARKET',
         ttl_hours=24, age_fraction=35.0)
@example(instrument=BHP, side='SELL', size={'amount': 300_000.0}, writer=_STRATEGY_WRITTEN, order_type='LIMIT',
         ttl_hours=24, age_fraction=35.0)
@example(instrument=AAPL_CALL, side='BUY', size={'quantity': 2.0}, writer={'strategy': 'llm'},
         order_type='LIMIT', ttl_hours=24, age_fraction=35.0)
@example(instrument=BHP, side='SELL', size={'amount': 300_000.0}, writer=_STRATEGY_WRITTEN, order_type='LIMIT',
         ttl_hours=24, age_fraction=0.5)
# With everything a strategy's executor attaches: its opening, five weeks old; its close, thirty hours old.
@example(instrument=BHP, side='BUY', size={'amount': 300_000.0}, writer=_THE_EXECUTORS_OWN, order_type='MARKET',
         ttl_hours=24, age_fraction=35.0)
@example(instrument=SHOP, side='SELL', size={'quantity': 12.0}, writer=_THE_EXECUTORS_OWN, order_type='MARKET',
         ttl_hours=24, age_fraction=1.25)
def test_the_age_rule_at_approval_holds_for_every_kind_of_proposal(
        instrument, side, size, writer, order_type, ttl_hours, age_fraction):
    """For ALL proposals - bought or sold; sized by a quantity or by an amount;
    written by an operator, by a strategy or by any other writer; at the
    market or at a limit; a stock, an option or a future - and ALL (ttl, age):
    past its TTL, approval sends NOTHING and the proposal ends EXPIRED; within
    it, the order is placed.

    A stale proposal is stale whoever wrote it. The strategy's own is the one
    most likely to be approved by a machine, and an amount-sized one is the
    one that would be re-sized at today's price for a thesis of last month.
    """
    ttl = dt.timedelta(hours=float(ttl_hours))
    age = ttl * age_fraction
    stale = age > ttl
    assume(abs(age - ttl) > _MARGIN)
    writer = _as_written(writer, instrument, side)     # the executor's own names the listing and the side
    with scratch_duckdb() as path:
        rpc = RecordingRpc()
        sdk = make_sdk(path, rpc, proposal_ttl_hours=ttl_hours)
        execution = ExecutionSpec(order_type=order_type, limit_price=100.0 if order_type == 'LIMIT' else None)
        proposal_id, _, _ = sdk.propose(instrument.symbol, side, execution=execution,
                                        metadata=dict(writer) if writer else None, **size, **instrument.hints)
        backdate(sdk._proposal_store(), proposal_id, age, fields=('created_at',))

        reply = sdk.approve(proposal_id)

        row = sdk._proposal_store().get(proposal_id)
        if stale:
            assert sent(rpc) == [] and rpc.trader.orders == [], (
                f'a {age} old proposal was sent against a TTL of {ttl}')
            assert not reply.is_success()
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


# --------------------------------------------------------------------------
# The rule nobody configured, and the flag that is not an exemption
# --------------------------------------------------------------------------
#
# Every SDK above is TOLD its TTL. The harm named at the top of this file is
# the opposite case - "a missing key read as anything but the default" - and
# it is the ordinary one: ~/.config/mmr/trader.yaml is copied from the template
# once and never updated, so an installation older than the setting runs
# without the key. For it the documented default has to hold where it matters.

# The ways an SDK can have been told nothing: no such key; the key left empty
# (YAML reads `proposal_ttl_hours:` as None, an environment override as '');
# and no configuration object at all.
_NEVER_TOLD_A_TTL = {
    'the configuration has no such key': {},
    'the key is there with no value': {'proposal_ttl_hours': None},
    'the key is an empty string': {'proposal_ttl_hours': ''},
    'the SDK has no configuration at all': None,
}


def _an_sdk_that_was_never_told_a_ttl(path: str, rpc: RecordingRpc, how: str) -> MMR:
    config = _NEVER_TOLD_A_TTL[how]
    sdk = make_sdk(path, rpc, **(config or {}))
    if config is None:
        sdk._proposal_store()         # opened while there still is something that says where it is
        del sdk._container
        assert getattr(sdk, '_container', None) is None
    else:
        assert sdk._container.config().get('proposal_ttl_hours') in (None, '')
    return sdk


@pytest.mark.parametrize('via', ['approve', 'listing', 'sweep'])
@pytest.mark.parametrize('how', list(_NEVER_TOLD_A_TTL))
@settings(max_examples=12, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(instrument=st.sampled_from(CATALOGUE), side=st.sampled_from(['BUY', 'SELL']), size=_SIZES, writer=_WRITERS,
       age_hours=st.one_of(st.floats(min_value=0.0, max_value=23.5), st.floats(min_value=24.5, max_value=2000.0)))
# Either side of the default, half an hour away from it: 24 hours is the rule,
# not "about a day" and not "some days".
@example(instrument=BHP, side='BUY', size={'quantity': 40.0}, writer=None, age_hours=24.5)
@example(instrument=BHP, side='BUY', size={'quantity': 40.0}, writer=None, age_hours=23.5)
# The field incident's shape, and a strategy's amount: five weeks, thirty hours.
@example(instrument=AAPL_CALL, side='SELL', size={'quantity': 2.0}, writer={'strategy': 'llm'}, age_hours=35 * 24.0)
@example(instrument=BHP, side='BUY', size={'amount': 300_000.0}, writer=_STRATEGY_WRITTEN, age_hours=30.0)
# With everything a strategy's executor attaches: its close, thirty hours old.
@example(instrument=SHOP, side='SELL', size={'quantity': 12.0}, writer=_THE_EXECUTORS_OWN, age_hours=30.0)
def test_an_installation_that_never_configured_a_ttl_has_the_24_hour_one(
        how, via, instrument, side, size, writer, age_hours):
    """For ALL the ways an SDK can have been told nothing about the TTL, ALL
    kinds of proposal and ALL ages: the rule is the documented default of 24
    hours. A PENDING proposal older than that places no order and ends
    EXPIRED - whether approval meets it first, or a listing, or the sweep -
    and a younger one is placed.

    "No setting" read as "no rule" would switch the age rule off for every
    installation whose trader.yaml predates it, with nobody having asked.
    """
    age = dt.timedelta(hours=age_hours)
    stale = age > DAY
    writer = _as_written(writer, instrument, side)     # the executor's own names the listing and the side
    with scratch_duckdb() as path:
        rpc = RecordingRpc()
        sdk = _an_sdk_that_was_never_told_a_ttl(path, rpc, how)
        proposal_id, _, _ = sdk.propose(instrument.symbol, side, metadata=dict(writer) if writer else None,
                                        **size, **instrument.hints)
        backdate(sdk._proposal_store(), proposal_id, age, fields=('created_at',))
        if via == 'listing':
            listed = sdk.proposals(status='PENDING')
            on_offer = set(listed['id']) if len(listed) else set()
            assert (proposal_id in on_offer) is (not stale), 'a listing offered a proposal that cannot be approved'
        elif via == 'sweep':
            swept = [row['id'] for row in sdk.expire_stale_proposals()['expired']]
            assert swept == ([proposal_id] if stale else []), f'{how}: the sweep of a {age} old proposal'
        if via != 'approve':
            assert sdk._proposal_store().get(proposal_id).status == ('EXPIRED' if stale else 'PENDING'), via

        reply = sdk.approve(proposal_id)

        row = sdk._proposal_store().get(proposal_id)
        if stale:
            assert sent(rpc) == [] and rpc.trader.orders == [], (
                f'{how}: a {age} old proposal was sent - with no TTL configured the rule is 24 hours, not none')
            assert not reply.is_success()
            assert row.status == 'EXPIRED' and row.order_ids == []
        else:
            assert reply.is_success(), f'{how}: a {age} old proposal was refused ({reply.error})'
            assert len(sent(rpc)) == 1 and row.status == 'EXECUTED'


@pytest.mark.parametrize('via', ['approve', 'listing', 'sweep'])
def test_a_trader_yaml_older_than_the_setting_is_read_with_the_24_hour_rule(test_config_file, monkeypatch, via):
    """The same through the real configuration loader: an SDK built from a
    trader.yaml that has no ``proposal_ttl_hours`` line. A proposal thirty
    hours old is expired and never sent; one twenty hours old, in the same
    store, is placed."""
    monkeypatch.delenv('TRADER_CONFIG', raising=False)        # it would replace the file named below
    with open(test_config_file) as config:
        assert 'proposal_ttl' not in config.read(), 'the scenario: the file predates the setting'
    sdk = MMR(config_file=test_config_file)
    assert 'proposal_ttl_hours' not in sdk._container.config()
    rpc = RecordingRpc()
    sdk._client = rpc
    stale, _, _ = sdk.propose('BHP', 'BUY', quantity=40.0, **BHP.hints)
    fresh, _, _ = sdk.propose('AAPL', 'SELL', quantity=2.0, **AAPL_CALL.hints)
    store = sdk._proposal_store()
    backdate(store, stale, dt.timedelta(hours=30), fields=('created_at',))
    backdate(store, fresh, dt.timedelta(hours=20), fields=('created_at',))

    if via == 'listing':
        assert list(sdk.proposals(status='PENDING')['id']) == [fresh], 'a listing offers the fresh one only'
    elif via == 'sweep':
        assert [row['id'] for row in sdk.expire_stale_proposals()['expired']] == [stale], (
            'the sweep expires the one that is thirty hours old')
    refused, placed = sdk.approve(stale), sdk.approve(fresh)

    assert [request['proposal_id'] for request in sent(rpc)] == [fresh], (
        'with no proposal_ttl_hours in the file the rule is 24 hours: the proposal thirty hours old is not '
        'sent, the one twenty hours old is')
    assert not refused.is_success() and placed.is_success(), (refused.error, placed.error)
    assert (store.get(stale).status, store.get(fresh).status) == ('EXPIRED', 'EXECUTED')


@settings(max_examples=30, deadline=None, suppress_health_check=[HealthCheck.too_slow])
@given(instrument=st.sampled_from(CATALOGUE), side=st.sampled_from(['BUY', 'SELL']), size=_SIZES,
       writer=_WRITERS, order_type=st.sampled_from(['MARKET', 'LIMIT']),
       ttl_hours=st.one_of(st.integers(1, 200), st.floats(min_value=0.5, max_value=200)),
       age_fraction=st.one_of(st.floats(min_value=0.0, max_value=0.9), st.floats(min_value=1.1, max_value=30.0)),
       resume=st.booleans())
# A PENDING proposal three days old, approved with the resume flag.
@example(instrument=BHP, side='BUY', size={'quantity': 40.0}, writer=None, order_type='MARKET',
         ttl_hours=24, age_fraction=3.0, resume=True)
@example(instrument=BHP, side='SELL', size={'amount': 300_000.0}, writer=_STRATEGY_WRITTEN, order_type='LIMIT',
         ttl_hours=24, age_fraction=35.0, resume=True)
@example(instrument=AAPL_CALL, side='BUY', size={'quantity': 2.0}, writer={'strategy': 'llm'},
         order_type='LIMIT', ttl_hours=6, age_fraction=1.5, resume=True)
# ... and the other way round: the flag does not get a fresh proposal refused.
@example(instrument=BHP, side='SELL', size={'amount': 300_000.0}, writer=_STRATEGY_WRITTEN, order_type='LIMIT',
         ttl_hours=24, age_fraction=0.5, resume=True)
# The caller that DOES ask to resume is a strategy's executor, for its own
# proposals. With everything it attaches: its BUY of 40, three days old; its
# close, thirty hours old; and its close of this morning, which is placed.
@example(instrument=BHP, side='BUY', size={'quantity': 40.0}, writer=_THE_EXECUTORS_OWN, order_type='MARKET',
         ttl_hours=24, age_fraction=3.0, resume=True)
@example(instrument=SHOP, side='SELL', size={'quantity': 12.0}, writer=_THE_EXECUTORS_OWN, order_type='MARKET',
         ttl_hours=24, age_fraction=1.25, resume=True)
@example(instrument=SHOP, side='SELL', size={'quantity': 12.0}, writer=_THE_EXECUTORS_OWN, order_type='MARKET',
         ttl_hours=24, age_fraction=0.25, resume=True)
def test_asking_to_resume_exempts_no_proposal_that_was_never_claimed(
        instrument, side, size, writer, order_type, ttl_hours, age_fraction, resume):
    """For ALL proposals - as in the property above - ALL (ttl, age), and BOTH
    ways of asking, ``approve(id)`` and ``approve(id, resume=True)``: a row
    that is still PENDING is judged by its age. Past its TTL nothing is sent
    and it ends EXPIRED; within it, the order is placed.

    Only a claim somebody holds - an APPROVED row, which may already have an
    order at the broker - is exempt from ageing out. The word "resume" on a
    row nobody ever claimed is not a claim: it is a first approval, of a
    proposal whose prices and sizing are as old as the proposal is.

    Whoever wrote it: the one caller that asks to resume in production is a
    strategy's executor, for a proposal it wrote itself, so a rule that
    exempted "the executor's own" would exempt every proposal the flag is
    ever used on.
    """
    ttl = dt.timedelta(hours=float(ttl_hours))
    age = ttl * age_fraction
    stale = age > ttl
    assume(abs(age - ttl) > _MARGIN)
    writer = _as_written(writer, instrument, side)     # the executor's own names the listing and the side
    with scratch_duckdb() as path:
        rpc = RecordingRpc()
        sdk = make_sdk(path, rpc, proposal_ttl_hours=ttl_hours)
        execution = ExecutionSpec(order_type=order_type, limit_price=104.5 if order_type == 'LIMIT' else None)
        proposal_id, _, _ = sdk.propose(instrument.symbol, side, execution=execution,
                                        metadata=dict(writer) if writer else None, **size, **instrument.hints)
        backdate(sdk._proposal_store(), proposal_id, age, fields=('created_at',))
        assert sdk._proposal_store().get(proposal_id).status == 'PENDING'

        reply = sdk.approve(proposal_id, resume=resume)

        row = sdk._proposal_store().get(proposal_id)
        asked = 'approve(resume=True)' if resume else 'approve()'
        if stale:
            assert sent(rpc) == [] and rpc.trader.orders == [], (
                f'{asked} sent a {age} old PENDING proposal against a TTL of {ttl}')
            assert not reply.is_success()
            assert row.status == 'EXPIRED' and row.order_ids == []
        else:
            assert reply.is_success(), f'{asked}: {reply.error}'
            assert len(sent(rpc)) == 1 and row.status == 'EXECUTED'


@pytest.mark.parametrize('asked', ['approve()', 'approve(resume=True)'])
@pytest.mark.parametrize('age_hours', [30.0, 20.0], ids=['thirty hours old', 'twenty hours old'])
@pytest.mark.parametrize('what', ['its opening', 'its close'])
def test_the_executors_own_proposal_is_judged_by_its_age_however_approval_is_asked_for(
        tmp_duckdb_path, what, age_hours, asked):
    """The properties above tell a writer by the metadata it attaches. A
    strategy's executor signs the ROW as well - its name as the source, the
    way its reasoning begins, the signal's probability as the confidence -
    and it is the one caller in production that asks to resume (both are read
    out of its source by ``tests/test_approve_pipeline_citations.py``).
    Written argument for argument the way the executor writes it, and still
    PENDING: thirty hours old against the 24-hour rule its proposal is
    EXPIRED and nothing is sent, whichever way approval is asked for; twenty
    hours old it is placed, under the strategy's name and the executor's own
    intent id.

    An exemption for "the executor's own proposal, resumed" - however the
    executor's own were recognised: by a metadata key, by its source, by its
    reasoning - would be an exemption for every proposal the flag is ever
    used on.
    """
    written = (executor_proposal(BHP, 'BUY', amount=300_000.0) if what == 'its opening'
               else executor_proposal(SHOP, 'SELL', quantity=12.0, reason='time exit'))
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc, proposal_ttl_hours=24)
    proposal_id, _, _ = sdk.propose(**written)
    row = sdk._proposal_store().get(proposal_id)
    assert (row.source, row.metadata['auto_executed'], row.status) == ('strategy:orb_bhp', True, 'PENDING')
    assert row.reasoning.startswith('auto-executed ') and row.confidence == 0.8
    backdate(sdk._proposal_store(), proposal_id, dt.timedelta(hours=age_hours), fields=('created_at',))

    reply = sdk.approve(proposal_id, resume=True) if asked == 'approve(resume=True)' else sdk.approve(proposal_id)

    row = sdk._proposal_store().get(proposal_id)
    if age_hours > 24:
        assert sent(rpc) == [] and rpc.trader.orders == [], (
            f"{asked} sent the executor's own proposal, {age_hours:g} hours old against a TTL of 24")
        assert not reply.is_success()
        assert row.status == 'EXPIRED' and row.order_ids == []
    else:
        assert reply.is_success(), f'{asked}: {reply.error}'
        (request,) = sent(rpc)
        assert (request['algo_name'], request['client_intent_id']) == (
            'orb_bhp', written['metadata']['client_intent_id'])
        assert row.status == 'EXECUTED'
