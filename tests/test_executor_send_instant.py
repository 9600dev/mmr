"""An opening market order must not be SENT outside the regular session.

IB holds a market order sent outside the regular session until the next one
opens: the entry fills the next morning (or on Monday) on a signal nobody would
still act on. The executor's rule (2026-11-15) refuses an OPEN whose order would
go out then, and judged ONE instant: the END of the signal bar
(``bar_ts + interval``), on the assumption that the bar is acted on as it
completes.

It is not. A bar is dispatched by the first tick AFTER it ends, and for a thin
name that tick can be a minute or two away; the stale-bar gate allows a bar up
to three intervals old. So there was a window - the stale-bar budget - in which
the bar's end is inside the session, the rule said "allowed", and the order was
proposed and approved after the bell.

BUG-20, FIXED (unit D70; the owner's decision 45: "Yes, opens only, failing
closed"). The executor now judges TWO instants, in this order: the end of the
signal bar, as before and with the refusal text it always had, and the instant
it acts (``AutoExecutor._now_utc()``), through
``market_session.send_open_refusal``. Both must be inside the regular session
of the instrument's listing venue. The second is judged twice: in
``_execute_open``, before any intent or proposal exists, and again in
``_submit_intent`` just before a BUY is approved (the proposal's sizing in
between can take seconds), where a refusal ends the opening exactly as a
revoked authority does at the same place. The same instruments are outside
the rule as before - a daily-or-slower bar, ``CASH`` / ``CRYPTO``, a listing
venue that is unknown or has no calendar - and every uncertainty is a
refusal. No close passes through either place
(tests/test_executor_send_instant_exits.py is the differential of exits).

The six rows that were strict xfails until then - sent after the close, into
the ASX closing auction's end, or after an early close, with the bar's end
inside the session - are refused now: nothing proposed, nothing approved, no
intent.

Every row states the property the same way: IF the executor opened, the instant
the order was sent is inside the venue's regular session. The rows that pass
show the rule as designed still holds and where the window ends. Every bar here
is timezone-aware and the clock is the send instant itself; none of this
depends on the naive-timestamp convention of the older executor fixtures.

THE FIXTURES CAME FIRST (D69, decision 45). Measured 2026-12-11 with a
send-instant check seeded into ``_execute_open``: 260 other tests of this
package failed with the six rows, every one refused as "ASX regular session
closed at 16:10; a market order sent at 20:39 Australia/Sydney". None of them
was about the session: they took ``make_work``'s naive bar - 10:39, read by
the session rule as the venue's wall clock - and a clock showing the same
digits in UTC, which is 20:39 in Sydney. The fixtures now hand the executor an
AWARE bar and a clock in that bar's own zone, both inside the regular session
of the fixture instrument's listing venue
(``review.test_review_strategy_contract``: ``make_work``, ``AWARE_TS``,
``FIXTURE_NOW``, the LSE listing of ``LifecycleSDK``; the same in
tests/test_auto_executor.py, tests/executor_model_broker.py and
tests/stale_state_support.py). One fixture was not moved, because it is not
this package's to move: tests/invariants/test_manifest.py (human-owned) opens
a holding through its own naive bar and a clock showing the same digits in
UTC, on an ASX listing, and with the rule built that opening is refused in
its two tests that need a holding. Its fixture lines are the owner's.

Every size, price and id below is invented.
"""
import logging
from types import SimpleNamespace

import pandas as pd
import pytest

from test_intent_support import CONID, OWNER, SnapshotSDK, make_work
from trader.data import market_session
from trader.data.market_session import order_calendar, regular_session_refusal, send_open_refusal
from trader.strategy import auto_executor as auto_executor_module
from trader.strategy.auto_executor import AutoExecutor

NASDAQ = dict(exchange='SMART', primary='NASDAQ', currency='USD', zone='America/New_York')
ASX = dict(exchange='ASX', primary='ASX', currency='AUD', zone='Australia/Sydney')

def _send(tmp_path, monkeypatch, *, venue, bar, interval, sent, sec_type='STK'):
    """One BUY on the bar starting at ``bar`` (venue wall clock), processed at ``sent``."""
    monkeypatch.delenv('MMR_AUTO_EXECUTE_DISABLED', raising=False)
    monkeypatch.delenv('MMR_STALE_BAR_MULTIPLE', raising=False)
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '0')
    bar_ts = pd.Timestamp(bar, tz=venue['zone'])
    sent_at = pd.Timestamp(sent, tz=venue['zone'])
    monkeypatch.setattr(AutoExecutor, '_now_utc', lambda self: sent_at.tz_convert('UTC').to_pydatetime())
    sdk = SnapshotSDK()
    sdk.secdef = SimpleNamespace(symbol='WDS', exchange=venue['exchange'], primaryExchange=venue['primary'],
                                 currency=venue['currency'], secType=sec_type, conId=CONID)
    executor = AutoExecutor(str(tmp_path / 'send.duckdb'), paper_trading=True, cooldown_seconds=0,
                            sdk_factory=lambda: sdk)
    executor._process_signal(make_work(bar_ts=bar_ts, bar_size_seconds=float(interval), quantity=140))
    calendar = order_calendar(venue['exchange'], venue['primary'], sec_type)
    rows = executor.state.db.execute(
        'SELECT decision, reason FROM auto_exec_bar_log WHERE strategy=?', [OWNER], fetch='all')
    opened = bool(sdk.propose_calls)
    return SimpleNamespace(opened=opened, sdk=sdk, rows=rows, executor=executor,
                           sent_outside=regular_session_refusal(sent_at, calendar))


# (id, venue, bar start, interval s, the instant the tick that completed the bar arrived)
CASES = [
    # -- acted on as the bar completes: what the rule was designed for --------
    pytest.param(NASDAQ, '2026-11-25 10:30', 60, '2026-11-25 10:31:00', id='mid-session'),
    pytest.param(NASDAQ, '2026-11-25 15:58', 60, '2026-11-25 15:59:00', id='second-to-last-bar-at-its-end'),
    pytest.param(NASDAQ, '2026-11-25 15:58', 60, '2026-11-25 15:59:59', id='one-second-before-the-bell'),
    pytest.param(NASDAQ, '2026-11-25 15:59', 60, '2026-11-25 16:00:00', id='last-bar-completes-at-the-close'),
    pytest.param(NASDAQ, '2026-11-25 15:59', 60, '2026-11-25 16:00:20', id='last-bar-late-tick'),
    pytest.param(ASX, '2026-07-06 16:08', 60, '2026-07-06 16:09:10', id='asx-second-to-last-bar'),
    pytest.param(ASX, '2026-07-06 16:09', 60, '2026-07-06 16:10:05', id='asx-last-bar'),
    pytest.param(NASDAQ, '2026-11-27 12:58', 60, '2026-11-27 12:59:30', id='early-close-second-to-last-bar'),
    # -- past the stale-bar budget the open is refused anyway: the window ends
    pytest.param(NASDAQ, '2026-11-25 15:58', 60, '2026-11-25 16:01:01', id='older-than-three-intervals'),
    # -- the window: bar end inside the session, order sent after it. These six
    #    opened until BUG-20 was fixed (D70) and are refused now ------------
    pytest.param(NASDAQ, '2026-11-25 15:58', 60, '2026-11-25 16:00:00', id='sent-at-the-bell'),
    pytest.param(NASDAQ, '2026-11-25 15:58', 60, '2026-11-25 16:00:20', id='thin-name-20s-after-the-bell'),
    pytest.param(NASDAQ, '2026-11-25 15:57', 60, '2026-11-25 16:00:00', id='three-intervals-old-at-the-bell'),
    pytest.param(NASDAQ, '2026-11-25 15:30', 900, '2026-11-25 16:14:00', id='fifteen-minute-bar-sent-at-16-14'),
    pytest.param(ASX, '2026-07-06 16:08', 60, '2026-07-06 16:10:30', id='asx-after-the-closing-auction'),
    pytest.param(NASDAQ, '2026-11-27 12:58', 60, '2026-11-27 13:00:30', id='after-an-early-close'),
]


@pytest.mark.parametrize('venue,bar,interval,sent', CASES)
def test_an_opening_is_only_sent_inside_the_regular_session(tmp_path, monkeypatch, venue, bar, interval, sent):
    outcome = _send(tmp_path, monkeypatch, venue=venue, bar=bar, interval=interval, sent=sent)
    if outcome.opened:
        assert outcome.sent_outside is None, (
            f'a market BUY was proposed and approved at {sent} {venue["zone"]}: {outcome.sent_outside}')
    else:
        assert outcome.sdk.approve_calls == [] and outcome.sdk.broker == {}
        assert outcome.executor.intents.all(strategy=OWNER, conid=CONID) == []


@pytest.mark.parametrize('bar,sent,opens', [
    ('2026-11-25 10:30', '2026-11-25 10:31:00', True),
    ('2026-11-25 15:58', '2026-11-25 15:59:00', True),
    ('2026-11-25 15:58', '2026-11-25 15:59:59', True),
    ('2026-11-25 15:59', '2026-11-25 16:00:00', False),
    ('2026-11-25 15:59', '2026-11-25 16:00:20', False),
])
def test_the_rule_as_designed_judges_the_end_of_the_bar(tmp_path, monkeypatch, bar, sent, opens):
    """Both directions, so the property above cannot be met by refusing
    everything: a bar whose end is inside the session, acted on inside it,
    opens; the bar that completes AT the close does not."""
    outcome = _send(tmp_path, monkeypatch, venue=NASDAQ, bar=bar, interval=60, sent=sent)
    assert outcome.opened is opens
    if opens:
        assert outcome.sdk.approve_calls == [100] and outcome.sdk.broker[CONID] == 140
        assert outcome.sent_outside is None
    else:
        (decision, reason), = outcome.rows
        assert decision == 'refused'
        assert reason == ('NASDAQ regular session closed at 16:00; a market order sent at 16:00 '
                          'America/New_York is held until the next session')


def test_the_window_is_bounded_by_the_stale_bar_budget(tmp_path, monkeypatch):
    """One second past three intervals the open is refused - as STALE, by the
    freshness gate, not by this rule. That budget is the width of the window in
    which the session rule can be wrong."""
    late = _send(tmp_path, monkeypatch, venue=NASDAQ, bar='2026-11-25 15:58', interval=60,
                 sent='2026-11-25 16:01:01')
    (decision, reason), = late.rows
    assert not late.opened and decision == 'skip' and reason.startswith('stale_bar: bar age 181s > 3x')


# ---------------------------------------------------------------------------
# The rule as built (D70): two instants, the bar's end first.
# ---------------------------------------------------------------------------

LATE = ('NASDAQ regular session closed at 16:00; a market order sent at 16:00 '
        'America/New_York is held until the next session')


@pytest.mark.parametrize('bar,sent,reason', [
    # The bar ended before the open and is acted on after it: the send instant
    # alone would let it through. The bar's end still decides.
    ('2026-11-25 09:28', '2026-11-25 09:30:10',
     'NASDAQ regular session has not opened (09:30); a market order sent at 09:29 '
     'America/New_York is held until it does'),
    # Both instants are after the close: the text is the bar-end rule's (16:00),
    # not the send instant's (16:01) - the bar's end is judged FIRST.
    ('2026-11-25 15:59', '2026-11-25 16:01:30', LATE),
], ids=['bar-ended-before-the-open-sent-after-it', 'both-outside-the-text-is-the-bar-ends'])
def test_the_send_instant_is_judged_as_well_as_the_bars_end_never_instead(tmp_path, monkeypatch, bar, sent, reason):
    outcome = _send(tmp_path, monkeypatch, venue=NASDAQ, bar=bar, interval=60, sent=sent)
    assert not outcome.opened and outcome.sdk.approve_calls == [] and outcome.sdk.broker == {}
    assert [tuple(row) for row in outcome.rows] == [('refused', reason)]


def test_an_entry_refused_for_its_send_instant_is_a_policy_refusal_and_costs_nothing(tmp_path, monkeypatch, caplog):
    """WARNING, never ERROR; one ``refused`` row that says when it would have
    been sent; nothing proposed and no intent; and the next bar is free: the
    same executor opens on a bar acted on inside the next session."""
    with caplog.at_level(logging.INFO):
        outcome = _send(tmp_path, monkeypatch, venue=NASDAQ, bar='2026-11-25 15:58', interval=60,
                        sent='2026-11-25 16:00:20')
    assert not outcome.opened and [tuple(row) for row in outcome.rows] == [('refused', LATE)]
    said = [record for record in caplog.records if 'refused' in record.getMessage() and LATE in record.getMessage()]
    assert [record.levelno for record in said] == [logging.WARNING]
    assert not [record for record in caplog.records if record.levelno >= logging.ERROR]
    executor, sdk = outcome.executor, outcome.sdk
    assert executor.intents.all(strategy=OWNER, conid=CONID) == [] and sdk.proposals == {}

    again = pd.Timestamp('2026-11-27 10:31:05', tz='America/New_York')
    monkeypatch.setattr(AutoExecutor, '_now_utc', lambda self: again.tz_convert('UTC').to_pydatetime())
    executor._process_signal(make_work(bar_ts=pd.Timestamp('2026-11-27 10:30', tz='America/New_York'),
                                       bar_size_seconds=60.0, quantity=140))
    assert sdk.approve_calls == [100] and sdk.broker[CONID] == 140


def _grid():
    """(venue, bar start, send instant, the close): one second apart across the
    close of an ordinary day, of an early close and of the ASX closing auction,
    for every one-minute bar the stale-bar gate still admits at that instant."""
    cases = []
    for venue, day, close in [(NASDAQ, '2026-11-25', '16:00:00'), (NASDAQ, '2026-11-27', '13:00:00'),
                              (ASX, '2026-07-06', '16:10:00')]:
        bell = pd.Timestamp(f'{day} {close}', tz=venue['zone'])
        for minutes_before in (3, 2, 1):
            bar = bell - pd.Timedelta(minutes=minutes_before)
            for offset in (-2, -1, 0, 1):
                sent = bell + pd.Timedelta(seconds=offset)
                if bar + pd.Timedelta(seconds=60) <= sent <= bar + pd.Timedelta(seconds=180):
                    cases.append(pytest.param(venue, bar, sent, bell,
                                              id=f"{venue['primary']}-{day}-bar-{bar:%H:%M}-sent-{sent:%H:%M:%S}"))
    return cases


@pytest.mark.parametrize('venue,bar,sent,bell', _grid())
def test_an_entry_is_proposed_exactly_when_both_instants_are_inside(tmp_path, monkeypatch, venue, bar, sent, bell):
    outcome = _send(tmp_path, monkeypatch, venue=venue, bar=str(bar.tz_localize(None)), interval=60,
                    sent=str(sent.tz_localize(None)))
    both_inside = bool(bar + pd.Timedelta(seconds=60) < bell and sent < bell)
    assert outcome.opened is both_inside
    if not both_inside:
        (decision, reason), = outcome.rows
        assert decision == 'refused' and f'regular session closed at {bell:%H:%M}' in reason
        assert outcome.executor.intents.all(strategy=OWNER, conid=CONID) == []


def test_the_grid_has_both_answers_on_every_close():
    """The property above would hold on a grid that only ever refused."""
    for day in ('NASDAQ-2026-11-25', 'NASDAQ-2026-11-27', 'ASX-2026-07-06'):
        cases = [case.values for case in _grid() if case.id.startswith(day)]
        answers = {bool(bar + pd.Timedelta(seconds=60) < bell and sent < bell) for _venue, bar, sent, bell in cases}
        assert answers == {True, False}, day
        # ... and the row the unit exists for: the bar ended inside, the send did not.
        assert any(bar + pd.Timedelta(seconds=60) < bell <= sent for _venue, bar, sent, bell in cases), day


# ---------------------------------------------------------------------------
# market_session.send_open_refusal: the pure rule.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('exchange,primary,zone,first,last', [
    ('SMART', 'NASDAQ', 'America/New_York', '2026-11-25 00:00', '2026-11-30 23:59'),   # a holiday, an early close, a weekend
    ('ASX', 'ASX', 'Australia/Sydney', '2026-07-03 00:00', '2026-07-06 23:59'),        # a weekend
    ('SEHK', 'SEHK', 'Asia/Hong_Kong', '2026-07-06 00:00', '2026-07-07 23:59'),        # a lunch break
])
def test_for_an_intraday_bar_on_a_listed_stock_it_is_the_regular_session_at_that_instant(
        exchange, primary, zone, first, last):
    calendar = order_calendar(exchange, primary, 'STK')
    assert calendar
    answers = set()
    for instant in pd.date_range(pd.Timestamp(first, tz=zone), pd.Timestamp(last, tz=zone), freq='7min'):
        expected = regular_session_refusal(instant, calendar)
        for interval in (60, 900, 3600, 86399):
            assert send_open_refusal(instant, interval, exchange, primary, 'STK') == expected, (instant, interval)
        answers.add(expected is None)
        # Outside the rule, whatever the instant: a daily-or-slower bar, a
        # round-the-clock type, a venue that is only a router or is not mapped.
        assert send_open_refusal(instant, 86400, exchange, primary, 'STK') is None
        assert send_open_refusal(instant, 604800.0, exchange, primary, 'STK') is None
        assert send_open_refusal(instant, 60, exchange, primary, 'CASH') is None
        assert send_open_refusal(instant, 60, exchange, primary, 'crypto') is None
        assert send_open_refusal(instant, 60, 'SMART', '', 'STK') is None
        assert send_open_refusal(instant, 60, 'NOWHERE', '', 'STK') is None
    assert answers == {True, False}


@pytest.mark.parametrize('sent,inside', [
    ('2026-11-25 09:29:59', False), ('2026-11-25 09:30:00', True),      # half-open: the open is inside
    ('2026-11-25 15:59:59', True), ('2026-11-25 16:00:00', False),      # ... and the close is not
    ('2026-11-27 12:59:59', True), ('2026-11-27 13:00:00', False),      # an early close is the close
    ('2026-11-26 11:00:00', False),                                     # Thanksgiving
    ('2026-11-28 11:00:00', False),                                     # a Saturday
])
def test_the_session_is_half_open_and_an_early_close_a_holiday_and_a_weekend_are_outside(sent, inside):
    refusal = send_open_refusal(pd.Timestamp(sent, tz='America/New_York'), 60, 'SMART', 'NASDAQ', 'STK')
    assert (refusal is None) is inside, refusal


def test_the_lunch_break_is_outside():
    refusal = send_open_refusal(pd.Timestamp('2026-07-06 12:30', tz='Asia/Hong_Kong'), 60, 'SEHK', 'SEHK', 'STK')
    assert refusal is not None and 'trading break' in refusal
    assert send_open_refusal(pd.Timestamp('2026-07-06 11:30', tz='Asia/Hong_Kong'), 60, 'SEHK', 'SEHK', 'STK') is None


@pytest.mark.parametrize('interval', [None, 'a minute', 0, -60, float('nan'), float('inf'), float('-inf')])
def test_an_interval_that_is_not_a_positive_number_is_a_refusal_wherever_and_whenever(interval):
    """Without the interval the rule cannot be said not to apply (a daily bar
    is outside it): refused, also inside the session and also for a venue or a
    type the rule would not have applied to."""
    inside = pd.Timestamp('2026-11-25 10:31', tz='America/New_York')
    for exchange, primary, sec_type in [('SMART', 'NASDAQ', 'STK'), ('SMART', '', 'STK'), ('IDEALPRO', '', 'CASH')]:
        refusal = send_open_refusal(inside, interval, exchange, primary, sec_type)
        assert refusal is not None and 'bar interval unknown' in refusal and 'fail-closed' in refusal


@pytest.mark.parametrize('sent', [None, 'not an instant', float('nan'), pd.NaT, object()],
                         ids=['None', 'text', 'nan', 'NaT', 'an object'])
def test_an_instant_that_cannot_be_read_is_a_refusal(sent):
    refusal = send_open_refusal(sent, 60, 'SMART', 'NASDAQ', 'STK')
    assert refusal is not None and 'not evaluable' in refusal and 'fail-closed' in refusal


def test_a_calendar_that_cannot_answer_is_a_refusal(monkeypatch):
    monkeypatch.setattr(market_session, 'regular_session',
                        lambda calendar_name, day: market_session.SessionLookup(None, False))
    refusal = send_open_refusal(pd.Timestamp('2026-11-25 10:31', tz='America/New_York'), 60, 'SMART', 'NASDAQ', 'STK')
    assert refusal is not None and 'not evaluable' in refusal and 'fail-closed' in refusal


def test_the_executor_hands_the_rule_its_own_clock_and_the_listing_it_resolved(tmp_path, monkeypatch):
    """The instant judged is ``_now_utc()`` itself - an aware UTC instant, not
    a wall-clock reading without a zone, which the session rule would read as
    the venue's own time - with the bar's interval and the venue and type the
    conId resolved to."""
    asked = []

    def recorded(sent_at, bar_seconds, exchange, primary_exchange='', sec_type=''):
        asked.append((sent_at, bar_seconds, exchange, primary_exchange, sec_type))
        return 'refused by the test'

    monkeypatch.setattr(auto_executor_module, 'send_open_refusal', recorded)
    outcome = _send(tmp_path, monkeypatch, venue=NASDAQ, bar='2026-11-25 10:30', interval=60,
                    sent='2026-11-25 10:31:07')
    assert not outcome.opened and [tuple(row) for row in outcome.rows] == [('refused', 'refused by the test')]
    (sent_at, bar_seconds, exchange, primary, sec_type), = asked
    assert sent_at.tzinfo is not None and sent_at.utcoffset().total_seconds() == 0
    assert pd.Timestamp(sent_at) == pd.Timestamp('2026-11-25 10:31:07', tz='America/New_York')
    assert (bar_seconds, exchange, primary, sec_type) == (60.0, 'NASDAQ', '', 'STK')


# ---------------------------------------------------------------------------
# The second judgement: just before the BUY is approved.
# ---------------------------------------------------------------------------

LONDON = 'Europe/London'
SIZED_ACROSS = ('LSE regular session closed at 16:30; a market order sent at 16:30 '
                'Europe/London is held until the next session')


def _sized_across(tmp_path, monkeypatch, *, after_propose):
    """A BUY on the LSE's 16:27 bar, acted on at 16:29:50 - both instants
    inside the session - whose proposal (the real proposer and proposal store)
    is created while the clock moves to ``after_propose``."""
    from test_auto_executor import _native_open_proposal_boundary
    clock = [pd.Timestamp('2026-07-06 16:29:50', tz=LONDON)]
    moves_to = [pd.Timestamp(after_propose, tz=LONDON)]
    monkeypatch.setattr(AutoExecutor, '_now_utc', lambda self: clock[0].tz_convert('UTC').to_pydatetime())
    executor, sdk, store, _reads = _native_open_proposal_boundary(tmp_path, monkeypatch)
    executor.authority_check = lambda strategy, generation: True
    real_propose = sdk.propose

    def propose(**kwargs):
        result = real_propose(**kwargs)
        if moves_to[0] is not None:
            clock[0] = moves_to[0]
        return result

    sdk.propose = propose
    bar = pd.Timestamp('2026-07-06 16:27', tz=LONDON)
    executor._process_signal(make_work(bar_ts=bar, quantity=4, deployment_generation='generation-1'))
    opening, = executor.intents.all(kind='OPEN')
    rows = [tuple(row) for row in executor.state.db.execute(
        'SELECT action, decision, reason FROM auto_exec_bar_log WHERE strategy=? ORDER BY created',
        [OWNER], fetch='all')]
    return SimpleNamespace(executor=executor, sdk=sdk, store=store, opening=opening, rows=rows, clock=clock,
                           moves_to=moves_to)


def test_an_opening_sized_across_the_bell_is_not_approved(tmp_path, monkeypatch, caplog):
    """Ended as a revoked authority is at the same place: the proposal this
    attempt created is withdrawn, the intent is REJECTED with the reason, one
    WARNING and one ``refused`` row say it, nothing is approved - and the key
    is free: the next session's bar opens."""
    with caplog.at_level(logging.INFO):
        run = _sized_across(tmp_path, monkeypatch, after_propose='2026-07-06 16:30:05')
    executor, sdk, store, opening = run.executor, run.sdk, run.store, run.opening
    try:
        assert sdk.approve_calls == [] and sdk.broker == {}, 'nothing is approved'
        assert opening['status'] == 'REJECTED'
        assert opening['payload']['error'] == f'not sent: {SIZED_ACROSS}'
        number = opening['payload']['proposal_id']
        proposal = store.get(number)
        assert proposal.metadata['client_intent_id'] == opening['intent_id']
        assert str(getattr(proposal.status, 'value', proposal.status)) == 'REJECTED', 'withdrawn, not left approvable'
        assert proposal.rejection_reason == f'not sent: {SIZED_ACROSS}'
        assert run.rows == [('BUY', 'refused', f'opening stopped before approval: {SIZED_ACROSS}')]
        said = [record for record in caplog.records if 'opening stopped before approval' in record.getMessage()]
        assert [record.levelno for record in said] == [logging.WARNING]
        assert said[0].getMessage() == (
            f'auto-executor: {OWNER} conId {CONID} BUY - opening stopped before approval: {SIZED_ACROSS}; '
            f'proposal #{number} was not approved and nothing was sent')
        assert not [record for record in caplog.records if record.levelno >= logging.ERROR]
        assert executor.intents.all(strategy=OWNER, conid=CONID, active=True) == []

        run.clock[0], run.moves_to[0] = pd.Timestamp('2026-07-07 10:31:05', tz=LONDON), None
        executor._process_signal(make_work(bar_ts=pd.Timestamp('2026-07-07 10:30', tz=LONDON), quantity=4,
                                           deployment_generation='generation-1'))
        assert len(sdk.approve_calls) == 1 and sdk.approve_calls[0] != number, 'the next session\'s bar opens'
    finally:
        executor.intents.journal.close()


def test_an_opening_sized_inside_the_session_is_put_to_approval(tmp_path, monkeypatch):
    """The control: the clock moves while the proposal is sized and stays
    inside the session. The proposal reaches ``approve`` and is not withdrawn.
    (This fixture's broker stand-in knows only proposals it made itself, so
    what the approval then answers is not this test's.)"""
    run = _sized_across(tmp_path, monkeypatch, after_propose='2026-07-06 16:29:58')
    try:
        number = run.opening['payload']['proposal_id']
        assert run.sdk.approve_calls == [number]
        assert run.opening['status'] != 'REJECTED'
        assert str(getattr(run.store.get(number).status, 'value', run.store.get(number).status)) == 'PENDING'
        assert not [row for row in run.rows if row[1] == 'refused']
    finally:
        run.executor.intents.journal.close()
