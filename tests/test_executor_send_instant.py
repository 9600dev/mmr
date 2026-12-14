"""An opening market order must not be SENT outside the regular session.

IB holds a market order sent outside the regular session until the next one
opens: the entry fills the next morning (or on Monday) on a signal nobody would
still act on. The executor's rule (2026-11-15) refuses an OPEN whose order would
go out then, and judges ONE instant: the END of the signal bar
(``bar_ts + interval``), on the assumption that the bar is acted on as it
completes.

It is not. A bar is dispatched by the first tick AFTER it ends, and for a thin
name that tick can be a minute or two away; the stale-bar gate allows a bar up
to three intervals old. So there is a window - the stale-bar budget - in which
the bar's end is inside the session, the rule says "allowed", and the order is
proposed and approved after the bell.

BUG-20 (strict xfails): the rows below marked with it are sent after the close
(or into an early close) with the bar's end inside the session, and open today.
Reproduced end to end, from real ticks through the runtime's bar formation, by
/tmp/mmr_verify/S16_skeptic/probes/test_skeptic_bug2_e2e.py.

Every row states the property the same way: IF the executor opened, the instant
the order was sent is inside the venue's regular session. The rows that pass
show the rule as designed still holds and where the window ends. Every bar here
is timezone-aware and the clock is the send instant itself; none of this
depends on the naive-timestamp convention of the older executor fixtures.

THE FIXTURES CAME FIRST (D69, decision 45), and are done. Measured 2026-12-11
with a send-instant check seeded into ``_execute_open``: the six xfails below
expired and 260 other tests of this package failed with them (close_backoff 6,
emergency_memory 31, emergency_sizing 49, env_switches 16, opening_admission
23, pending_proposal 54, submission_filing 81), every one refused as "ASX
regular session closed at 16:10; a market order sent at 20:39
Australia/Sydney". None of them was about the session: like
tests/test_auto_executor.py, they took ``make_work``'s naive bar - 10:39, read
by the session rule as the venue's wall clock - and a clock showing the same
digits in UTC, which is 20:39 in Sydney. Measured again on 2026-12-15, on the
tree as it had grown (222 files that drive the executor, 13,014 tests): the
seed refused an entry in 1,389 tests of 79 files and 1,344 of them failed.

The fixtures now hand the executor an AWARE bar and a clock in that bar's own
zone, both inside the regular session of the fixture instrument's listing venue
(``review.test_review_strategy_contract``: ``make_work``, ``AWARE_TS``,
``FIXTURE_NOW``, the LSE listing of ``LifecycleSDK``; the same in
tests/test_auto_executor.py, tests/executor_model_broker.py and
tests/stale_state_support.py). With the same seed on that tree, the entries
refused are the six BUG_20 rows below and the two tests of
tests/invariants/test_manifest.py that open a holding through that file's own
fixture (human-owned: handed back, not moved). What is left for whoever fixes
BUG-20 is the rule.
"""
from types import SimpleNamespace

import pandas as pd
import pytest

from test_intent_support import CONID, OWNER, SnapshotSDK, make_work
from trader.data.market_session import order_calendar, regular_session_refusal
from trader.strategy.auto_executor import AutoExecutor

NASDAQ = dict(exchange='SMART', primary='NASDAQ', currency='USD', zone='America/New_York')
ASX = dict(exchange='ASX', primary='ASX', currency='AUD', zone='Australia/Sydney')

BUG_20 = pytest.mark.xfail(strict=True, reason='BUG-20: the regular-session open rule judges the end of the bar, '
                                               'not the instant the order is sent')


def _send(tmp_path, monkeypatch, *, venue, bar, interval, sent):
    """One BUY on the bar starting at ``bar`` (venue wall clock), processed at ``sent``."""
    monkeypatch.delenv('MMR_AUTO_EXECUTE_DISABLED', raising=False)
    monkeypatch.delenv('MMR_STALE_BAR_MULTIPLE', raising=False)
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '0')
    bar_ts = pd.Timestamp(bar, tz=venue['zone'])
    sent_at = pd.Timestamp(sent, tz=venue['zone'])
    monkeypatch.setattr(AutoExecutor, '_now_utc', lambda self: sent_at.tz_convert('UTC').to_pydatetime())
    sdk = SnapshotSDK()
    sdk.secdef = SimpleNamespace(symbol='WDS', exchange=venue['exchange'], primaryExchange=venue['primary'],
                                 currency=venue['currency'], secType='STK', conId=CONID)
    executor = AutoExecutor(str(tmp_path / 'send.duckdb'), paper_trading=True, cooldown_seconds=0,
                            sdk_factory=lambda: sdk)
    executor._process_signal(make_work(bar_ts=bar_ts, bar_size_seconds=float(interval), quantity=140))
    calendar = order_calendar(venue['exchange'], venue['primary'], 'STK')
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
    # -- the window: bar end inside the session, order sent after it ---------
    pytest.param(NASDAQ, '2026-11-25 15:58', 60, '2026-11-25 16:00:00', id='sent-at-the-bell', marks=BUG_20),
    pytest.param(NASDAQ, '2026-11-25 15:58', 60, '2026-11-25 16:00:20', id='thin-name-20s-after-the-bell',
                 marks=BUG_20),
    pytest.param(NASDAQ, '2026-11-25 15:57', 60, '2026-11-25 16:00:00', id='three-intervals-old-at-the-bell',
                 marks=BUG_20),
    pytest.param(NASDAQ, '2026-11-25 15:30', 900, '2026-11-25 16:14:00', id='fifteen-minute-bar-sent-at-16-14',
                 marks=BUG_20),
    pytest.param(ASX, '2026-07-06 16:08', 60, '2026-07-06 16:10:30', id='asx-after-the-closing-auction',
                 marks=BUG_20),
    pytest.param(NASDAQ, '2026-11-27 12:58', 60, '2026-11-27 13:00:30', id='after-an-early-close', marks=BUG_20),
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
