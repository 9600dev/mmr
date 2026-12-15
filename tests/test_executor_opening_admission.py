"""What must be true before the executor proposes an opening order - at the worker.

``decide_signal`` is pure and well tested. What stood between it and the money
was not: the worker hands it its OWN mode and arming state, the deployment
authority is a second rule written twice, and the confidence handed to the
sizer is clamped on the way. Each of those can be wrong with the decision
itself correct, and until this file a test would not have noticed:

* ``live_armed=True`` (or ``paper_trading=True``) passed to the decision in
  place of the worker's real state - every existing worker test ran on paper or
  armed, so the permissive constant and the real value agreed;
* "no authority check installed" read as "authorised";
* the lower bound of the confidence clamp.

Every scenario drives ``AutoExecutor._process_signal`` against the repository's
snapshot-bearing fake SDK with a real state store and intent journal. The
fixtures are deliberately not the usual ones: a live executor, an unarmed one, a
``paper_only`` strategy, a deployment generation with and without a check.

Recorded here, not decided here (the owner's, register decision 9): a BUY that
carries NO deployment generation skips an installed authority check entirely.
That is today's behaviour and it is pinned as such, by name, at the end of the
authority section.

BUG-21 (strict xfail): a NaN probability reaches the sizer as confidence 1.0.
It stays, by decision (decision 8 of 2026-12-13: no order is refused or
resized for what its Signal carries).
"""
import math

import pandas as pd
import pytest
from hypothesis import assume, example, given, settings, strategies as st

from test_intent_support import CONID, OWNER, SnapshotSDK, TS, make_work
from trader.objects import Action
from trader.strategy.auto_executor import AutoExecutor, SignalWork, decide_signal

GENERATION = 'generation-7'


def _decisions(executor):
    return executor.state.db.execute(
        'SELECT action, decision, reason FROM auto_exec_bar_log WHERE strategy=? ORDER BY created',
        [OWNER], fetch='all')


def _executor(tmp_path, monkeypatch, *, paper_trading=True, armed=False, authority_check=None):
    monkeypatch.delenv('MMR_AUTO_EXECUTE_DISABLED', raising=False)
    monkeypatch.delenv('MMR_STALE_BAR_MULTIPLE', raising=False)
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '0')
    if armed:
        monkeypatch.setenv('MMR_AUTO_EXECUTE_LIVE', '1')
    else:
        monkeypatch.delenv('MMR_AUTO_EXECUTE_LIVE', raising=False)
    monkeypatch.setattr(AutoExecutor, '_now_utc',
                        lambda self: (TS.tz_localize('UTC') + pd.Timedelta(seconds=10)).to_pydatetime())
    sdk = SnapshotSDK()
    executor = AutoExecutor(str(tmp_path / 'admission.duckdb'), paper_trading=paper_trading,
                            cooldown_seconds=0, sdk_factory=lambda: sdk, authority_check=authority_check)
    return executor, sdk


# ---------------------------------------------------------------------------
# The worker's own mode and arming state reach the decision
# ---------------------------------------------------------------------------

# (paper_trading, armed, paper_only) -> does a fresh BUY open, and if not, the words its skip row carries
MODES = [
    (True, False, False, True, None),
    (True, True, False, True, None),
    (True, False, True, True, None),
    (True, True, True, True, None),
    (False, True, False, True, None),
    (False, False, False, False, 'MMR_AUTO_EXECUTE_LIVE'),
    (False, True, True, False, 'paper_only strategy in live trading mode'),
    (False, False, True, False, 'paper_only strategy in live trading mode'),
]


@pytest.mark.parametrize('paper_trading,armed,paper_only,opens,why', MODES,
                         ids=[f"{'paper' if p else 'live'}-{'armed' if a else 'unarmed'}"
                              f"{'-paper_only' if o else ''}" for p, a, o, _opens, _why in MODES])
def test_a_buy_opens_only_in_the_mode_the_executor_is_really_in(
        tmp_path, monkeypatch, paper_trading, armed, paper_only, opens, why):
    executor, sdk = _executor(tmp_path, monkeypatch, paper_trading=paper_trading, armed=armed)

    executor._process_signal(make_work(quantity=140, paper_only=paper_only))

    if opens:
        assert [call['action'] for call in sdk.propose_calls] == ['BUY'] and sdk.approve_calls == [100]
        assert executor.state.open_position(OWNER, CONID)['quantity'] == 140 and sdk.broker[CONID] == 140
        return
    # Refused BEFORE anything exists: no proposal, no intent, nothing at the broker.
    assert sdk.propose_calls == [] and sdk.approve_calls == [] and sdk.broker == {}
    assert executor.intents.all(strategy=OWNER, conid=CONID) == []
    assert executor.state.open_position(OWNER, CONID) is None
    (action, decision, reason), = _decisions(executor)
    assert (action, decision) == ('BUY', 'skip') and why in reason


def test_disarming_a_live_executor_stops_opens_and_not_the_close_of_what_it_holds(tmp_path, monkeypatch):
    executor, sdk = _executor(tmp_path, monkeypatch, paper_trading=False, armed=True)
    executor._process_signal(make_work(quantity=140))
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 140

    monkeypatch.delenv('MMR_AUTO_EXECUTE_LIVE')
    executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))

    assert [call['action'] for call in sdk.propose_calls] == ['BUY', 'SELL']
    assert executor.state.open_position(OWNER, CONID) is None and sdk.broker[CONID] == 0
    # ...and the same executor, still disarmed, will not open again.
    executor._process_signal(make_work(quantity=140, bar_ts=TS + pd.Timedelta(minutes=2)))
    assert [call['action'] for call in sdk.propose_calls] == ['BUY', 'SELL']
    assert 'MMR_AUTO_EXECUTE_LIVE' in _decisions(executor)[-1][2]


# ---------------------------------------------------------------------------
# The same gates must not strand a holding (BUG-39)
# ---------------------------------------------------------------------------

def _holding_then_sell(tmp_path, monkeypatch, state):
    """A strategy's own SELL for the 140 shares the executor holds for it,
    arriving while the strategy is not RUNNING (waiting for history, or just
    disabled) or is `paper_only` on a service that has since gone live."""
    live = state == 'paper-only-on-live'
    executor, sdk = _executor(tmp_path, monkeypatch, paper_trading=True, armed=live)
    executor._process_signal(make_work(quantity=140, paper_only=live))
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 140
    if live:
        executor.paper_trading = False
    executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1),
                                       state_running=state != 'not-running',
                                       paper_only=live))
    return executor, sdk


@pytest.mark.parametrize('state', [
    'not-running',
    pytest.param('paper-only-on-live', marks=pytest.mark.xfail(
        strict=True, reason='decision 37: after decisions 2 and 14a - BUG-39, the paper_only half: a strategy\'s own '
                            'SELL for a held position is skipped when the strategy is paper_only on a live service')),
])
def test_a_strategys_own_sell_closes_its_holding_whatever_the_strategys_state(tmp_path, monkeypatch, state):
    executor, sdk = _holding_then_sell(tmp_path, monkeypatch, state)
    assert [call['action'] for call in sdk.propose_calls] == ['BUY', 'SELL'], _decisions(executor)[-1]
    assert executor.state.open_position(OWNER, CONID) is None and sdk.broker[CONID] == 0


def test_TODAY_the_same_sell_is_acted_on_while_the_entry_order_is_still_working(tmp_path, monkeypatch):
    """PINNED AS FOUND (register G57 / owner decision 8). With the entry order
    still working the SELL goes straight to the close path and never meets the
    RUNNING gate: 40 of 140 had filled, the remainder is cancelled and the 40
    are sold. Once the entry has completed, the same signal from the same
    strategy closes the holding as well (the `not-running` case above, since
    owner decision 36): the two answers agree."""
    executor, sdk = _executor(tmp_path, monkeypatch)
    sdk.fill_next = 40.0
    executor._process_signal(make_work(quantity=140))
    sdk.fill_next = None
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 40
    assert executor.intents.all(kind='OPEN', active=True) != []

    executor._process_signal(make_work(action=Action.SELL, state_running=False,
                                       bar_ts=TS + pd.Timedelta(minutes=1)))

    assert [call['action'] for call in sdk.propose_calls] == ['BUY', 'SELL']
    assert sdk.propose_calls[-1]['quantity'] == 40 and sdk.cancel_calls == [1000]
    assert executor.state.open_position(OWNER, CONID) is None and sdk.broker[CONID] == 0


# ---------------------------------------------------------------------------
# Deployment authority
# ---------------------------------------------------------------------------

def _recording(answers):
    """An authority check that records each read and answers from ``answers``."""
    reads = []
    replies = iter(answers)

    def check(strategy, generation):
        reads.append((strategy, generation))
        return next(replies)

    return check, reads


def test_a_generation_the_runtime_confirms_opens_and_is_asked_twice(tmp_path, monkeypatch):
    """Once when the opening is decided, once more just before it is approved."""
    check, reads = _recording([True, True])
    executor, sdk = _executor(tmp_path, monkeypatch, authority_check=check)

    executor._process_signal(make_work(quantity=140, deployment_generation=GENERATION))

    assert reads == [(OWNER, GENERATION)] * 2
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 140
    opening, = executor.intents.all(kind='OPEN')
    assert opening['payload']['deployment_generation'] == GENERATION


def test_a_generation_the_runtime_no_longer_holds_is_refused_before_any_proposal(tmp_path, monkeypatch):
    check, reads = _recording([False])
    executor, sdk = _executor(tmp_path, monkeypatch, authority_check=check)

    executor._process_signal(make_work(quantity=140, deployment_generation=GENERATION))

    assert reads == [(OWNER, GENERATION)]
    assert sdk.propose_calls == [] and executor.intents.all(strategy=OWNER, conid=CONID) == []
    assert _decisions(executor) == [('BUY', 'refused', 'deployment authority revoked')]


def test_a_generation_with_no_check_installed_is_refused_not_waved_through(tmp_path, monkeypatch):
    """A missing check is never permission. An executor built without one (a
    test double, a future caller) refuses every BUY that claims a generation."""
    executor, sdk = _executor(tmp_path, monkeypatch, authority_check=None)

    executor._process_signal(make_work(quantity=140, deployment_generation=GENERATION))

    assert sdk.propose_calls == [] and sdk.approve_calls == [] and sdk.broker == {}
    assert executor.intents.all(strategy=OWNER, conid=CONID) == []
    assert _decisions(executor) == [('BUY', 'refused', 'deployment authority revoked')]


@pytest.mark.parametrize('removed', ['answers False', 'uninstalled'])
def test_authority_lost_while_the_proposal_was_being_created_stops_the_approval(tmp_path, monkeypatch, removed):
    """Checked again after ``propose`` returns: a strategy disabled, redeployed
    or failed in between must not have its opening approved. And again a check
    that is no longer THERE is a refusal, not a pass."""
    check, reads = _recording([True, False])
    executor, sdk = _executor(tmp_path, monkeypatch, authority_check=check)
    original = sdk.propose

    def propose(**kwargs):
        if removed == 'uninstalled':
            executor.authority_check = None
        return original(**kwargs)

    monkeypatch.setattr(sdk, 'propose', propose)

    executor._process_signal(make_work(quantity=140, deployment_generation=GENERATION))

    assert len(sdk.propose_calls) == 1 and sdk.approve_calls == [] and sdk.broker == {}
    opening, = executor.intents.all(kind='OPEN')
    assert opening['status'] == 'REJECTED'
    assert opening['payload']['error'] == 'opening authority revoked before approval'
    assert len(reads) == (2 if removed == 'answers False' else 1)
    assert executor.state.open_position(OWNER, CONID) is None


def test_a_buy_without_a_generation_and_without_a_check_opens(tmp_path, monkeypatch):
    """The path every direct caller and most of the suite uses."""
    executor, sdk = _executor(tmp_path, monkeypatch, authority_check=None)
    executor._process_signal(make_work(quantity=140))
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 140


def test_TODAY_a_buy_without_a_generation_skips_an_installed_check(tmp_path, monkeypatch):
    """PINNED AS FOUND, not endorsed (register G29 / owner decision 9).

    ``SignalWork.deployment_generation`` defaults to '' and an empty generation
    switches the authority rule off at both places it is written - even for an
    executor whose check would refuse. Production always supplies a generation
    (``StrategyRuntime`` grants one at load), so this is the shape of the
    ``bar_size_seconds=0`` defect rather than a live one: a safety input whose
    default disables its own check. Whether to refuse instead is the owner's
    decision; when it is taken this test changes with it, on purpose."""
    check, reads = _recording([])
    executor, sdk = _executor(tmp_path, monkeypatch, authority_check=check)

    executor._process_signal(make_work(quantity=140, deployment_generation=''))

    assert reads == [], 'the installed check was never consulted'
    assert sdk.approve_calls == [100] and executor.state.open_position(OWNER, CONID)['quantity'] == 140


# ---------------------------------------------------------------------------
# The confidence handed to the sizer
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('probability,confidence', [
    (0.25, 0.25), (0.0, 0.0), (1.0, 1.0),
    (1.5, 1.0), (float('inf'), 1.0),            # never above certainty
    (-0.5, 0.0), (-1e-9, 0.0), (float('-inf'), 0.0),   # never below nothing
])
def test_the_signals_probability_is_clamped_to_a_confidence(tmp_path, monkeypatch, probability, confidence):
    executor, sdk = _executor(tmp_path, monkeypatch)

    executor._process_signal(make_work(probability=probability))

    call, = sdk.propose_calls
    assert call['confidence'] == confidence and call['quantity'] is None and call['amount'] is None
    opening, = executor.intents.all(kind='OPEN')
    assert opening['payload']['probability'] == confidence


def _sized_amount(tmp_path, monkeypatch, name, probability):
    """The amount the REAL proposer and position sizer give an auto-sized BUY,
    or None when the executor proposed nothing."""
    from test_auto_executor import _native_open_proposal_boundary
    directory = tmp_path / name
    directory.mkdir()
    executor, _sdk, store, _reads = _native_open_proposal_boundary(directory, monkeypatch)
    try:
        monkeypatch.setattr(AutoExecutor, '_now_utc',
                            lambda self: (TS.tz_localize('UTC') + pd.Timedelta(seconds=10)).to_pydatetime())
        executor._process_signal(make_work(quantity=0, probability=probability, deployment_generation=GENERATION))
        openings = executor.intents.all(kind='OPEN')
        if not openings or openings[0]['payload'].get('proposal_id') is None:
            return None
        return store.get(openings[0]['payload']['proposal_id']).amount
    finally:
        executor.intents.journal.close()


def test_the_real_sizer_scales_the_amount_with_the_confidence(tmp_path, monkeypatch):
    """The control for the xfail below: base 1000, scaled by confidence."""
    amounts = {p: _sized_amount(tmp_path, monkeypatch, f'p{index}', p)
               for index, p in enumerate((0.25, 0.5, 1.0, 1.5, -0.5))}
    assert amounts[0.25] == 250 and amounts[0.5] == 500 and amounts[1.0] == 1000
    assert amounts[1.5] == 1000, 'clamped above'
    assert amounts[-0.5] is not None and amounts[-0.5] < amounts[0.25], 'clamped below, not sized by magnitude'


@pytest.mark.xfail(strict=True, reason='decided 2026-12-13 (decision 8): no order is refused or resized; a NaN '
                                       'probability is sized at full confidence (BUG-21 stays)')
def test_an_unreadable_probability_is_never_sized_above_no_confidence(tmp_path, monkeypatch):
    """The sizer itself sizes a NaN confidence as 0 (2026-11-14); the executor's
    clamp, max(0.0, min(1.0, nan)), runs first and hands it a clean 1.0. Any fix
    satisfies this: refuse the opening, pass 0.0, or pass the NaN through to the
    sizer's own guard.

    None of the three is built (decision 8). Each refuses or resizes an order
    that, over a short the executor did not see, the server places as an exit
    (tests/test_executor_entry_over_unseen_short.py: BUY 30 for BUY 100). The
    statement stays executable and stays failing."""
    unreadable = _sized_amount(tmp_path, monkeypatch, 'nan', float('nan'))
    none = _sized_amount(tmp_path, monkeypatch, 'zero', 0.0)
    full = _sized_amount(tmp_path, monkeypatch, 'full', 1.0)
    assert full == 1000
    assert unreadable is None or unreadable <= none, f'NaN sized at {unreadable}, confidence 0 at {none}'


# ---------------------------------------------------------------------------
# The cooldown
# ---------------------------------------------------------------------------

def test_the_executors_cooldown_reaches_the_decision(tmp_path, monkeypatch):
    """Every other scenario in these files switches the cooldown off, so a
    worker that never told the decision about it passed them all. A round trip,
    then a BUY on the next bar with an hour of cooldown still to run: refused by
    name before any proposal exists. With the cooldown over, the BUY after it
    opens - it was the cooldown and nothing else."""
    executor, sdk = _executor(tmp_path, monkeypatch)
    executor.cooldown_seconds = 3600.0
    executor._process_signal(make_work(quantity=140))
    executor._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
    assert executor.state.open_position(OWNER, CONID) is None and sdk.broker[CONID] == 0, 'a close is never cooled'
    assert [call['action'] for call in sdk.propose_calls] == ['BUY', 'SELL']

    executor._process_signal(make_work(quantity=140, bar_ts=TS + pd.Timedelta(minutes=2)))

    assert [call['action'] for call in sdk.propose_calls] == ['BUY', 'SELL'], 'nothing was proposed'
    assert executor.state.open_position(OWNER, CONID) is None and sdk.broker[CONID] == 0
    assert _decisions(executor)[-1] == ('BUY', 'skip', 'cooldown active')

    executor.cooldown_seconds = 0
    executor._process_signal(make_work(quantity=140, bar_ts=TS + pd.Timedelta(minutes=3)))
    assert executor.state.open_position(OWNER, CONID)['quantity'] == 140 and sdk.broker[CONID] == 140


# ---------------------------------------------------------------------------
# The lots already held
# ---------------------------------------------------------------------------

def test_the_lots_the_executor_holds_reach_the_decision(tmp_path, monkeypatch):
    """A strategy that declares ONE add. The opening and the add go out; the
    third BUY is refused by name before any proposal exists, and the stack
    stays at two lots. The lot count is the executor's own record of the
    holding: a worker that told the decision "no lots held" would add a lot
    for every signal, without bound - and passed every test of this package
    (it was caught by one test of the older suite)."""
    executor, sdk = _executor(tmp_path, monkeypatch)
    for minute in range(2):
        executor._process_signal(make_work(quantity=10, pyramid_max_adds=1, bar_ts=TS + pd.Timedelta(minutes=minute)))
    position = executor.state.open_position(OWNER, CONID)
    assert (position['quantity'], position['lots']) == (20, 2) and sdk.broker[CONID] == 20
    assert [decision[1:] for decision in _decisions(executor)] == [
        ('open', 'proposal #100; awaiting fills'), ('open', 'proposal #101; awaiting fills')]

    executor._process_signal(make_work(quantity=10, pyramid_max_adds=1, bar_ts=TS + pd.Timedelta(minutes=2)))

    assert len(sdk.propose_calls) == 2 and sdk.approve_calls == [100, 101], 'nothing was proposed for the third'
    position = executor.state.open_position(OWNER, CONID)
    assert (position['quantity'], position['lots']) == (20, 2) and sdk.broker[CONID] == 20
    assert _decisions(executor)[-1] == ('BUY', 'skip', 'pyramid stack full (2 lots, max_adds=1)')


# ---------------------------------------------------------------------------
# The same gates when the BUY is an ADD
# ---------------------------------------------------------------------------
#
# "The stale-bar, cooldown and double-arm gates apply to adds." The decision's
# half of that is the spec (tests/invariants/test_open_implies_every_gate.py).
# This is the worker's half: the facts it hands the decision - the kill switch,
# its mode and arming, the executed bar, the cooldown, the bar's age - are its
# own, and every scenario above reaches them with the strategy FLAT. A worker
# that hid one of them from the decision for a BUY while it held a lot ("no
# dedup for an add", "every bar is fresh for an add", "a live service is paper
# for an add") agreed with all of those - and, the cooldown apart, with the
# older executor files that test admission (786 tests, 2026-12-13).

_ADD_AT = TS + pd.Timedelta(minutes=1)


def _an_add(**changes):
    """The second lot of a strategy that declares two adds: 37 more shares."""
    return make_work(**dict(dict(quantity=37, pyramid_max_adds=2, bar_ts=_ADD_AT), **changes))


def _go_live(executor, monkeypatch):
    executor.paper_trading = False
    monkeypatch.setenv('MMR_AUTO_EXECUTE_LIVE', '1')


# (what is in the way; the service the first lot was bought on and whether the strategy is paper_only;
#  how it gets in the way of the add; the add as it then arrives; the words of its skip row; how it is cleared)
IN_THE_WAY_OF_AN_ADD = [
    # (the worker stops at its own switch before it asks the decision, so there is no skip row to read;
    #  the decision has the same switch behind it, and which of the two refuses is not pinned)
    ('the kill switch', dict(), lambda executor, patch: patch.setenv('MMR_AUTO_EXECUTE_DISABLED', '1'),
     dict(), None, lambda executor, patch: patch.delenv('MMR_AUTO_EXECUTE_DISABLED')),
    ('the cooldown', dict(), lambda executor, patch: setattr(executor, 'cooldown_seconds', 3600.0),
     dict(), 'cooldown active', lambda executor, patch: setattr(executor, 'cooldown_seconds', 0)),
    ('the bar the first lot was bought on', dict(), None, dict(bar_ts=TS), 'already executed for bar', None),
    ('a bar half an hour old', dict(), None, dict(bar_ts=TS - pd.Timedelta(minutes=30)), 'stale_bar: bar age', None),
    ('a live service that is no longer armed', dict(paper_trading=False, armed=True),
     lambda executor, patch: patch.delenv('MMR_AUTO_EXECUTE_LIVE'),
     dict(), 'MMR_AUTO_EXECUTE_LIVE', lambda executor, patch: patch.setenv('MMR_AUTO_EXECUTE_LIVE', '1')),
    ('a paper_only strategy whose service went live', dict(paper_only=True), _go_live,
     dict(paper_only=True), 'paper_only strategy in live trading mode',
     lambda executor, patch: setattr(executor, 'paper_trading', True)),
    ('a strategy that is not RUNNING', dict(), None, dict(state_running=False), 'strategy is not RUNNING', None),
    ('a strategy that is disarmed', dict(), None, dict(auto_execute=False), 'auto_execute is false', None),
]


@pytest.mark.parametrize('first_lot,put_in_the_way,arrives_as,words,clear', [row[1:] for row in IN_THE_WAY_OF_AN_ADD],
                         ids=[row[0] for row in IN_THE_WAY_OF_AN_ADD])
def test_an_add_is_refused_by_the_gate_that_would_refuse_a_first_entry(
        tmp_path, monkeypatch, first_lot, put_in_the_way, arrives_as, words, clear):
    """The executor holds the first lot. With ONE thing in the way the add is
    refused before any proposal exists - by name, where a skip row is written -
    and the holding is what it was; with that thing out of the way the same add
    goes out: it was that gate and nothing else."""
    paper_only = first_lot.get('paper_only', False)
    executor, sdk = _executor(tmp_path, monkeypatch,
                              **{key: value for key, value in first_lot.items() if key != 'paper_only'})
    executor._process_signal(make_work(quantity=37, pyramid_max_adds=2, paper_only=paper_only))
    position = executor.state.open_position(OWNER, CONID)
    assert (position['quantity'], position['lots']) == (37, 1) and len(sdk.propose_calls) == 1

    if put_in_the_way is not None:
        put_in_the_way(executor, monkeypatch)
    executor._process_signal(_an_add(**arrives_as))

    assert len(sdk.propose_calls) == 1 and sdk.approve_calls == [100], 'nothing was proposed for the add'
    position = executor.state.open_position(OWNER, CONID)
    assert (position['quantity'], position['lots']) == (37, 1) and sdk.broker[CONID] == 37
    assert [decision[1] for decision in _decisions(executor)].count('open') == 1, 'only the first lot was opened'
    if words is not None:
        action, decision, reason = _decisions(executor)[-1]
        assert (action, decision) == ('BUY', 'skip') and words in reason

    if clear is not None:
        clear(executor, monkeypatch)
    executor._process_signal(_an_add(paper_only=paper_only, bar_ts=_ADD_AT + pd.Timedelta(minutes=1)))

    position = executor.state.open_position(OWNER, CONID)
    assert (position['quantity'], position['lots']) == (74, 2) and sdk.broker[CONID] == 74
    assert len(sdk.propose_calls) == 2 and sdk.approve_calls == [100, 101]


# ---------------------------------------------------------------------------
# The same gates on a DAILY and on a WEEKLY bar
# ---------------------------------------------------------------------------
#
# Every scenario above is on the one-minute bar of ``make_work``. A day and a
# week are intervals the runtime hands the executor too, and the executor
# already sets a daily-or-slower bar apart in one place: ``_execute_open`` does
# not ask the regular-session rule of it ("decided after the close by design").
# That it is set apart NOWHERE ELSE has two halves, like the adds above. The
# decision's half is the spec, whose table has the bar interval as a dimension
# since 2026-12-14. This is the worker's: the age it computes for the bar, its
# cooldown, its per-bar dedup and its arming are what it hands the decision
# whatever the bar's length. A worker that said "a daily bar is always fresh",
# "a slow bar's age is counted in whole days", "no cooldown between daily
# bars", "no dedup on a daily bar" or "a daily strategy is armed" agreed with
# every test of this file, and with the older executor files that test
# admission.

_NOW = TS + pd.Timedelta(seconds=10)        # the worker's clock, as ``_executor`` sets it
_SLOW_BARS = [('a daily bar', 86400.0), ('a weekly bar', 604800.0)]


def _on_a_bar(interval, bars_old, seconds_more=0, **changes):
    """A BUY for 37 shares from a strategy that declares two adds, on a bar of
    ``interval`` seconds that is ``bars_old`` intervals (and ``seconds_more``
    seconds) old on the worker's clock."""
    bar_ts = _NOW - pd.Timedelta(seconds=bars_old * interval + seconds_more)
    return make_work(**dict(dict(quantity=37, pyramid_max_adds=2, bar_size_seconds=interval, bar_ts=bar_ts),
                            **changes))


# (what is in the way; the service the strategy trades on; how it gets in the way; the bar the refused BUY
#  arrives on - its age in bar intervals when the strategy holds its first lot and when it is flat again, and
#  seconds on top; the words of its skip row; how it is cleared)
IN_THE_WAY_ON_A_SLOW_BAR = [
    # three days and a second on a daily bar, three weeks and a second on a weekly one
    ('a bar one second past three intervals', dict(), None, (3.0, 3.0, 1), 'stale_bar: bar age', None),
    ('the cooldown', dict(), lambda executor, patch: setattr(executor, 'cooldown_seconds', 3600.0),
     (1.0, 1.0, 0), 'cooldown active', lambda executor, patch: setattr(executor, 'cooldown_seconds', 0)),
    # the bar the first lot was bought on; the bar it was sold on
    ('the bar it last traded on', dict(), None, (3.0, 2.0, 0), 'already executed for bar', None),
    ('a live service that is no longer armed', dict(paper_trading=False, armed=True),
     lambda executor, patch: patch.delenv('MMR_AUTO_EXECUTE_LIVE'),
     (1.0, 1.0, 0), 'MMR_AUTO_EXECUTE_LIVE', lambda executor, patch: patch.setenv('MMR_AUTO_EXECUTE_LIVE', '1')),
]


@pytest.mark.parametrize('interval', [interval for _name, interval in _SLOW_BARS],
                         ids=[name for name, _interval in _SLOW_BARS])
@pytest.mark.parametrize('holding', [False, True], ids=['a first entry', 'an add'])
@pytest.mark.parametrize('service,put_in_the_way,refused_on,words,clear',
                         [row[1:] for row in IN_THE_WAY_ON_A_SLOW_BAR],
                         ids=[row[0] for row in IN_THE_WAY_ON_A_SLOW_BAR])
def test_a_buy_on_a_daily_or_a_weekly_bar_is_refused_by_the_gate_that_refuses_it_on_a_minute_bar(
        tmp_path, monkeypatch, interval, holding, service, put_in_the_way, refused_on, words, clear):
    """The strategy trades daily (weekly) bars. Its first lot is bought on a
    bar EXACTLY as old as the stale threshold allows - three days, three weeks -
    and goes out. Then, holding that lot (the next BUY is an add) or flat again
    after selling it (a first entry), with ONE thing in the way the BUY is
    refused by name before any proposal exists, and what the executor holds is
    what it held; with that thing out of the way the same BUY goes out, on a
    bar half an interval old."""
    executor, sdk = _executor(tmp_path, monkeypatch, **service)
    executor._process_signal(_on_a_bar(interval, 3.0))
    position = executor.state.open_position(OWNER, CONID)
    assert position is not None and (position['quantity'], position['lots']) == (37, 1), (
        'a bar exactly three intervals old is not stale')
    if not holding:
        executor._process_signal(_on_a_bar(interval, 2.0, action=Action.SELL))
        assert executor.state.open_position(OWNER, CONID) is None and sdk.broker[CONID] == 0
    held = (37, 1) if holding else None
    proposed, approved = len(sdk.propose_calls), list(sdk.approve_calls)

    def holds():
        position = executor.state.open_position(OWNER, CONID)
        return None if position is None else (position['quantity'], position['lots'])

    if put_in_the_way is not None:
        put_in_the_way(executor, monkeypatch)
    bars_old_holding, bars_old_flat, seconds_more = refused_on
    executor._process_signal(_on_a_bar(interval, bars_old_holding if holding else bars_old_flat, seconds_more))

    assert len(sdk.propose_calls) == proposed and sdk.approve_calls == approved, 'nothing was proposed'
    assert holds() == held and sdk.broker[CONID] == (37 if holding else 0)
    action, decision, reason = _decisions(executor)[-1]
    assert (action, decision) == ('BUY', 'skip') and words in reason

    if clear is not None:
        clear(executor, monkeypatch)
    executor._process_signal(_on_a_bar(interval, 0.5))

    assert holds() == ((74, 2) if holding else (37, 1)) and sdk.broker[CONID] == (74 if holding else 37)
    assert len(sdk.propose_calls) == proposed + 1 and len(sdk.approve_calls) == len(approved) + 1


# ---------------------------------------------------------------------------
# The decision is exactly its gates (the mutation oracle for decide_signal)
# ---------------------------------------------------------------------------

_BAR = TS.to_pydatetime()
_ANY_FLOAT = st.floats(allow_nan=True, allow_infinity=True)

# Inputs for which every gate holds: a fresh BUY from a running, armed strategy.
_OPENING = dict(
    action=st.just(Action.BUY), auto_execute=st.just(True), state_running=st.just(True),
    paper_only=st.booleans(), paper_trading=st.just(True), live_armed=st.booleans(),
    kill_switch=st.just(False), already_executed_bar=st.just(False), cooldown_active=st.just(False),
    held_qty=st.floats(min_value=-1e6, max_value=0.0), held_lots=st.integers(0, 10),
    pyramid_max_adds=st.integers(0, 5), quantity=st.floats(min_value=-10, max_value=1e6),
    bar_size_seconds=st.floats(min_value=1.0, max_value=86400.0),
    stale_bar_multiple=st.floats(min_value=1.0, max_value=10.0),
    bar_age_seconds=st.floats(min_value=-1e6, max_value=1.0),
)
# The whole cube, readable holdings only (a NaN attributed quantity is its own finding).
_ANYTHING = dict(
    action=st.sampled_from([Action.BUY, Action.BUY, Action.SELL, Action.NEUTRAL]),
    auto_execute=st.booleans(), state_running=st.booleans(), paper_only=st.booleans(),
    paper_trading=st.booleans(), live_armed=st.booleans(), kill_switch=st.booleans(),
    already_executed_bar=st.booleans(), cooldown_active=st.booleans(),
    held_qty=st.floats(allow_nan=False), held_lots=st.integers(-2, 12),
    pyramid_max_adds=st.integers(-2, 6), quantity=_ANY_FLOAT, bar_size_seconds=_ANY_FLOAT,
    stale_bar_multiple=_ANY_FLOAT, bar_age_seconds=st.one_of(st.none(), _ANY_FLOAT),
)


@st.composite
def _inputs(draw):
    """Mostly an opening with a few inputs replaced by anything at all, so that
    every gate is the ONLY reason for a refusal in a good share of the cases."""
    values = {name: draw(strategy) for name, strategy in _OPENING.items()}
    changed = draw(st.lists(st.sampled_from(sorted(_ANYTHING)), max_size=4, unique=True))
    for name in changed:
        values[name] = draw(_ANYTHING[name])
    return values


def _decide(values):
    work = SignalWork(strategy_name='s', conid=7, action=values['action'], bar_ts=_BAR,
                      bar_size_seconds=values['bar_size_seconds'], quantity=values['quantity'],
                      auto_execute=values['auto_execute'], paper_only=values['paper_only'],
                      state_running=values['state_running'], pyramid_max_adds=values['pyramid_max_adds'])
    return decide_signal(
        work, kill_switch=values['kill_switch'], paper_trading=values['paper_trading'],
        held_qty=values['held_qty'], already_executed_bar=values['already_executed_bar'],
        cooldown_active=values['cooldown_active'], bar_age_seconds=values['bar_age_seconds'],
        stale_bar_multiple=values['stale_bar_multiple'], live_armed=values['live_armed'],
        held_lots=values['held_lots'])


def _every_gate_holds(v):
    """Written out independently of the implementation, one line per gate."""
    if v['action'] != Action.BUY or v['kill_switch']:
        return False
    if not v['auto_execute'] or not v['state_running']:
        return False
    if v['paper_only'] and not v['paper_trading']:
        return False
    if not v['paper_trading'] and not v['live_armed']:
        return False
    if v['already_executed_bar'] or v['cooldown_active']:
        return False
    if v['held_qty'] > 0 and (v['pyramid_max_adds'] <= 0 or v['held_lots'] > v['pyramid_max_adds']):
        return False
    age, interval, multiple = v['bar_age_seconds'], v['bar_size_seconds'], v['stale_bar_multiple']
    if age is None or not math.isfinite(age):
        return False
    if not (math.isfinite(interval) and interval > 0 and math.isfinite(multiple) and multiple > 0):
        return False
    return math.isfinite(multiple * interval) and age <= multiple * interval


_ALL_PASS = dict(action=Action.BUY, auto_execute=True, state_running=True, paper_only=False,
                 paper_trading=True, live_armed=False, kill_switch=False, already_executed_bar=False,
                 cooldown_active=False, held_qty=0.0, held_lots=0, pyramid_max_adds=0, quantity=0.0,
                 bar_size_seconds=60.0, stale_bar_multiple=3.0, bar_age_seconds=10.0)


class TestTheDecisionIsExactlyItsGates:
    @settings(max_examples=1500, deadline=None)
    @given(values=_inputs())
    @example(values=_ALL_PASS)
    @example(values=dict(_ALL_PASS, bar_age_seconds=180.0))                      # the boundary itself opens
    @example(values=dict(_ALL_PASS, held_qty=0.5, pyramid_max_adds=1, held_lots=1))  # the last allowed add
    @example(values=dict(_ALL_PASS, paper_trading=False, live_armed=True))
    # 2026-12-14 - a daily and a weekly bar, which the generator above all but never draws (its interval ends
    # at a day), for a first entry and for the second lot of three: exactly as old as the threshold allows -
    # it opens - and one second past it, or a bar as old as it is long inside the cooldown - it does not.
    @example(values=dict(_ALL_PASS, bar_size_seconds=86400.0, bar_age_seconds=259200.0))
    @example(values=dict(_ALL_PASS, bar_size_seconds=86400.0, bar_age_seconds=259201.0))
    @example(values=dict(_ALL_PASS, bar_size_seconds=86400.0, bar_age_seconds=86400.0, cooldown_active=True))
    @example(values=dict(_ALL_PASS, bar_size_seconds=604800.0, bar_age_seconds=1814401.0))
    @example(values=dict(_ALL_PASS, bar_size_seconds=604800.0, bar_age_seconds=604800.0, cooldown_active=True))
    @example(values=dict(_ALL_PASS, held_qty=37.0, pyramid_max_adds=2, held_lots=1,
                         bar_size_seconds=604800.0, bar_age_seconds=1814400.0))
    @example(values=dict(_ALL_PASS, held_qty=37.0, pyramid_max_adds=2, held_lots=1,
                         bar_size_seconds=604800.0, bar_age_seconds=1814401.0))
    @example(values=dict(_ALL_PASS, held_qty=37.0, pyramid_max_adds=2, held_lots=1,
                         bar_size_seconds=604800.0, bar_age_seconds=604800.0, cooldown_active=True))
    @example(values=dict(_ALL_PASS, held_qty=37.0, pyramid_max_adds=2, held_lots=1,
                         bar_size_seconds=86400.0, bar_age_seconds=259201.0))
    @example(values=dict(_ALL_PASS, held_qty=37.0, pyramid_max_adds=2, held_lots=1,
                         bar_size_seconds=86400.0, bar_age_seconds=86400.0, cooldown_active=True))
    def test_a_buy_opens_exactly_when_every_gate_holds(self, values):
        directive = _decide(values)
        assert (directive.kind == 'open') == _every_gate_holds(values), (values, directive)

    @settings(max_examples=300, deadline=None)
    @given(values=_inputs())
    def test_an_opening_carries_the_signals_own_size_or_none(self, values):
        directive = _decide(values)
        assume(directive.kind == 'open')
        if values['quantity'] > 0:
            assert directive.quantity == values['quantity']
        else:
            assert directive.quantity is None, 'zero, negative and unreadable sizes are left to the sizer'

    @pytest.mark.parametrize('change,reason', [
        (dict(kill_switch=True), 'kill switch'),
        (dict(auto_execute=False), 'auto_execute is false'),
        (dict(state_running=False), 'not RUNNING'),
        (dict(paper_only=True, paper_trading=False, live_armed=True), 'paper_only'),
        (dict(paper_trading=False, live_armed=False), 'not armed'),
        (dict(already_executed_bar=True), 'already executed'),
        (dict(cooldown_active=True), 'cooldown active'),
        (dict(held_qty=0.5), 'no pyramiding'),
        (dict(held_qty=100.0, pyramid_max_adds=2, held_lots=3), 'pyramid stack full'),
        (dict(bar_age_seconds=None), 'not datable'),
        (dict(bar_age_seconds=float('nan')), 'not datable'),
        (dict(bar_size_seconds=0.0), 'bar interval must be positive'),
        (dict(stale_bar_multiple=float('inf')), 'age multiplier must be positive'),
        (dict(bar_size_seconds=1e200, stale_bar_multiple=1e200), 'age threshold is not finite'),
        (dict(bar_age_seconds=180.001), 'stale_bar: bar age'),
        (dict(action=Action.NEUTRAL), 'unsupported action'),
        (dict(action=Action.SELL), 'SELL while flat'),
    ])
    def test_each_gate_alone_refuses_and_says_which_it_was(self, change, reason):
        assert _decide(_ALL_PASS).kind == 'open'
        directive = _decide(dict(_ALL_PASS, **change))
        assert directive.kind == 'skip' and reason in directive.reason, directive


# ---------------------------------------------------------------------------
# Every directive, word for word
# ---------------------------------------------------------------------------

# The reason is what the operator reads in `auto_exec_bar_log` and in the
# strategy log. (change to the all-pass inputs) -> (kind, reason, quantity), in
# the order the decision checks them.
DIRECTIVES = [
    (dict(), ('open', 'BUY while flat', None)),
    (dict(quantity=25.0), ('open', 'BUY while flat', 25.0)),
    (dict(held_qty=100.0, pyramid_max_adds=2, held_lots=1), ('open', 'pyramid add (lot 2)', None)),
    (dict(held_qty=100.0, pyramid_max_adds=2, held_lots=2, quantity=3.0), ('open', 'pyramid add (lot 3)', 3.0)),
    (dict(kill_switch=True), ('skip', 'kill switch (MMR_AUTO_EXECUTE_DISABLED) is set', None)),
    (dict(auto_execute=False), ('skip', 'auto_execute is false', None)),
    (dict(auto_execute=False, action=Action.SELL), ('skip', 'auto_execute is false', None)),
    (dict(state_running=False), ('skip', 'strategy is not RUNNING', None)),
    (dict(paper_only=True, paper_trading=False, live_armed=True),
     ('skip', 'paper_only strategy in live trading mode', None)),
    (dict(already_executed_bar=True), ('skip', 'already executed for bar 2026-07-06 10:39:00', None)),
    (dict(paper_trading=False),
     ('skip', 'live auto-execute not armed (set MMR_AUTO_EXECUTE_LIVE=1) — opens refused, closes unaffected', None)),
    (dict(held_qty=100.0), ('skip', 'already holding — no pyramiding', None)),
    (dict(held_qty=100.0, pyramid_max_adds=2, held_lots=3), ('skip', 'pyramid stack full (3 lots, max_adds=2)', None)),
    (dict(bar_age_seconds=None),
     ('skip', 'stale_bar: bar timestamp not datable — cannot verify bar freshness, refusing to open (fail-closed)',
      None)),
    (dict(bar_size_seconds=float('nan')),
     ('skip', 'stale_bar: bar interval must be positive and finite — cannot verify freshness, '
              'refusing to open (fail-closed)', None)),
    (dict(stale_bar_multiple=0.0),
     ('skip', 'stale_bar: age multiplier must be positive and finite — cannot verify freshness, '
              'refusing to open (fail-closed)', None)),
    (dict(bar_size_seconds=1e200, stale_bar_multiple=1e200),
     ('skip', 'stale_bar: age threshold is not finite — cannot verify freshness, refusing to open (fail-closed)',
      None)),
    (dict(bar_age_seconds=500.0),
     ('skip', 'stale_bar: bar age 500s > 3x bar_size (60s) — refusing to open on stale data', None)),
    (dict(bar_age_seconds=200.4, stale_bar_multiple=2.5, bar_size_seconds=0.5),
     ('skip', 'stale_bar: bar age 200s > 2.5x bar_size (0s) — refusing to open on stale data', None)),
    (dict(cooldown_active=True), ('skip', 'cooldown active', None)),
    (dict(action=Action.SELL), ('skip', 'SELL while flat — long-only, no-op', None)),
    (dict(action=Action.SELL, held_qty=-5.0), ('skip', 'SELL while flat — long-only, no-op', None)),
    (dict(action=Action.SELL, held_qty=140.0), ('close', 'SELL while holding', 140.0)),
    (dict(action=Action.SELL, held_qty=0.5, auto_execute=False, cooldown_active=True, bar_age_seconds=None,
          paper_trading=False), ('close', 'SELL while holding', 0.5)),
    # The two absolute refusals stop the SELL of a holding as they stop a BUY: a bar is executed once, and
    # the kill switch stops what the executor decides. (No row here said so: with the per-bar dedup applied
    # to a BUY only, a second SELL for the same bar closed again and every test of this package passed.)
    (dict(action=Action.SELL, held_qty=140.0, already_executed_bar=True),
     ('skip', 'already executed for bar 2026-07-06 10:39:00', None)),
    (dict(action=Action.SELL, held_qty=140.0, kill_switch=True),
     ('skip', 'kill switch (MMR_AUTO_EXECUTE_DISABLED) is set', None)),
    (dict(action=Action.SELL, held_qty=140.0, kill_switch=True, auto_execute=False),
     ('skip', 'kill switch (MMR_AUTO_EXECUTE_DISABLED) is set', None)),
    (dict(action=Action.NEUTRAL), ('skip', 'unsupported action NEUTRAL', None)),
    (dict(action='BUY'), ('skip', 'unsupported action BUY', None)),      # the enum member, not its name
    (dict(action=None), ('skip', 'unsupported action None', None)),
]


@pytest.mark.parametrize('change,expected', DIRECTIVES)
def test_every_directive_reads_the_same(change, expected):
    directive = _decide(dict(_ALL_PASS, **change))
    assert (directive.kind, directive.reason, directive.quantity) == expected


def test_the_bar_in_the_dedup_reason_is_printed_as_the_bar_was_given():
    bar = pd.Timestamp('2026-07-06 10:39:00', tz='Australia/Sydney')
    work = make_work(bar_ts=bar)
    directive = decide_signal(work, kill_switch=False, paper_trading=True, held_qty=0.0,
                              already_executed_bar=True, cooldown_active=False, bar_age_seconds=10.0)
    assert directive.reason == 'already executed for bar 2026-07-06 10:39:00+10:00'


def test_the_documented_defaults_of_the_decision():
    """Omitted: an undatable bar (refused), a 3x stale multiple, DISARMED, no lots."""
    work = make_work()
    common = dict(kill_switch=False, held_qty=0.0, already_executed_bar=False, cooldown_active=False)
    assert decide_signal(work, paper_trading=True, **common).reason.startswith('stale_bar: bar timestamp not datable')
    assert decide_signal(work, paper_trading=True, bar_age_seconds=180.0, **common).kind == 'open'
    assert decide_signal(work, paper_trading=True, bar_age_seconds=180.5, **common).kind == 'skip'
    assert 'not armed' in decide_signal(work, paper_trading=False, bar_age_seconds=10.0, **common).reason
    held = dict(common, held_qty=10.0)
    add = decide_signal(make_work(pyramid_max_adds=1), paper_trading=True, bar_age_seconds=10.0, **held)
    assert (add.kind, add.reason) == ('open', 'pyramid add (lot 1)')


@pytest.mark.parametrize('held', [0.5, 1.0, 1.5])
def test_an_add_to_a_holding_of_one_share_or_less_is_named_an_add_not_flat(held):
    """The reason is what the operator reads in the bar log and the journal."""
    directive = _decide(dict(_ALL_PASS, held_qty=held, pyramid_max_adds=2, held_lots=1))
    assert (directive.kind, directive.reason, directive.quantity) == ('open', 'pyramid add (lot 2)', None)


def test_TODAY_an_attributed_quantity_that_is_no_number_opens_for_a_buy_and_closes_for_a_sell():
    """PINNED AS FOUND, for the owner to decide - and deliberately not in
    tests/invariants, whose property leaves a NaN holding out and says so.

    NaN compares False with everything. `held_qty > 0` is False, so a BUY is
    not "already holding": it OPENS beside a holding of unknown size, and names
    itself an add. `held_qty <= 0` is False as well, so a SELL is not "flat":
    it answers a close - of NaN shares. Should an unreadable attribution refuse
    the open, as every other unreadable gate input does? No writer attributes
    a NaN quantity today."""
    unreadable = float('nan')
    buy = _decide(dict(_ALL_PASS, held_qty=unreadable))
    assert (buy.kind, buy.reason, buy.quantity) == ('open', 'pyramid add (lot 1)', None)
    sell = _decide(dict(_ALL_PASS, action=Action.SELL, held_qty=unreadable))
    assert (sell.kind, sell.reason) == ('close', 'SELL while holding') and math.isnan(sell.quantity)
    # ...and a strategy that is not armed may not even close it: `held_qty > 0` again.
    disarmed = _decide(dict(_ALL_PASS, action=Action.SELL, held_qty=unreadable, auto_execute=False))
    assert (disarmed.kind, disarmed.reason) == ('skip', 'auto_execute is false')


# ---------------------------------------------------------------------------
# The contract on the decision (trader/trading/signal_decision.py)
# ---------------------------------------------------------------------------

import deal  # noqa: E402

from trader.trading.signal_decision import decide  # noqa: E402

_CORE_ARGS = dict(action='BUY', auto_execute=True, state_running=True, paper_only=False, signal_quantity=0.0,
                  pyramid_max_adds=0, bar_size_seconds=60.0, kill_switch=False, paper_trading=True, held_qty=0.0,
                  already_executed_bar=False, cooldown_active=False, bar_age_seconds=10.0, stale_bar_multiple=3.0,
                  live_armed=False, held_lots=0, bar_label='2026-07-06 10:39:00', action_label='BUY')


def _run_on_generated_calls(function, calls, count, record, seed=20261211):
    """deal's own Hypothesis run of a contracted function (``deal.cases``), over
    whole calls drawn from ``calls`` - a strategy of argument dicts, so that the
    arguments of one call belong together. ``record(arguments, answer)`` is
    shown every call that was made.

    NOT over inputs drawn from the annotations, which is what ``deal.cases``
    does when left alone. ``action: str`` is then arbitrary text, never 'BUY'
    or 'SELL': 300 of 300 generated calls were skipped - not one open, not one
    close - and the run passed with the cooldown, the RUNNING gate or the lot
    bound deleted from the body (review, 2026-12-11). A run over generated
    inputs says something only about what it reaches - so the caller counts
    that, and asserts it.

    Seeded: the same calls every run, so what is asserted about them is not a
    matter of luck. No deadline: on a loaded machine a slow example is not a
    finding."""
    import inspect
    import operator

    import hypothesis
    one_call = st.shared(calls, key=f'one call of {function.__name__}')

    @deal.cases(function, count=count, seed=seed,
                kwargs={name: one_call.map(operator.itemgetter(name))
                        for name in inspect.signature(function).parameters},
                settings=hypothesis.settings(
                    database=None, max_examples=count, deadline=None, report_multiple_bugs=False, print_blob=True,
                    suppress_health_check=[hypothesis.HealthCheck.filter_too_much, hypothesis.HealthCheck.too_slow]))
    def run(case):
        record(dict(case.kwargs), case())

    run()


# What a call of the decision looks like when it is about to answer something:
# a BUY while flat (on paper, and on a live armed service), an add inside the
# lot bound, the SELL of a holding.
_SITUATIONS = [
    dict(),
    dict(paper_trading=False, live_armed=True),
    dict(held_qty=100.0, pyramid_max_adds=2, held_lots=1),
    dict(action='SELL', action_label='SELL', held_qty=140.0),
]
# ...with ONE gate taken away,
_ONE_GATE_DOWN = [
    dict(kill_switch=st.just(True)),
    dict(auto_execute=st.just(False)),
    dict(state_running=st.just(False)),
    dict(paper_only=st.just(True), paper_trading=st.just(False), live_armed=st.just(True)),
    dict(paper_only=st.just(True), paper_trading=st.just(False), live_armed=st.just(True)),    # (twice: three
    dict(paper_trading=st.just(False), live_armed=st.just(False)),                             # arguments at once)
    dict(already_executed_bar=st.just(True)),
    dict(cooldown_active=st.just(True)),
    dict(bar_age_seconds=st.sampled_from([None, float('nan'), float('inf'), float('-inf')])),
    dict(bar_age_seconds=st.floats(min_value=180.001, max_value=1e12)),
    # No interval, or no multiple, to measure the age against - also for a bar that is
    # not behind the clock at all, which a threshold of zero would let through.
    dict(bar_size_seconds=st.sampled_from([0.0, -60.0, float('nan'), float('inf')]),
         bar_age_seconds=st.sampled_from([10.0, 0.0, -5.0])),
    dict(stale_bar_multiple=st.sampled_from([0.0, -3.0, float('nan'), float('inf')]),
         bar_age_seconds=st.sampled_from([10.0, 0.0, -5.0])),
    dict(bar_size_seconds=st.just(1e200), stale_bar_multiple=st.just(1e200)),      # the threshold overflows
    dict(held_qty=st.floats(min_value=0.0, max_value=1.0, exclude_min=True), pyramid_max_adds=st.integers(-2, 0)),
    dict(held_qty=st.floats(min_value=1.0, max_value=1e6, exclude_min=True), pyramid_max_adds=st.integers(-2, 0)),
    dict(held_qty=st.floats(min_value=0.0, max_value=1e6, exclude_min=True), pyramid_max_adds=st.integers(1, 3),
         held_lots=st.integers(4, 12)),
]
# ...and now and then an argument that is anything at all.
_ANY_ARGUMENT = dict(
    action=st.sampled_from(['BUY', 'SELL', '', 'HOLD']),
    auto_execute=st.booleans(), state_running=st.booleans(), paper_only=st.booleans(),
    paper_trading=st.booleans(), live_armed=st.booleans(), kill_switch=st.booleans(),
    already_executed_bar=st.booleans(), cooldown_active=st.booleans(),
    held_qty=_ANY_FLOAT, held_lots=st.integers(-2, 12), pyramid_max_adds=st.integers(-2, 6),
    signal_quantity=_ANY_FLOAT, bar_size_seconds=_ANY_FLOAT, stale_bar_multiple=_ANY_FLOAT,
    bar_age_seconds=st.one_of(st.none(), _ANY_FLOAT), bar_label=st.text(max_size=5), action_label=st.text(max_size=5),
)
# A decision that ignores a gate is the real one asked a doctored question
# (as in tests/invariants/test_open_implies_every_gate.py, over the core's own
# arguments): the gate's input replaced by one that always satisfies it.
_A_DECISION_THAT_IGNORES = {
    'the kill switch': dict(kill_switch=False),
    'auto_execute': dict(auto_execute=True),
    'RUNNING': dict(state_running=True),
    'paper_only on a live service': dict(paper_only=False),
    'the live arm': dict(live_armed=True),
    'the per-bar dedup': dict(already_executed_bar=False),
    'the cooldown': dict(cooldown_active=False),
    'the age of the bar': dict(bar_age_seconds=0.0),
    'the interval and the multiple': dict(bar_size_seconds=60.0, stale_bar_multiple=3.0, bar_age_seconds=0.0),
    'the lot bound': dict(held_qty=0.0),
}


@st.composite
def _calls_of_the_decision(draw):
    arguments = dict(_CORE_ARGS, **draw(st.sampled_from(_SITUATIONS)))
    if draw(st.sampled_from([True, True, False])):
        for name, value in draw(st.sampled_from(_ONE_GATE_DOWN)).items():
            arguments[name] = draw(value)
    for name in draw(st.lists(st.sampled_from(sorted(_ANY_ARGUMENT)), max_size=2, unique=True)):
        arguments[name] = draw(_ANY_ARGUMENT[name])
    return arguments


def _what_the_generated_calls_of_the_decision_reach(seed=20261211, count=1500):
    """The contracted decision on ``count`` generated calls: how many opened,
    closed and were skipped, and - under 'only <gate>' - how many refusals had
    that one gate as the ONLY thing in the way of an open. Those are the calls
    on which a decision that ignores the gate opens, and the contract objects."""
    import collections

    reached = collections.Counter()
    bare = deal.introspection.unwrap(decide)

    def record(arguments, answer):
        reached[answer[0]] += 1
        if answer[0] != 'skip':
            return
        for gate, doctored in _A_DECISION_THAT_IGNORES.items():
            if bare(**dict(arguments, **doctored))[0] == 'open':
                reached[f'only {gate}'] += 1
        if bare(**dict(arguments, held_qty=0.0))[0] == 'open':
            # The lot bound is two rules, and a holding of one share or less is
            # where "held > 1" would read as flat: counted apart.
            reached['only a stack over its declared bound' if arguments['pyramid_max_adds'] > 0
                    else 'only a holding with no adds declared'] += 1
            if 0 < arguments['held_qty'] <= 1:
                reached['only a holding of one share or less'] += 1

    _run_on_generated_calls(decide, _calls_of_the_decision(), count, record, seed)
    return reached


def _contract_violations(function, arguments, result):
    """What the function's deal.ensure clauses say about ``result`` for ``arguments``."""
    deal.introspection.init_all(function)
    messages = []
    for contract in deal.introspection.get_contracts(function):
        if isinstance(contract, deal.introspection.Ensure):
            try:
                contract.validate(**arguments, result=result)
            except contract.exception_type as violation:
                messages.append(violation.message)
    return messages


class TestTheContractOnTheDecision:
    """``decide`` carries "an open implies every gate" as a deal contract that
    runs on every call. A contract can be vacuous too: these hand it an 'open'
    that the real function would never return and require it to object."""

    def test_the_real_answer_satisfies_it(self):
        assert decide(**_CORE_ARGS) == ('open', 'BUY while flat', None)
        assert _contract_violations(decide, _CORE_ARGS, ('open', 'BUY while flat', None)) == []
        assert _contract_violations(decide, _CORE_ARGS, ('skip', 'anything', None)) == []

    @pytest.mark.parametrize('change,objection', [
        (dict(action='SELL'), 'an open that is not a BUY'),
        (dict(action=''), 'an open that is not a BUY'),
        (dict(auto_execute=False), 'an open from a strategy that is not armed (auto_execute)'),
        (dict(state_running=False), 'an open from a strategy that is not RUNNING'),
        (dict(paper_only=True, paper_trading=False, live_armed=True),
         'an open from a paper_only strategy on a live service'),
        (dict(paper_trading=False, live_armed=False), 'a live open without the second arm'),
        (dict(cooldown_active=True), 'an open inside the cooldown'),
        (dict(bar_age_seconds=None), 'an open on a bar that cannot be dated'),
        (dict(bar_age_seconds=float('nan')), 'an open on a bar that cannot be dated'),
        (dict(bar_age_seconds=float('inf')), 'an open on a bar that cannot be dated'),
        (dict(bar_size_seconds=0.0), 'an open with no positive finite bar interval'),
        (dict(bar_size_seconds=float('nan')), 'an open with no positive finite bar interval'),
        (dict(stale_bar_multiple=-1.0), 'an open with no positive finite stale multiple'),
        (dict(stale_bar_multiple=float('inf')), 'an open with no positive finite stale multiple'),
        (dict(bar_age_seconds=180.5), 'an open on a bar older than the stale multiple of its interval'),
        (dict(bar_size_seconds=1e200, stale_bar_multiple=1e200, bar_age_seconds=1e300),
         'an open with no finite age threshold'),
        (dict(held_qty=0.5), 'an open while holding that is not an add inside the declared lot bound'),
        (dict(held_qty=100.0, pyramid_max_adds=2, held_lots=3),
         'an open while holding that is not an add inside the declared lot bound'),
    ])
    def test_an_open_with_one_gate_not_holding_is_objected_to_by_name(self, change, objection):
        arguments = dict(_CORE_ARGS, **change)
        assert _contract_violations(decide, arguments, ('open', 'whatever', None)) == [objection]
        assert decide(**arguments)[0] == 'skip', 'and the real decision does refuse it'

    @pytest.mark.parametrize('change', [dict(kill_switch=True), dict(already_executed_bar=True)])
    def test_the_two_absolute_refusals_object_to_an_open_and_to_a_close(self, change):
        arguments = dict(_CORE_ARGS, **change)
        assert len(_contract_violations(decide, arguments, ('open', 'whatever', None))) == 2
        selling = dict(arguments, action='SELL', held_qty=10.0)
        assert _contract_violations(decide, selling, ('close', 'whatever', 10.0)) == [
            'the kill switch and the per-bar dedup stop every signal, BUY or SELL']

    @pytest.mark.parametrize('quantity,carried,fine', [
        (25.0, 25.0, True), (25.0, None, True), (0.0, None, True),
        (25.0, 26.0, False), (0.0, 0.0, False), (-5.0, -5.0, False),
    ])
    def test_an_open_carries_the_signals_own_positive_size_or_none(self, quantity, carried, fine):
        arguments = dict(_CORE_ARGS, signal_quantity=quantity)
        objections = _contract_violations(decide, arguments, ('open', 'whatever', carried))
        assert objections == ([] if fine else ['an open carrying a size the signal did not ask for'])

    @pytest.mark.parametrize('change,result,fine', [
        (dict(action='SELL', held_qty=140.0), ('close', 'x', 140.0), True),
        (dict(action='SELL', held_qty=140.0), ('close', 'x', 141.0), False),     # more than is attributed
        (dict(action='SELL', held_qty=140.0), ('close', 'x', None), False),
        (dict(action='SELL', held_qty=0.0), ('close', 'x', 0.0), False),         # nothing held
        (dict(action='SELL', held_qty=-5.0), ('close', 'x', -5.0), False),
        (dict(action='BUY', held_qty=140.0), ('close', 'x', 140.0), False),      # a BUY never closes
    ])
    def test_a_close_is_a_sell_for_exactly_the_attributed_holding(self, change, result, fine):
        objections = _contract_violations(decide, dict(_CORE_ARGS, **change), result)
        assert objections == ([] if fine else ['a close is a SELL for exactly the attributed holding'])

    def test_an_answer_that_is_none_of_the_three_is_objected_to(self):
        assert len(_contract_violations(decide, _CORE_ARGS, ('refused', 'x', None))) == 1

    def test_it_runs_on_every_call(self, monkeypatch):
        """Live, not decoration: give the contracted function a body that opens
        with the kill switch set, and the contract stops its answer."""
        contracts = getattr(decide, '__deal_contract')        # where deal keeps a function's contracts
        assert deal.introspection.unwrap(decide) is contracts.func and contracts.func is not decide
        monkeypatch.setattr(contracts, 'func', lambda **arguments: ('open', 'BUY while flat', None))
        assert decide(**_CORE_ARGS) == ('open', 'BUY while flat', None)
        with pytest.raises(deal.PostContractError) as stopped:
            decide(**dict(_CORE_ARGS, state_running=False))
        assert stopped.value.message == 'an open from a strategy that is not RUNNING'
        with pytest.raises(deal.PostContractError):
            decide(**dict(_CORE_ARGS, kill_switch=True))

    def test_the_contract_holds_on_generated_inputs(self):
        """deal's own Hypothesis integration, over calls that REACH: the
        contract objects to none of the real answers - and the answers are
        opens and closes as well as refusals, with every gate the only thing in
        the way of an open several times over. (Drawn from the annotations the
        action was never BUY or SELL: every call was skipped, and the run
        passed with any gate deleted from the body.)"""
        reached = _what_the_generated_calls_of_the_decision_reach()
        assert reached['open'] >= 50 and reached['close'] >= 50 and reached['skip'] >= 300, reached
        gates = [f'only {gate}' for gate in _A_DECISION_THAT_IGNORES] + [
            'only a stack over its declared bound', 'only a holding with no adds declared',
            'only a holding of one share or less']
        assert {gate: reached[gate] for gate in gates if reached[gate] < 5} == {}, reached

    @settings(max_examples=500, deadline=None)
    @given(values=_inputs())
    def test_decide_signal_is_this_decision_read_off_the_work_item(self, values):
        directive = _decide(values)
        action = 'BUY' if values['action'] is Action.BUY else 'SELL' if values['action'] is Action.SELL else ''
        assert (directive.kind, directive.reason, directive.quantity) == decide(
            action=action, auto_execute=values['auto_execute'], state_running=values['state_running'],
            paper_only=values['paper_only'], signal_quantity=values['quantity'],
            pyramid_max_adds=values['pyramid_max_adds'], bar_size_seconds=values['bar_size_seconds'],
            kill_switch=values['kill_switch'], paper_trading=values['paper_trading'], held_qty=values['held_qty'],
            already_executed_bar=values['already_executed_bar'], cooldown_active=values['cooldown_active'],
            bar_age_seconds=values['bar_age_seconds'], stale_bar_multiple=values['stale_bar_multiple'],
            live_armed=values['live_armed'], held_lots=values['held_lots'],
            bar_label=str(_BAR), action_label=str(values['action']))


# ---------------------------------------------------------------------------
# A contract must not object where the decision answers
# ---------------------------------------------------------------------------

def _holding_one_lot_of_two():
    return dict(action='BUY', auto_execute=True, state_running=True, paper_only=False, signal_quantity=0.0,
                pyramid_max_adds=2, bar_size_seconds=60.0, kill_switch=False, paper_trading=True,
                held_qty=100.0, already_executed_bar=False, cooldown_active=False, bar_age_seconds=10.0,
                stale_bar_multiple=3.0, live_armed=False, held_lots=1, bar_label='b', action_label='BUY')


@pytest.mark.parametrize('change,reason', [
    (dict(pyramid_max_adds=float('nan')), 'pyramid add (lot 2)'),
    (dict(held_lots=float('nan')), 'pyramid add (lot nan)'),
    (dict(pyramid_max_adds=float('nan'), held_lots=float('nan')), 'pyramid add (lot nan)'),
    (dict(pyramid_max_adds=float('inf'), held_lots=7), 'pyramid add (lot 8)'),
])
def test_the_decisions_contract_does_not_object_where_the_decision_opens(change, reason):
    """The case found by running two commits side by side, pinned by name. A
    lot bound or a lot count that does not order is refused by neither test of
    the body (`adds <= 0`, `lots > adds`), so a BUY while holding opens - as it
    did before the contract existed. The contract's clause, worded as the
    complement ("not (adds > 0 and lots <= adds)"), was false for it and turned
    that answer into an exception. Not reachable from the runtime, which
    converts both with int()."""
    arguments = dict(_holding_one_lot_of_two(), **change)
    assert decide(**arguments) == ('open', reason, None)
    assert deal.introspection.unwrap(decide)(**arguments) == ('open', reason, None)
    # ...and through the executor's own entry point, as before the decision moved
    directive = _decide(dict(_ALL_PASS, held_qty=100.0, **dict(dict(pyramid_max_adds=2, held_lots=1), **change)))
    assert (directive.kind, directive.reason, directive.quantity) == ('open', reason, None)


def test_a_lot_bound_that_is_no_number_raises_from_the_decision_itself_with_or_without_the_contract():
    arguments = dict(_holding_one_lot_of_two(), pyramid_max_adds=None)
    for function in (decide, deal.introspection.unwrap(decide)):
        with pytest.raises(TypeError):
            function(**arguments)
