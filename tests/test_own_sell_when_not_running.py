"""A strategy's own SELL of what the executor holds for it, while the strategy is not RUNNING.

Owner decision 36 (2026-12-13; BUG-39, the RUNNING half): "Yes, execute it; the
kill switch still stops it."

The runtime hands a strategy's SELL to the executor whatever the strategy's
state: it dispatches bars to a strategy that is still waiting for its history,
and a worker's result can land after a disable, a failure or a reload of the
deployment that computed it. The decision used to refuse that SELL as
"strategy is not RUNNING" although the executor held shares for the strategy -
the strategy's own exit was lost, and the holding was left to its time exit,
its disaster stop and the operator. RUNNING is now what ``auto_execute``
already was: a gate on OPENS.

What this file holds, in three parts:

* THE DECISION, word for word, for a strategy that is not RUNNING: the SELL of
  an attributed holding closes exactly that holding; the kill switch and the
  per-bar dedup stop it as they stop every signal; a BUY, a SELL while flat and
  anything else are refused in the words they always were. One property says
  the whole of it: only the SELL of a holding is decided as if the strategy
  were RUNNING.
* THE EXECUTOR, as a table: SELL x every state a strategy can be in x {no
  holding, an attributed holding, an entry order still working}, with what the
  broker stand-in was sent written down. This is the differential of the change
  (the tree before it against the tree with it): the rows that differ are the
  attributed holding in the five states that are not RUNNING - a skip row
  before, the close now - and every other row is the same on both. The work
  items come from the runtime's own hand-off (``build_signal_work``), so a
  state in the table is the runtime's state and not a hand-written flag.
* THE WRONG DECISIONS the change could have been - a BUY exempted, a SELL while
  flat exempted, the exemption only for an armed strategy - each held to the
  statements above and shown to break one.

``paper_only`` on a live service still stops the same SELL (owner decision 37:
only after the executor is bound to one account). Nothing here requires that
skip, so that the unit which removes it meets no test of this file.
"""
import logging
import random

import pandas as pd
import pytest
from hypothesis import example, find, given, settings, strategies as st

from test_intent_support import CONID, OWNER, SnapshotSDK, TS, make_work
from trader.objects import Action, BarSize
from trader.strategy.auto_executor import AutoExecutor
from trader.strategy.signal_handoff import build_signal_work
from trader.trading.signal_decision import decide
from trader.trading.strategy import Signal, StrategyContext, StrategyState

NOT_RUNNING = 'strategy is not RUNNING'
KILL_SWITCH = 'kill switch (MMR_AUTO_EXECUTE_DISABLED) is set'
BAR_LABEL = '2026-07-06 10:40:00'

# The SELL of 140 attributed shares by an armed strategy that is not RUNNING,
# on a paper service. Every row below says what is different from this.
_THE_SELL = dict(action='SELL', auto_execute=True, state_running=False, paper_only=False, signal_quantity=0.0,
                 pyramid_max_adds=0, bar_size_seconds=60.0, kill_switch=False, paper_trading=True, held_qty=140.0,
                 already_executed_bar=False, cooldown_active=False, bar_age_seconds=10.0, stale_bar_multiple=3.0,
                 live_armed=False, held_lots=1, bar_label=BAR_LABEL, action_label='SELL')
_A_BUY = dict(action='BUY', action_label='BUY')


# ---------------------------------------------------------------------------
# The decision, word for word
# ---------------------------------------------------------------------------

CLOSES = [
    ('the sell of the holding', dict(), 140.0),
    ('of half a share', dict(held_qty=0.5), 0.5),
    ('of exactly one share', dict(held_qty=1.0), 1.0),
    ('of the smallest holding there is', dict(held_qty=5e-324), 5e-324),
    ('by a strategy that is disarmed as well, as a retired deployment is', dict(auto_execute=False), 140.0),
    ('inside the cooldown', dict(cooldown_active=True), 140.0),
    ('on a bar that cannot be dated', dict(bar_age_seconds=None), 140.0),
    ('on a stale bar', dict(bar_age_seconds=86400.0), 140.0),
    ('with no bar interval and no stale multiple', dict(bar_size_seconds=0.0, stale_bar_multiple=float('nan')), 140.0),
    ('on a live service that is not armed', dict(paper_trading=False, live_armed=False), 140.0),
    ('on a live service that is armed', dict(paper_trading=False, live_armed=True), 140.0),
    ('of a paper_only strategy on paper', dict(paper_only=True), 140.0),
    ('of a full pyramid stack', dict(pyramid_max_adds=2, held_lots=3, held_qty=420.0), 420.0),
    ('carrying a size of its own, which a close ignores', dict(signal_quantity=25.0), 140.0),
]

REFUSALS = [
    # What stops every signal stops this one.
    ('the sell of the holding, with the kill switch set', dict(kill_switch=True), KILL_SWITCH),
    ('the sell of the holding, disarmed, with the kill switch set', dict(kill_switch=True, auto_execute=False),
     KILL_SWITCH),
    ('the sell of the holding, for a bar already executed', dict(already_executed_bar=True),
     f'already executed for bar {BAR_LABEL}'),
    # Everything else from a strategy that is not RUNNING is refused, in the words it always was.
    ('a sell while flat', dict(held_qty=0.0), NOT_RUNNING),
    ('a sell with a negative attributed quantity', dict(held_qty=-5.0), NOT_RUNNING),
    ('a sell while flat, for a bar already executed', dict(held_qty=0.0, already_executed_bar=True), NOT_RUNNING),
    ('a buy while flat', dict(_A_BUY, held_qty=0.0, held_lots=0), NOT_RUNNING),
    ('a buy while flat on a live armed service', dict(_A_BUY, held_qty=0.0, held_lots=0, paper_trading=False,
                                                      live_armed=True), NOT_RUNNING),
    ('a buy while holding, single lot', dict(_A_BUY), NOT_RUNNING),
    ('a buy while holding half a share', dict(_A_BUY, held_qty=0.5), NOT_RUNNING),
    ('a buy that would be an add inside the lot bound', dict(_A_BUY, pyramid_max_adds=2), NOT_RUNNING),
    ('a buy over a full stack', dict(_A_BUY, pyramid_max_adds=2, held_lots=3), NOT_RUNNING),
    ('an action that is neither, while flat', dict(action='', action_label='NEUTRAL', held_qty=0.0), NOT_RUNNING),
    ('an action that is neither, while holding', dict(action='', action_label='NEUTRAL'), NOT_RUNNING),
    # ...and a strategy that is disarmed as well is refused as disarmed: the first gate that fails names itself.
    ('a buy from a disarmed strategy', dict(_A_BUY, held_qty=0.0, auto_execute=False), 'auto_execute is false'),
    ('a buy while holding from a disarmed strategy', dict(_A_BUY, auto_execute=False), 'auto_execute is false'),
    ('a sell while flat from a disarmed strategy', dict(held_qty=0.0, auto_execute=False), 'auto_execute is false'),
]


def _check_the_closes(decision):
    for name, change, quantity in CLOSES:
        assert decision(**dict(_THE_SELL, **change)) == ('close', 'SELL while holding', quantity), name


def _check_the_refusals(decision):
    for name, change, reason in REFUSALS:
        assert decision(**dict(_THE_SELL, **change)) == ('skip', reason, None), name


class TestTheDecisionForAStrategyThatIsNotRunning:
    @pytest.mark.parametrize('name,change,quantity', CLOSES, ids=[row[0] for row in CLOSES])
    def test_the_sell_of_an_attributed_holding_closes_exactly_that_holding(self, name, change, quantity):
        assert decide(**dict(_THE_SELL, **change)) == ('close', 'SELL while holding', quantity)

    @pytest.mark.parametrize('name,change,reason', REFUSALS, ids=[row[0] for row in REFUSALS])
    def test_everything_else_is_refused_in_the_words_it_always_was(self, name, change, reason):
        assert decide(**dict(_THE_SELL, **change)) == ('skip', reason, None)

    @pytest.mark.parametrize('name,change,quantity', CLOSES, ids=[row[0] for row in CLOSES])
    def test_the_same_sell_closes_the_same_when_the_strategy_is_running(self, name, change, quantity):
        """The control: the state of the strategy changes nothing about a close."""
        assert decide(**dict(_THE_SELL, state_running=True, **change)) == ('close', 'SELL while holding', quantity)

    def test_the_tables_hold_for_the_decision_as_one_statement_each(self):
        """The two checks the wrong decisions below are held to."""
        _check_the_closes(decide)
        _check_the_refusals(decide)


_ANY_FLOAT = st.floats(allow_nan=True, allow_infinity=True)


@st.composite
def _any_call(draw):
    """A call of the decision by a strategy in any state: half of them SELLs,
    most of those against a holding, and every other argument anything at all
    (a NaN attributed quantity excepted: it is read as flat today, which the
    spec leaves out too)."""
    action = draw(st.sampled_from(['SELL', 'SELL', 'SELL', 'BUY', 'BUY', '', 'HOLD']))
    held = draw(st.one_of(
        st.floats(min_value=0.0, exclude_min=True, allow_nan=False, allow_infinity=False),
        st.floats(min_value=0.0, exclude_min=True, allow_nan=False, allow_infinity=False),
        st.sampled_from([0.0, -0.0, -5.0, 0.5, 1.0, float('inf'), float('-inf')]),
        st.floats(allow_nan=False)))
    return dict(
        action=action, auto_execute=draw(st.booleans()), paper_only=draw(st.booleans()),
        signal_quantity=draw(_ANY_FLOAT), pyramid_max_adds=draw(st.integers(-2, 6)),
        bar_size_seconds=draw(_ANY_FLOAT), kill_switch=draw(st.sampled_from([False, False, False, True])),
        paper_trading=draw(st.booleans()), held_qty=held,
        already_executed_bar=draw(st.sampled_from([False, False, False, True])),
        cooldown_active=draw(st.booleans()), bar_age_seconds=draw(st.one_of(st.none(), _ANY_FLOAT)),
        stale_bar_multiple=draw(_ANY_FLOAT), live_armed=draw(st.booleans()), held_lots=draw(st.integers(-2, 12)),
        bar_label=BAR_LABEL, action_label=action or 'NEUTRAL')


@st.composite
def _an_opening(draw):
    """A BUY that every gate but RUNNING lets through: on paper or live and
    armed, on a fresh bar, flat or as an add inside its declared lot bound."""
    arguments = dict(_THE_SELL, **_A_BUY, held_qty=draw(st.sampled_from([0.0, -0.0, -3.0])), held_lots=0,
                     signal_quantity=draw(st.sampled_from([0.0, 25.0])), paper_only=draw(st.booleans()),
                     live_armed=draw(st.booleans()), bar_age_seconds=draw(st.floats(min_value=-1e6, max_value=180.0)))
    if draw(st.booleans()):
        arguments.update(paper_trading=False, live_armed=True, paper_only=False)
    if draw(st.booleans()):
        adds = draw(st.integers(1, 5))
        arguments.update(held_qty=draw(st.floats(min_value=0.0, exclude_min=True, max_value=1e6)),
                         pyramid_max_adds=adds, held_lots=draw(st.integers(0, adds)))
    return arguments


def _the_not_running_half(decision, arguments):
    """What ``decision`` must answer for ``arguments`` from a strategy that is
    not RUNNING, given what it answers for the same arguments from one that is."""
    if arguments['kill_switch']:
        return ('skip', KILL_SWITCH, None)
    if arguments['action'] == 'SELL' and arguments['held_qty'] > 0:
        return decision(**dict(arguments, state_running=True))
    if not arguments['auto_execute']:
        return ('skip', 'auto_execute is false', None)
    return ('skip', NOT_RUNNING, None)


class TestOnlyTheSellOfAHoldingIsDecidedAsIfTheStrategyWereRunning:
    """The whole change in one sentence, over the whole input cube.

    For a strategy that is not RUNNING: the SELL of an attributed holding gets
    exactly the answer it would get from a RUNNING strategy - a close, or
    whatever stops a RUNNING strategy's close too - and every other signal is
    refused as it always was. Stated against the RUNNING answer on purpose: it
    says nothing about WHAT stops a RUNNING strategy's close, so it holds
    before and after ``paper_only`` on a live service stops being one of those
    things (owner decision 37)."""

    @settings(max_examples=3000, deadline=None)
    @given(arguments=_any_call())
    @example(arguments=dict(_THE_SELL))
    @example(arguments=dict(_THE_SELL, auto_execute=False))
    @example(arguments=dict(_THE_SELL, held_qty=0.5))
    @example(arguments=dict(_THE_SELL, held_qty=0.0))
    @example(arguments=dict(_THE_SELL, **_A_BUY))
    @example(arguments=dict(_THE_SELL, **_A_BUY, pyramid_max_adds=2))
    @example(arguments=dict(_THE_SELL, already_executed_bar=True))
    @example(arguments=dict(_THE_SELL, kill_switch=True))
    def test_for_every_call(self, arguments):
        answer = decide(**dict(arguments, state_running=False))
        assert answer == _the_not_running_half(decide, arguments), arguments

    @settings(max_examples=500, deadline=None)
    @given(arguments=_an_opening())
    @example(arguments=dict(_THE_SELL, **_A_BUY, held_qty=0.0, held_lots=0))
    @example(arguments=dict(_THE_SELL, **_A_BUY, pyramid_max_adds=2))                # an add inside the lot bound
    @example(arguments=dict(_THE_SELL, **_A_BUY, held_qty=0.5, pyramid_max_adds=1))
    def test_a_buy_that_every_other_gate_lets_through_is_refused_by_running_alone(self, arguments):
        """RUNNING stays a gate on every open, whatever is held. Stated over
        openings - a BUY that opens the moment the strategy is RUNNING - because
        a BUY drawn at random is refused by some other gate nearly every time,
        and a statement about those passes with this gate removed."""
        assert decide(**dict(arguments, state_running=True))[0] == 'open'
        assert decide(**dict(arguments, state_running=False)) == ('skip', NOT_RUNNING, None)


# ---------------------------------------------------------------------------
# The wrong decisions this could have been
# ---------------------------------------------------------------------------

def _exempting_a_buy_that_holds(**arguments):
    """The exemption written without the action: ``not (held_qty > 0)``."""
    if not arguments['state_running'] and arguments['action'] == 'BUY' and arguments['held_qty'] > 0:
        return decide(**dict(arguments, state_running=True))
    return decide(**arguments)


def _exempting_every_buy(**arguments):
    if not arguments['state_running'] and arguments['action'] == 'BUY':
        return decide(**dict(arguments, state_running=True))
    return decide(**arguments)


def _exempting_a_sell_while_flat(**arguments):
    """The exemption written without the holding: ``action == 'SELL'``."""
    if not arguments['state_running'] and arguments['action'] == 'SELL':
        return decide(**dict(arguments, state_running=True))
    return decide(**arguments)


def _exempting_only_an_armed_strategy(**arguments):
    """``auto_execute and action == 'SELL' and held_qty > 0``."""
    answer = decide(**arguments)
    if (not arguments['state_running'] and not arguments['auto_execute'] and answer[0] == 'close'):
        return ('skip', NOT_RUNNING, None)
    return answer


def _exempting_only_more_than_one_share(**arguments):
    """``held_qty > 1``: a fractional holding loses its exit."""
    answer = decide(**arguments)
    if not arguments['state_running'] and answer[0] == 'close' and not arguments['held_qty'] > 1:
        return ('skip', NOT_RUNNING, None)
    return answer


def _the_decision_as_it_was(**arguments):
    """Before owner decision 36: RUNNING refused the SELL of a holding too."""
    answer = decide(**arguments)
    if not arguments['state_running'] and answer[0] == 'close':
        return ('skip', NOT_RUNNING, None)
    return answer


WRONG_DECISIONS = {
    'a BUY that holds is exempt': (_exempting_a_buy_that_holds, _check_the_refusals),
    'every BUY is exempt': (_exempting_every_buy, _check_the_refusals),
    'a SELL while flat is exempt': (_exempting_a_sell_while_flat, _check_the_refusals),
    'only an armed strategy is exempt': (_exempting_only_an_armed_strategy, _check_the_closes),
    'only a holding of more than one share is exempt': (_exempting_only_more_than_one_share, _check_the_closes),
    'the decision as it was': (_the_decision_as_it_was, _check_the_closes),
}


class TestTheStatementsHaveTeeth:
    @pytest.mark.parametrize('name', sorted(WRONG_DECISIONS))
    def test_a_wrong_decision_breaks_a_row_of_the_tables(self, name):
        wrong, broken_table = WRONG_DECISIONS[name]
        try:
            # A wrong decision that OPENS is stopped by the decision's own contract first.
            broken_table(wrong)
        except Exception as caught:
            assert type(caught).__name__ in ('AssertionError', 'PostContractError'), caught
        else:
            pytest.fail(f'{name}: every row still holds')

    @pytest.mark.parametrize('name', sorted(WRONG_DECISIONS))
    def test_a_wrong_decision_breaks_the_one_sentence(self, name):
        wrong, _table = WRONG_DECISIONS[name]

        def broken(arguments):
            try:
                answer = wrong(**dict(arguments, state_running=False))
            except Exception:
                return True                  # the contract objected to an open
            return answer != _the_not_running_half(wrong, arguments)

        found = find(_any_call(), broken, random=random.Random(20261214),
                     settings=settings(max_examples=5000, deadline=None, database=None))
        assert broken(found)

    def test_the_wrong_decisions_differ_from_the_real_one_only_for_a_strategy_that_is_not_running(self):
        """Each is the real decision with its RUNNING branch rewritten, and nothing else."""
        for wrong, _table in WRONG_DECISIONS.values():
            for _name, change, _expected in CLOSES + REFUSALS:
                arguments = dict(_THE_SELL, state_running=True, **change)
                assert wrong(**arguments) == decide(**arguments)


# ---------------------------------------------------------------------------
# The executor: SELL x the strategy's state x what it holds
# ---------------------------------------------------------------------------

class Broker(SnapshotSDK):
    """The suite's snapshot-bearing broker stand-in, with ONE ordered record of
    everything the executor sent it: proposals, approvals, stops and cancels."""

    def __init__(self):
        super().__init__()
        self.sent = []

    def propose(self, **kwargs):
        self.sent.append(('propose', kwargs['action'], kwargs.get('quantity')))
        return super().propose(**kwargs)

    def approve(self, pid):
        self.sent.append(('approve', pid))
        return super().approve(pid)

    def place_protective_order(self, **kwargs):
        result = super().place_protective_order(**kwargs)
        self.sent.append(('stop', result.obj.order.orderId, kwargs['action'], kwargs['quantity'], kwargs['aux_price']))
        return result

    def cancel(self, oid):
        self.sent.append(('cancel', oid))
        return super().cancel(oid)


def _executor(tmp_path, monkeypatch, broker, *, stop_pct='8'):
    monkeypatch.delenv('MMR_AUTO_EXECUTE_DISABLED', raising=False)
    monkeypatch.delenv('MMR_AUTO_EXECUTE_LIVE', raising=False)
    monkeypatch.delenv('MMR_STALE_BAR_MULTIPLE', raising=False)
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', stop_pct)
    monkeypatch.setattr(AutoExecutor, 'CANCEL_CONFIRM_POLL_S', 0.0)
    monkeypatch.setattr(AutoExecutor, '_now_utc',
                        lambda self: (TS.tz_localize('UTC') + pd.Timedelta(seconds=10)).to_pydatetime())
    return AutoExecutor(str(tmp_path / 'own_sell.duckdb'), paper_trading=True, cooldown_seconds=0,
                        sdk_factory=lambda: broker)


def _decisions(executor):
    return executor.state.db.execute(
        'SELECT action, decision, reason FROM auto_exec_bar_log WHERE strategy=? ORDER BY created',
        [OWNER], fetch='all')


def _handed_over(action, state, minutes=1, **signal):
    """The work item the runtime's own hand-off builds for a signal computed on
    the bar ``minutes`` after the entry bar by a strategy that is in ``state``."""
    context = StrategyContext(name=OWNER, bar_size=BarSize.Mins1, conids=[CONID], universe=None,
                              historical_days_prior=0, paper_only=False, storage=None, universe_accessor=None,
                              logger=logging, auto_execute=True, params={'SESSION_TZ': 'Australia/Sydney'})
    bar = (TS + pd.Timedelta(minutes=minutes)).tz_localize('UTC')
    work = build_signal_work(Signal('the strategy', action, 0.6, 0.4, **signal), context, state, CONID, bar,
                             name=OWNER, bar_size=BarSize.Mins1)
    assert work.state_running is (state is StrategyState.RUNNING) and work.auto_execute is True
    return work


HOLDINGS = ['none', 'attributed', 'entry still working']
NOT_RUNNING_STATES = [state for state in StrategyState if state is not StrategyState.RUNNING]

# What the broker stand-in is sent by the SELL, and what is left, per holding.
# The same for EVERY state of the strategy - that is the statement - except the
# words of the skip when nothing is held.
#   attributed:          140 bought at 100.00 and filled, its disaster stop (order 900) working at 92.00
#   entry still working: 140 ordered (order 1000), 40 filled, the rest working; stop 900 covers the 40
SENT_BY_THE_SELL = {
    'none': [],
    'attributed': [('cancel', 900), ('propose', 'SELL', 140.0), ('approve', 101)],
    'entry still working': [('cancel', 1000), ('cancel', 900), ('propose', 'SELL', 40.0), ('approve', 101)],
}


def _holding(broker, executor, holding):
    """Bring the executor to ``holding`` (the entry is decided while RUNNING)."""
    if holding == 'attributed':
        executor._process_signal(make_work(quantity=140))
        assert executor.state.open_position(OWNER, CONID)['quantity'] == 140
        assert broker.sent == [('propose', 'BUY', 140), ('approve', 100), ('stop', 900, 'SELL', 140.0, 92.0)]
    elif holding == 'entry still working':
        broker.fill_next = 40.0
        executor._process_signal(make_work(quantity=140))
        broker.fill_next = None
        assert executor.state.open_position(OWNER, CONID)['quantity'] == 40
        assert executor.intents.all(kind='OPEN', active=True) != []
        assert broker.sent == [('propose', 'BUY', 140), ('approve', 100), ('stop', 900, 'SELL', 40.0, 92.0)]
    else:
        assert broker.sent == [] and executor.state.open_position(OWNER, CONID) is None
    return len(broker.sent)


def _the_sell_arrives(tmp_path, monkeypatch, state, holding):
    broker = Broker()
    executor = _executor(tmp_path, monkeypatch, broker)
    before = _holding(broker, executor, holding)
    executor._process_signal(_handed_over(Action.SELL, state))
    return broker, executor, broker.sent[before:]


class TestTheExecutorForEveryStateOfTheStrategy:
    @pytest.mark.parametrize('holding', HOLDINGS)
    @pytest.mark.parametrize('state', list(StrategyState), ids=[state.name for state in StrategyState])
    def test_what_the_sell_sends_does_not_depend_on_the_strategys_state(self, tmp_path, monkeypatch, state, holding):
        broker, executor, sent = _the_sell_arrives(tmp_path, monkeypatch, state, holding)

        assert sent == SENT_BY_THE_SELL[holding]
        assert executor.state.open_position(OWNER, CONID) is None
        assert broker.broker.get(CONID, 0) == 0 and broker.active_stops == {}
        action, decision, reason = _decisions(executor)[-1]
        if holding == 'none':
            # Long-only: nothing to sell, nothing sent. Only the words differ.
            assert broker.propose_calls == [] and (action, decision) == ('SELL', 'skip')
            assert reason == ('SELL while flat — long-only, no-op' if state is StrategyState.RUNNING else NOT_RUNNING)
        else:
            assert (action, decision, reason) == ('SELL', 'close', 'proposal #101; awaiting fills')

    @pytest.mark.parametrize('state', NOT_RUNNING_STATES, ids=[state.name for state in NOT_RUNNING_STATES])
    def test_the_stop_is_cancelled_before_the_sell_is_proposed_and_one_sell_goes_out(
            self, tmp_path, monkeypatch, state):
        """The close a RUNNING strategy's SELL gets, step for step: the holding's
        disaster stop first, then ONE proposal for exactly the attributed
        quantity, approved; nothing is left working."""
        broker, executor, sent = _the_sell_arrives(tmp_path, monkeypatch, state, 'attributed')
        assert sent == [('cancel', 900), ('propose', 'SELL', 140.0), ('approve', 101)]
        assert broker.cancelled_stops.keys() == {900} and broker.active_stops == {}
        closing, = [call for call in broker.propose_calls if call['action'] == 'SELL']
        assert closing['quantity'] == 140 and closing['metadata']['strategy'] == OWNER
        assert closing['metadata']['close_reason'] == 'SELL signal'

    @pytest.mark.parametrize('state', NOT_RUNNING_STATES, ids=[state.name for state in NOT_RUNNING_STATES])
    def test_the_kill_switch_still_stops_it(self, tmp_path, monkeypatch, state):
        """"...the kill switch still stops it": nothing is cancelled, nothing is
        proposed, the holding and its stop stay as they were."""
        broker = Broker()
        executor = _executor(tmp_path, monkeypatch, broker)
        before = _holding(broker, executor, 'attributed')
        monkeypatch.setenv('MMR_AUTO_EXECUTE_DISABLED', '1')

        executor._process_signal(_handed_over(Action.SELL, state))
        assert executor.submit_signal(_handed_over(Action.SELL, state, minutes=2)) is False, 'nor is it queued'

        assert broker.sent[before:] == []
        assert executor.state.open_position(OWNER, CONID)['quantity'] == 140
        assert broker.broker[CONID] == 140 and list(broker.active_stops) == [900]

    @pytest.mark.parametrize('state', NOT_RUNNING_STATES, ids=[state.name for state in NOT_RUNNING_STATES])
    def test_the_same_bar_closes_once(self, tmp_path, monkeypatch, state):
        """The per-bar dedup stops a second delivery of the same SELL: with a
        new holding by then, the bar that already closed does not close again."""
        broker, executor, sent = _the_sell_arrives(tmp_path, monkeypatch, state, 'attributed')
        executor._process_signal(make_work(quantity=140, bar_ts=TS + pd.Timedelta(minutes=2)))
        assert executor.state.open_position(OWNER, CONID)['quantity'] == 140
        proposed = len(broker.propose_calls)

        executor._process_signal(_handed_over(Action.SELL, state))            # the bar of the first close, again

        assert len(broker.propose_calls) == proposed and broker.broker[CONID] == 140
        # (the hand-off stamps the bar on the deployment's session clock: 10:40 UTC is 20:40 in Sydney)
        assert _decisions(executor)[-1] == ('SELL', 'skip', 'already executed for bar 2026-07-06 20:40:00+10:00')

    @pytest.mark.parametrize('state', NOT_RUNNING_STATES, ids=[state.name for state in NOT_RUNNING_STATES])
    def test_an_open_is_still_refused_in_the_state_in_which_the_exit_goes_out(self, tmp_path, monkeypatch, state):
        """RUNNING is a gate on opens and stays one. In one and the same state:
        a BUY proposes nothing and is skipped in today's words - flat, and as an
        add to the holding - and the SELL of the holding goes out."""
        broker = Broker()
        executor = _executor(tmp_path, monkeypatch, broker)
        executor._process_signal(_handed_over(Action.BUY, state, minutes=0, quantity=140))
        assert broker.sent == [] and _decisions(executor)[-1] == ('BUY', 'skip', NOT_RUNNING)

        before = _holding(broker, executor, 'attributed')
        executor._process_signal(_handed_over(Action.BUY, state, minutes=1, quantity=140))
        assert broker.sent[before:] == [] and _decisions(executor)[-1] == ('BUY', 'skip', NOT_RUNNING)
        assert executor.state.open_position(OWNER, CONID)['quantity'] == 140

        executor._process_signal(_handed_over(Action.SELL, state, minutes=2))
        assert broker.sent[before:] == [('cancel', 900), ('propose', 'SELL', 140.0), ('approve', 101)]
        assert executor.state.open_position(OWNER, CONID) is None and broker.broker[CONID] == 0

    @pytest.mark.parametrize('state', NOT_RUNNING_STATES, ids=[state.name for state in NOT_RUNNING_STATES])
    def test_the_sell_is_clamped_to_what_the_broker_holds_and_never_sells_the_operators_shares(
            self, tmp_path, monkeypatch, state):
        """As every executor close. 140 attributed; then the account holds only
        60 of them (the SELL is for 60), or 100 of the operator's beside them
        (the SELL is still for 140)."""
        for name, at_the_broker, sold in (('fewer', 60, 60.0), ('more', 240, 140.0)):
            directory = tmp_path / name
            directory.mkdir()
            broker = Broker()
            executor = _executor(directory, monkeypatch, broker)
            before = _holding(broker, executor, 'attributed')
            broker.broker[CONID] = at_the_broker

            executor._process_signal(_handed_over(Action.SELL, state))

            assert broker.sent[before:] == [('cancel', 900), ('propose', 'SELL', sold), ('approve', 101)], name
            assert broker.broker[CONID] == at_the_broker - sold, name
            executor.intents.journal.close()
