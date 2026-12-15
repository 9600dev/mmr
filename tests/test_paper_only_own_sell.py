"""A ``paper_only`` strategy's own SELL of what the executor holds for it, under live rules.

Owner decision 37 (2026-12-13; BUG-39, the ``paper_only`` half): "Yes, only
after decisions 2 and 14a are built (recommended); today's skip until then".
Both are built: the executor acts on no other account's holdings (decision 2;
the gate is at the head of ``AutoExecutor._process_signal``, before the
decision) and an open is decided under paper rules only when the trader states
a paper account (decision 14a).

``paper_only`` says "this strategy does not open on a live service". The
decision applied it to every signal, so the strategy's SELL of shares the
executor ALREADY held for it was skipped as "paper_only strategy in live
trading mode" - the strategy's own exit was lost, and the holding was left to
its time exit, its disaster stop and the operator. The executor can hold shares
for such a strategy under live rules only after a flag change: the service
bought under paper rules and came back under live ones (its own mode is no
longer the word ``paper``) beside the same account, or the entry gained
``paper_only`` after the holding was built. ``paper_only`` is now what
``auto_execute`` and RUNNING already were: a gate on OPENS.

What this file holds:

* THE DECISION, word for word, for a ``paper_only`` strategy under live rules:
  the SELL of an attributed holding closes exactly that holding; the kill
  switch and the per-bar dedup stop it as they stop every signal; a BUY, a SELL
  while flat and anything else are refused in the words they always were. One
  property says the whole of it over the input cube: only the SELL of a
  holding is decided as if the strategy were not ``paper_only``.
* THE WRONG DECISIONS the change could have been, each shown to break a row
  and the one sentence.
* THE EXECUTOR, restarted under live rules on the database it bought on (a
  real ``AutoExecutor``, its DuckDB holdings and SQLite intent journal; the
  account's broker is the recording stand-in of ``stale_state_support``): the
  SELL closes the holding, beside a working stop as well; a BUY is still
  skipped in the ``paper_only`` words, flat and holding, armed or not; the kill
  switch still stops the SELL.
* ANOTHER ACCOUNT (owner decision 2, the precondition): the same SELL for a
  holding written under another account sends nothing to either account, and
  sells the lot once the trader is back on the holding's own.
* BOTH SERVICES (the stack of tests/test_own_sell_at_the_broker.py: runtime,
  executor, SDK, RPC handler, ``Trader``, the placement chokepoint; only the
  far side of the IB adapter is a stand-in): the worker's SELL cancels the
  holding's stop and one SELL for the attributed quantity crosses the adapter.

TO SEE THE CHANGE: on the tree before it every test here whose name says the
SELL closes fails with the skip row "paper_only strategy in live trading
mode"; the refusals, the kill switch and the other account pass on both.
The exits that must be the same on both trees are in
tests/test_paper_only_sell_exits_differential.py.
"""
import pytest
from hypothesis import example, find, given, settings, strategies as st

from stale_state_support import (
    LIVE, PAPER, WDS, AccountBroker, Clock, executor_environment, signal, start_executor, stop_executor)
from test_intent_support import age_opening_fills, inline_worker
from test_own_sell_at_the_broker import EXIT, MANUAL, NAME, QUANTITY, STOP, THE_EXIT, stack  # noqa: F401
from trader.data.duckdb_store import DuckDBConnection
from trader.objects import Action
from trader.trading.signal_decision import decide
from trader.trading.strategy import StrategyState

PAPER_ONLY = 'paper_only strategy in live trading mode'
NOT_RUNNING = 'strategy is not RUNNING'
DISARMED = 'auto_execute is false'
KILL_SWITCH = 'kill switch (MMR_AUTO_EXECUTE_DISABLED) is set'
BAR_LABEL = '2026-09-14 11:05:00'

# The SELL of 85 attributed shares by a RUNNING, armed strategy that is
# paper_only, decided under live rules with the second arm unset. Every row
# below says what is different from this.
_THE_SELL = dict(action='SELL', auto_execute=True, state_running=True, paper_only=True, signal_quantity=0.0,
                 pyramid_max_adds=0, bar_size_seconds=60.0, kill_switch=False, paper_trading=False, held_qty=85.0,
                 already_executed_bar=False, cooldown_active=False, bar_age_seconds=10.0, stale_bar_multiple=3.0,
                 live_armed=False, held_lots=1, bar_label=BAR_LABEL, action_label='SELL')
_A_BUY = dict(action='BUY', action_label='BUY', live_armed=True)


# ---------------------------------------------------------------------------
# The decision, word for word
# ---------------------------------------------------------------------------

CLOSES = [
    ('the sell of the holding', dict(), 85.0),
    ('of half a share', dict(held_qty=0.5), 0.5),
    ('of exactly one share', dict(held_qty=1.0), 1.0),
    ('of the smallest holding there is', dict(held_qty=5e-324), 5e-324),
    ('on a live service that is armed', dict(live_armed=True), 85.0),
    ('by a strategy that is disarmed as well', dict(auto_execute=False), 85.0),
    ('by a strategy that is not RUNNING as well', dict(state_running=False), 85.0),
    ('by a strategy that is disarmed and not RUNNING', dict(auto_execute=False, state_running=False), 85.0),
    ('inside the cooldown', dict(cooldown_active=True), 85.0),
    ('on a bar that cannot be dated', dict(bar_age_seconds=None), 85.0),
    ('on a stale bar', dict(bar_age_seconds=86400.0), 85.0),
    ('with no bar interval and no stale multiple', dict(bar_size_seconds=0.0, stale_bar_multiple=float('nan')), 85.0),
    ('of a full pyramid stack', dict(pyramid_max_adds=2, held_lots=3, held_qty=255.0), 255.0),
    ('carrying a size of its own, which a close ignores', dict(signal_quantity=30.0), 85.0),
]

REFUSALS = [
    # What stops every signal stops this one.
    ('the sell of the holding, with the kill switch set', dict(kill_switch=True), KILL_SWITCH),
    ('the sell of the holding, for a bar already executed', dict(already_executed_bar=True),
     f'already executed for bar {BAR_LABEL}'),
    # Everything else from a paper_only strategy under live rules is refused, in the words it always was.
    ('a sell while flat', dict(held_qty=0.0), PAPER_ONLY),
    ('a sell with a negative attributed quantity', dict(held_qty=-5.0), PAPER_ONLY),
    ('a sell while flat, for a bar already executed', dict(held_qty=0.0, already_executed_bar=True), PAPER_ONLY),
    ('a buy while flat, armed', dict(_A_BUY, held_qty=0.0, held_lots=0), PAPER_ONLY),
    ('a buy while flat, not armed', dict(_A_BUY, held_qty=0.0, held_lots=0, live_armed=False), PAPER_ONLY),
    ('a buy while holding, single lot', dict(_A_BUY), PAPER_ONLY),
    ('a buy while holding half a share', dict(_A_BUY, held_qty=0.5), PAPER_ONLY),
    ('a buy that would be an add inside the lot bound', dict(_A_BUY, pyramid_max_adds=2), PAPER_ONLY),
    ('a buy over a full stack', dict(_A_BUY, pyramid_max_adds=2, held_lots=3), PAPER_ONLY),
    ('an action that is neither, while flat', dict(action='', action_label='NEUTRAL', held_qty=0.0), PAPER_ONLY),
    ('an action that is neither, while holding', dict(action='', action_label='NEUTRAL'), PAPER_ONLY),
    # ...and a strategy with an earlier gate down is refused by that gate: the first that fails names itself.
    ('a buy from a disarmed strategy', dict(_A_BUY, auto_execute=False), DISARMED),
    ('a sell while flat from a disarmed strategy', dict(held_qty=0.0, auto_execute=False), DISARMED),
    ('a buy from a strategy that is not RUNNING', dict(_A_BUY, state_running=False), NOT_RUNNING),
    ('a sell while flat from a strategy that is not RUNNING', dict(held_qty=0.0, state_running=False), NOT_RUNNING),
]


def _check_the_closes(decision):
    for name, change, quantity in CLOSES:
        assert decision(**dict(_THE_SELL, **change)) == ('close', 'SELL while holding', quantity), name


def _check_the_refusals(decision):
    for name, change, reason in REFUSALS:
        assert decision(**dict(_THE_SELL, **change)) == ('skip', reason, None), name


class TestTheDecisionForAPaperOnlyStrategyUnderLiveRules:
    @pytest.mark.parametrize('name,change,quantity', CLOSES, ids=[row[0] for row in CLOSES])
    def test_the_sell_of_an_attributed_holding_closes_exactly_that_holding(self, name, change, quantity):
        assert decide(**dict(_THE_SELL, **change)) == ('close', 'SELL while holding', quantity)

    @pytest.mark.parametrize('name,change,reason', REFUSALS, ids=[row[0] for row in REFUSALS])
    def test_everything_else_is_refused_in_the_words_it_always_was(self, name, change, reason):
        assert decide(**dict(_THE_SELL, **change)) == ('skip', reason, None)

    @pytest.mark.parametrize('control', [dict(paper_trading=True), dict(paper_only=False)],
                             ids=['on paper', 'not paper_only'])
    @pytest.mark.parametrize('name,change,quantity', CLOSES, ids=[row[0] for row in CLOSES])
    def test_the_same_sell_closes_the_same_where_the_gate_never_applied(self, name, change, quantity, control):
        """The control: the flag changes nothing about a close."""
        assert decide(**dict(_THE_SELL, **control, **change)) == ('close', 'SELL while holding', quantity)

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
        action=action, auto_execute=draw(st.booleans()), state_running=draw(st.booleans()),
        signal_quantity=draw(_ANY_FLOAT), pyramid_max_adds=draw(st.integers(-2, 6)),
        bar_size_seconds=draw(_ANY_FLOAT), kill_switch=draw(st.sampled_from([False, False, False, True])),
        held_qty=held, already_executed_bar=draw(st.sampled_from([False, False, False, True])),
        cooldown_active=draw(st.booleans()), bar_age_seconds=draw(st.one_of(st.none(), _ANY_FLOAT)),
        stale_bar_multiple=draw(_ANY_FLOAT), live_armed=draw(st.booleans()), held_lots=draw(st.integers(-2, 12)),
        bar_label=BAR_LABEL, action_label=action or 'NEUTRAL')


@st.composite
def _an_opening(draw):
    """A BUY that every gate but ``paper_only`` lets through on a live, armed
    service: RUNNING, on a fresh bar, flat or as an add inside its lot bound."""
    arguments = dict(_THE_SELL, **_A_BUY, held_qty=draw(st.sampled_from([0.0, -0.0, -3.0])), held_lots=0,
                     signal_quantity=draw(st.sampled_from([0.0, 30.0])),
                     bar_age_seconds=draw(st.floats(min_value=-1e6, max_value=180.0)))
    if draw(st.booleans()):
        adds = draw(st.integers(1, 5))
        arguments.update(held_qty=draw(st.floats(min_value=0.0, exclude_min=True, max_value=1e6)),
                         pyramid_max_adds=adds, held_lots=draw(st.integers(0, adds)))
    return arguments


def _the_paper_only_half(decision, arguments):
    """What ``decision`` must answer for ``arguments`` from a paper_only
    strategy under live rules, given what it answers for the same arguments
    from a strategy that is not paper_only."""
    if arguments['kill_switch']:
        return ('skip', KILL_SWITCH, None)
    if arguments['action'] == 'SELL' and arguments['held_qty'] > 0:
        return decision(**dict(arguments, paper_only=False, paper_trading=False))
    if not arguments['auto_execute']:
        return ('skip', DISARMED, None)
    if not arguments['state_running']:
        return ('skip', NOT_RUNNING, None)
    return ('skip', PAPER_ONLY, None)


class TestOnlyTheSellOfAHoldingIsDecidedAsIfTheStrategyWereNotPaperOnly:
    """The whole change in one sentence, over the whole input cube.

    For a paper_only strategy under live rules: the SELL of an attributed
    holding gets exactly the answer it would get from a strategy that is not
    paper_only - a close, or whatever stops that strategy's close too - and
    every other signal is refused as it always was."""

    @settings(max_examples=3000, deadline=None)
    @given(arguments=_any_call())
    @example(arguments=dict(_THE_SELL))
    @example(arguments=dict(_THE_SELL, auto_execute=False, state_running=False))
    @example(arguments=dict(_THE_SELL, held_qty=0.5))
    @example(arguments=dict(_THE_SELL, held_qty=0.0))
    @example(arguments=dict(_THE_SELL, **_A_BUY))
    @example(arguments=dict(_THE_SELL, **_A_BUY, pyramid_max_adds=2))
    @example(arguments=dict(_THE_SELL, already_executed_bar=True))
    @example(arguments=dict(_THE_SELL, kill_switch=True))
    def test_for_every_call(self, arguments):
        answer = decide(**dict(arguments, paper_only=True, paper_trading=False))
        assert answer == _the_paper_only_half(decide, arguments), arguments

    @settings(max_examples=500, deadline=None)
    @given(arguments=_an_opening())
    @example(arguments=dict(_THE_SELL, **_A_BUY, held_qty=0.0, held_lots=0))
    @example(arguments=dict(_THE_SELL, **_A_BUY, pyramid_max_adds=2))                # an add inside the lot bound
    @example(arguments=dict(_THE_SELL, **_A_BUY, held_qty=0.5, pyramid_max_adds=1))
    def test_a_buy_that_every_other_gate_lets_through_is_refused_by_paper_only_alone(self, arguments):
        """``paper_only`` stays a gate on every open under live rules, whatever
        is held. Stated over openings - a BUY that opens the moment the flag is
        off - because a BUY drawn at random is refused by some other gate
        nearly every time, and a statement about those passes with this gate
        removed."""
        assert decide(**dict(arguments, paper_only=False))[0] == 'open'
        assert decide(**dict(arguments, paper_only=True)) == ('skip', PAPER_ONLY, None)


# ---------------------------------------------------------------------------
# The wrong decisions this could have been
# ---------------------------------------------------------------------------

def _under_the_gate(arguments):
    return arguments['paper_only'] and not arguments['paper_trading']


def _the_gate_removed(**arguments):
    """The branch deleted: a paper_only strategy opens on a live service."""
    return decide(**dict(arguments, paper_only=False))


def _exempting_a_buy_that_holds(**arguments):
    """The exemption written without the action: ``not (held_qty > 0)``."""
    if _under_the_gate(arguments) and arguments['action'] == 'BUY' and arguments['held_qty'] > 0:
        return decide(**dict(arguments, paper_only=False))
    return decide(**arguments)


def _exempting_a_sell_while_flat(**arguments):
    """The exemption written without the holding: ``action == 'SELL'``."""
    if _under_the_gate(arguments) and arguments['action'] == 'SELL':
        return decide(**dict(arguments, paper_only=False))
    return decide(**arguments)


def _closing_from_inside_the_branch(**arguments):
    """The close RETURNED where the gate stood, ahead of the per-bar dedup:
    the same bar's SELL closes twice."""
    answer = decide(**arguments)
    if (_under_the_gate(arguments) and arguments['action'] == 'SELL' and arguments['held_qty'] > 0
            and not arguments['kill_switch']):
        return ('close', 'SELL while holding', arguments['held_qty'])
    return answer


def _exempting_only_a_running_armed_strategy(**arguments):
    """``auto_execute and state_running and action == 'SELL' and held_qty > 0``."""
    answer = decide(**arguments)
    if (_under_the_gate(arguments) and answer[0] == 'close'
            and not (arguments['auto_execute'] and arguments['state_running'])):
        return ('skip', PAPER_ONLY, None)
    return answer


def _exempting_only_more_than_one_share(**arguments):
    """``held_qty > 1``: a fractional holding loses its exit."""
    answer = decide(**arguments)
    if _under_the_gate(arguments) and answer[0] == 'close' and not arguments['held_qty'] > 1:
        return ('skip', PAPER_ONLY, None)
    return answer


def _the_decision_as_it_was(**arguments):
    """Before owner decision 37: paper_only refused the SELL of a holding too."""
    answer = decide(**arguments)
    if _under_the_gate(arguments) and answer[0] == 'close':
        return ('skip', PAPER_ONLY, None)
    return answer


WRONG_DECISIONS = {
    'the gate removed': (_the_gate_removed, _check_the_refusals),
    'a BUY that holds is exempt': (_exempting_a_buy_that_holds, _check_the_refusals),
    'a SELL while flat is exempt': (_exempting_a_sell_while_flat, _check_the_refusals),
    'the close is answered ahead of the dedup': (_closing_from_inside_the_branch, _check_the_refusals),
    'only a RUNNING, armed strategy is exempt': (_exempting_only_a_running_armed_strategy, _check_the_closes),
    'only a holding of more than one share is exempt': (_exempting_only_more_than_one_share, _check_the_closes),
    'the decision as it was': (_the_decision_as_it_was, _check_the_closes),
}


class TestTheStatementsHaveTeeth:
    @pytest.mark.parametrize('name', sorted(WRONG_DECISIONS))
    def test_a_wrong_decision_breaks_a_row_of_the_tables(self, name):
        wrong, broken_table = WRONG_DECISIONS[name]
        with pytest.raises(AssertionError):
            broken_table(wrong)

    @pytest.mark.parametrize('name', sorted(WRONG_DECISIONS))
    def test_a_wrong_decision_breaks_the_one_sentence(self, name):
        wrong, _table = WRONG_DECISIONS[name]

        def broken(arguments):
            arguments = dict(arguments, paper_only=True, paper_trading=False)
            return wrong(**arguments) != _the_paper_only_half(decide, arguments)

        find(_any_call(), broken, settings=settings(max_examples=5000, deadline=None, database=None))


# ---------------------------------------------------------------------------
# The executor, restarted under live rules on the database it bought on
# ---------------------------------------------------------------------------

ALPHA = 'alpha'
LOT = 60.0
OTHER = LIVE          # an account that is not the one the holding was bought on


class Books:
    """One trading database and two accounts' brokers; ``start`` is a start of
    strategy_service - a NEW executor - beside the trader of one account, with
    the executor's own mode stated (``paper_trading``)."""

    def __init__(self, tmp_path, monkeypatch, protective_pct='0'):
        self.monkeypatch = monkeypatch
        self.clock = Clock()
        executor_environment(monkeypatch, self.clock, protective_pct)
        self.path = tmp_path / 'mmr.duckdb'
        self.brokers = {PAPER: AccountBroker(PAPER),
                        OTHER: AccountBroker(OTHER, first_proposal_id=600, first_protective_id=8000)}
        self.account = None
        self.executor = None

    @property
    def broker(self):
        return self.brokers[self.account]

    def start(self, account, *, paper_trading):
        if self.executor is not None:
            stop_executor(self.executor)
        self.account = account
        self.executor = inline_worker(start_executor(self.path, self.brokers[account], paper_trading=paper_trading))
        age_opening_fills(self.executor)
        self.executor.manage_positions()

    def signal(self, action, **kwargs):
        """A signal of the paper_only strategy on the next bar."""
        kwargs.setdefault('paper_only', True)
        self.executor._process_signal(signal(ALPHA, WDS.conId, action, self.clock.next_bar(), **kwargs))

    def bought_on_paper(self):
        """The paper_only strategy buys a lot while the service is on paper."""
        self.start(PAPER, paper_trading=True)
        self.signal(Action.BUY, quantity=LOT)
        self.executor.manage_positions()
        assert self.holding() == LOT and self.broker.broker[WDS.conId] == LOT

    def holding(self):
        position = self.executor.state.open_position(ALPHA, WDS.conId)
        return None if position is None else position['quantity']

    def orders(self, account=None):
        """(kind, action, quantity) of everything the account's broker was sent, cancels by kind alone."""
        return [('cancel',) if sent['kind'] == 'cancel' else (sent['kind'], sent['action'], sent['quantity'])
                for sent in self.brokers[account or self.account].sent]

    def last_decision(self):
        return self.executor.state.db.execute(
            'SELECT action, decision, reason FROM auto_exec_bar_log WHERE strategy=? ORDER BY created DESC LIMIT 1',
            [ALPHA], fetch='one')

    def close(self):
        if self.executor is not None:
            stop_executor(self.executor)
        DuckDBConnection._instances.clear()


@pytest.fixture
def books(tmp_path, monkeypatch):
    built = []

    def build(protective_pct='0'):
        home = tmp_path / f'books-{len(built)}'
        home.mkdir()
        built.append(Books(home, monkeypatch, protective_pct))
        return built[-1]

    yield build
    for one in built:
        one.close()


class TestTheExecutorUnderLiveRules:
    def test_the_sell_closes_the_holding_the_strategy_bought_on_paper(self, books):
        b = books()
        b.bought_on_paper()
        b.start(PAPER, paper_trading=False)                # the service is back, its own mode no longer `paper`

        b.signal(Action.SELL)

        assert b.orders() == [('order', 'BUY', LOT), ('order', 'SELL', LOT)], b.last_decision()
        assert b.holding() is None and b.broker.broker[WDS.conId] == 0

    @pytest.mark.parametrize('state', [dict(state_running=False), dict(auto_execute=False),
                                       dict(state_running=False, auto_execute=False)],
                             ids=['not RUNNING', 'disarmed', 'disarmed and not RUNNING'])
    def test_it_closes_it_whatever_else_would_stop_an_open(self, books, state):
        b = books()
        b.bought_on_paper()
        b.start(PAPER, paper_trading=False)

        b.signal(Action.SELL, **state)

        assert b.orders()[-1] == ('order', 'SELL', LOT), b.last_decision()
        assert b.holding() is None and b.broker.broker[WDS.conId] == 0

    def test_beside_the_holdings_working_stop_the_stop_is_cancelled_and_the_lot_is_sold(self, books):
        b = books('8')
        b.bought_on_paper()
        assert b.broker.working_stop_quantity(ALPHA, WDS.conId) == LOT
        b.start(PAPER, paper_trading=False)
        before = len(b.orders())

        b.signal(Action.SELL)

        assert b.orders()[before:] == [('cancel',), ('order', 'SELL', LOT)], b.last_decision()
        assert b.broker.working_stop_quantity(ALPHA, WDS.conId) == 0
        assert b.holding() is None and b.broker.broker[WDS.conId] == 0

    @pytest.mark.parametrize('armed', [True, False], ids=['armed', 'not armed'])
    @pytest.mark.parametrize('holding', [True, False], ids=['holding', 'flat'])
    def test_a_buy_is_still_skipped_in_the_paper_only_words(self, books, armed, holding):
        b = books()
        if armed:
            b.monkeypatch.setenv('MMR_AUTO_EXECUTE_LIVE', '1')
        if holding:
            b.bought_on_paper()
        b.start(PAPER, paper_trading=False)
        before = b.orders()

        b.signal(Action.BUY, quantity=LOT, pyramid_max_adds=2)

        assert b.orders() == before and b.holding() == (LOT if holding else None)
        assert b.last_decision() == ('BUY', 'skip', PAPER_ONLY)

    def test_a_sell_with_nothing_held_is_still_skipped_in_the_paper_only_words(self, books):
        b = books()
        b.start(PAPER, paper_trading=False)

        b.signal(Action.SELL)

        assert b.orders() == [] and b.last_decision() == ('SELL', 'skip', PAPER_ONLY)

    def test_the_kill_switch_still_stops_the_sell(self, books):
        b = books()
        b.bought_on_paper()
        b.start(PAPER, paper_trading=False)
        b.monkeypatch.setenv('MMR_AUTO_EXECUTE_DISABLED', '1')

        b.signal(Action.SELL)

        assert b.orders() == [('order', 'BUY', LOT)] and b.holding() == LOT

    def test_the_same_bars_sell_is_not_executed_twice(self, books):
        b = books()
        b.bought_on_paper()
        b.start(PAPER, paper_trading=False)
        b.signal(Action.SELL)
        assert b.orders() == [('order', 'BUY', LOT), ('order', 'SELL', LOT)]

        b.executor._process_signal(signal(ALPHA, WDS.conId, Action.SELL, b.clock.bar, paper_only=True))

        assert b.orders() == [('order', 'BUY', LOT), ('order', 'SELL', LOT)]


class TestAHoldingWrittenUnderAnotherAccount:
    """Owner decision 2, which decision 37 waited for: "on a mismatch the
    executor does not start (no opens, strategy exits, stops, retirement)"."""

    def test_the_same_sell_sends_nothing_to_either_account(self, books):
        b = books()
        b.bought_on_paper()
        b.brokers[OTHER].manual_trade(WDS.conId, 500.0)    # the other account holds the same instrument
        b.start(OTHER, paper_trading=False)

        b.signal(Action.SELL)

        assert b.orders(OTHER) == [] and b.orders(PAPER) == [('order', 'BUY', LOT)]
        assert b.brokers[OTHER].broker[WDS.conId] == 500.0 and b.holding() == LOT
        action, decision, reason = b.last_decision()
        assert (action, decision) == ('SELL', 'refused') and PAPER in reason

    def test_back_on_the_holdings_own_account_it_sells_the_lot_there(self, books):
        b = books()
        b.bought_on_paper()
        b.brokers[OTHER].manual_trade(WDS.conId, 500.0)
        b.start(OTHER, paper_trading=False)
        b.signal(Action.SELL)
        b.start(PAPER, paper_trading=False)

        b.signal(Action.SELL)

        assert b.orders(OTHER) == [] and b.orders(PAPER) == [('order', 'BUY', LOT), ('order', 'SELL', LOT)]
        assert b.holding() is None and b.brokers[OTHER].broker[WDS.conId] == 500.0


# ---------------------------------------------------------------------------
# Both services: from the worker's result to the broker
# ---------------------------------------------------------------------------

def paper_only_holding(stack, *, live_rules=True, holding='attributed', **signal_fields):  # noqa: F811
    """The stack of tests/test_own_sell_at_the_broker.py with its deployment
    marked ``paper_only: true`` in strategy_runtime.yaml: the strategy buys 40
    under paper rules (its stop - order 2 - working at 9.20, beside the
    operator's 100 shares), and then the executor's own mode stops being the
    word ``paper`` (``live_rules``). The trader, and its account, stay."""
    s = stack()
    s.service.write([s.service.entry(paper_only=True)])
    s.runtime._reconcile_sync()
    assert s.runtime.enable_strategy(NAME) == StrategyState.RUNNING
    s.strategy = s.runtime.get_strategy(NAME)
    s.generation = s.strategy.ctx.deployment_generation
    assert s.strategy.ctx.paper_only is True and s.strategy.ctx.auto_execute is True
    s.hold(holding, **signal_fields)
    if live_rules:
        s.executor.paper_trading = False
    return s


class TestFromTheWorkersResultToTheBroker:
    def test_the_stop_is_cancelled_and_one_sell_for_the_holding_goes_out(self, stack):  # noqa: F811
        s = paper_only_holding(stack)

        s.deliver(Action.SELL)

        assert s.since() == THE_EXIT and s.working() == [EXIT], s.decisions()
        assert s.decisions()[-1] == ('SELL', 'close', 'proposal #2; awaiting fills')
        assert s.closes() == [('WORKING', [3])]

        s.fill(3)
        assert s.holding() is None and s.server.inventory == MANUAL, "the operator's shares are untouched"
        assert s.since() == THE_EXIT and s.working() == [] and s.worker_errors == []

    def test_a_buy_in_the_same_state_opens_nothing_and_the_exit_still_goes_out(self, stack):  # noqa: F811
        """``paper_only`` stays a gate on opens."""
        s = paper_only_holding(stack)
        s.monkeypatch.setenv('MMR_AUTO_EXECUTE_LIVE', '1')

        s.deliver(Action.BUY, quantity=QUANTITY)
        assert s.since() == [] and s.working() == [STOP] and s.holding() == QUANTITY
        assert s.decisions()[-1] == ('BUY', 'skip', PAPER_ONLY)

        s.clock.next_bar()
        s.deliver(Action.SELL)
        assert s.since() == THE_EXIT and s.working() == [EXIT]

    def test_on_paper_the_same_sell_closes_as_it_always_did(self, stack):  # noqa: F811
        """The control."""
        s = paper_only_holding(stack, live_rules=False)
        s.deliver(Action.SELL)
        assert s.since() == THE_EXIT and s.working() == [EXIT]
