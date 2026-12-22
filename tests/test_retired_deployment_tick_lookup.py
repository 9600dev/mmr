"""A retired deployment whose conids is not a list does not stop the tick feed (BUG-307).

``StrategyRuntime.on_ticker_next`` asks, for every tick, which RETIRED
deployments the tick's instrument belongs to - a deployment that an edit of
its entry replaced, or that was removed from the file, is kept so that it goes
on carrying the exit policy of what it holds. That lookup sits OUTSIDE the
per-strategy protection of the tick handler, and it was a bare membership test
(``conId in (s.conids or [])``).

The loader keeps an entry's conids as they were written. ``conids: '2222'``
(quotes, no brackets) loads, and the edit that repairs the entry retires that
deployment with its TEXT: from then on ``2222 in '2222'`` raised TypeError on
every tick of every instrument. In the running service an exception out of the
tick handler detaches it from the tick feed: no strategy sees another bar and
no time exit is evaluated until strategy_service restarts.

What the lookup does now, and what this file holds it to:

1. A retired deployment's conids are consulted when they are a list, a tuple,
   a set or a mapping. Each answers exactly as it did before.
2. Any other shape - a text, a float - matches NO instrument: the deployment
   is handed no bar, and the tick goes on to everybody else.
3. Whatever a retired deployment looks like, nothing it does in the lookup
   raises out of the tick handler.
4. One ERROR, once per retired deployment, names the deployment whose conids
   could not be read. A deployment that can be read is never named.

THE MAPPING. The brief of the repair says "a list, tuple or set (anything else
matches no instrument)". A mapping is read here as it always was, and that is
deliberate: ``conids: {2222, 3333}`` - braces for brackets - is a YAML MAPPING,
the loader loads it and subscribes the strategy to its keys, and today the
retired deployment is what time-exits an adopted holding on one of them
(``test_a_mapping_goes_on_carrying_the_exit_of_what_it_holds`` passes without
the repair). Matching it to nothing would withhold an exit that goes out
today, which no repair may do; whether such an entry should load at all is the
loader's question (decision 58).

``TestTheExitsThatRideOnTheTick`` sends the exits that depend on this path
through the real ``StrategyRuntime`` and the real ``AutoExecutor`` (the stack
of tests/test_runtime_conid_exits.py), in the state the repair is about - a
retired deployment that cannot be read is in memory - and in the states it
must leave alone. Each test says what the tree without the repair did.

How a retired deployment is made here: through the real loader wherever the
loader loads the shape (a text, a mapping, a list); for a shape it does not
load today (a float, a tuple, a set) a deployment the loader retired has its
conids set afterwards - what the lookup does with it is stated all the same.
"""
import datetime as dt
import logging

import pytest

from test_runtime_conid_exits import (  # noqa: F401  (running, _environment: fixtures of the stack)
    HELD, _adopted, _armed_and_running, _bars, _environment, _manage, _opened_by_the_executor, _orders,
    _seen, _sold, _tick_of_the_service, running)
from trader.objects import Action
from trader.trading.strategy import StrategyState

OTHER = 3333                                             # CSL: not the instrument a text that cannot be read spells

# The shapes that cannot be read, and whether the loader loads them today.
UNREADABLE = {
    "a bare quoted number ('2222')": ('2222', True),
    "another text ('12')": ('12', True),
    'a float (2222.0)': (2222.0, False),
}
# The shapes that can, each over BHP and CSL.
READABLE = {
    'a list': ([2222, 3333], True),
    'a tuple': ((2222, 3333), False),
    'a set': ({2222, 3333}, False),
    'a frozenset': (frozenset({2222, 3333}), False),
    'a mapping (conids: {2222, 3333} in YAML)': ({2222: None, 3333: None}, True),
}


def _retired(stack, conids, through_the_loader, name='beta'):
    """A deployment of ``name`` with these conids, retired by the removal of its entry."""
    before = len(stack.runtime._retired_strategies)
    stack.entries[name] = stack.entry(name, conids=conids if through_the_loader else [2222, 3333])
    stack.apply()
    assert stack.runtime.get_strategy(name) is not None, f'the loader did not load {conids!r}'
    del stack.entries[name]
    stack.apply()
    assert stack.runtime.get_strategy(name) is None
    assert len(stack.runtime._retired_strategies) == before + 1
    deployment = stack.runtime._retired_strategies[-1]
    if not through_the_loader:
        deployment.conids = conids
    assert deployment.name == name and deployment.conids == conids and type(deployment.conids) is type(conids)
    return deployment


def _ticks(stack, conid, count=3):
    for _ in range(count):
        stack.bar(conid)


def _handed_a_bar(stack, monkeypatch):
    """Every (deployment, conId) the tick handler takes up: what the tick's
    instrument was matched to. Read where it asks whether a frame is needed at
    all, not at the management bar behind that question: a retired deployment
    that holds nothing is matched as before and has no frame built for it.
    (What one that holds is handed is the exits' part of this file.)"""
    handed = []
    real = stack.runtime._off_and_holding_nothing

    def asked(strategy, conId, managed):
        handed.append((strategy, conId))
        return real(strategy, conId, managed)
    monkeypatch.setattr(stack.runtime, '_off_and_holding_nothing', asked)
    return handed


def _said(caplog, deployment_name='beta'):
    """The ERROR lines that name a retired deployment whose conids could not be read."""
    return [record.getMessage() for record in caplog.records
            if record.levelno == logging.ERROR and 'retired deployment' in record.getMessage()
            and f'strategy {deployment_name} ' in record.getMessage()]


# ---------------------------------------------------------------------------
# The tick goes on.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('shape', [
    *sorted(UNREADABLE),
    pytest.param('a mapping (conids: {2222, 3333} in YAML)', id='a mapping (a control: it never raised)')])
def test_a_tick_of_another_instrument_does_not_raise_and_the_loaded_strategy_gets_its_bar(running, shape):
    """Without the repair the three shapes that cannot be read raise TypeError
    out of ``on_ticker_next`` on the first tick."""
    conids, through_the_loader = {**UNREADABLE, **READABLE}[shape]
    stack, trader = running(numeric_ticker=False)
    _armed_and_running(stack)
    _retired(stack, conids, through_the_loader)

    _ticks(stack, OTHER, 2)

    assert [(item.worker.name, item.conid) for item in stack.in_flight()] == [('alpha', OTHER)]


@pytest.mark.parametrize('shape', sorted(UNREADABLE))
def test_a_shape_that_cannot_be_read_matches_no_instrument(running, monkeypatch, shape):
    """Rule 2, on the very instrument the text spells: the retired deployment
    is handed nothing, the loaded strategy its bar."""
    conids, through_the_loader = UNREADABLE[shape]
    stack, trader = running(numeric_ticker=False)
    _armed_and_running(stack)
    deployment = _retired(stack, conids, through_the_loader)
    handed = _handed_a_bar(stack, monkeypatch)

    _ticks(stack, HELD)
    _ticks(stack, OTHER)

    assert not [conid for strategy, conid in handed if strategy is deployment]
    assert ('alpha', HELD) in [(item.worker.name, item.conid) for item in stack.in_flight()]


@pytest.mark.parametrize('shape', sorted(READABLE))
def test_a_shape_that_can_be_read_is_matched_to_its_instruments_as_before(running, monkeypatch, shape):
    """Rule 1. A control: every case passes without the repair too. It fails on
    a lookup that reads a list and nothing else."""
    conids, through_the_loader = READABLE[shape]
    stack, trader = running(numeric_ticker=False)
    _armed_and_running(stack)
    deployment = _retired(stack, conids, through_the_loader)
    handed = _handed_a_bar(stack, monkeypatch)

    _ticks(stack, 1111)                                  # WDS: not one of its instruments
    assert not [conid for strategy, conid in handed if strategy is deployment]
    _ticks(stack, HELD)
    _ticks(stack, OTHER)

    assert {conid for strategy, conid in handed if strategy is deployment} == {HELD, OTHER}


def test_a_retired_deployment_whose_name_a_loaded_subscriber_carries_is_left_out_as_before(running, monkeypatch):
    """A control: the deployment an edit replaced is not handed the bar its
    replacement is handed."""
    stack, trader = running(numeric_ticker=False)
    _armed_and_running(stack)
    stack.entries['alpha'] = stack.entry('alpha', threshold=9)       # an edit: the old deployment is retired
    stack.apply()
    replaced, loaded = stack.runtime._retired_strategies[-1], stack.runtime.get_strategy('alpha')
    assert replaced.name == 'alpha' and replaced is not loaded and list(replaced.conids) == [1111, 2222, 3333]
    handed = _handed_a_bar(stack, monkeypatch)

    _ticks(stack, HELD)

    assert {id(strategy) for strategy, conid in handed} == {id(loaded)}


class _Awkward:
    """An element that cannot be compared with a conId."""

    def __eq__(self, other):
        raise RuntimeError('this element cannot be compared')

    __hash__ = None


def test_a_lookup_that_raises_stays_inside_its_own_protection(running, monkeypatch, caplog):
    """Rule 3: a list, so it is consulted - and the membership test itself
    raises. Without the repair the RuntimeError leaves ``on_ticker_next``."""
    stack, trader = running(numeric_ticker=False)
    _armed_and_running(stack)
    deployment = _retired(stack, [2222, 3333], True)
    deployment._context.conids = [_Awkward()]
    handed = _handed_a_bar(stack, monkeypatch)

    with caplog.at_level(logging.ERROR):
        _ticks(stack, OTHER, 2)

    assert [(item.worker.name, item.conid) for item in stack.in_flight()] == [('alpha', OTHER)]
    assert not [conid for strategy, conid in handed if strategy is deployment]
    assert len(_said(caplog)) == 1 and 'this element cannot be compared' in _said(caplog)[0]


# ---------------------------------------------------------------------------
# What is said.
# ---------------------------------------------------------------------------

def test_one_error_names_the_retired_deployment_once(running, caplog):
    """Rule 4: once per deployment, however many ticks and instruments."""
    stack, trader = running(numeric_ticker=False)
    _armed_and_running(stack)
    _retired(stack, '2222', True)

    with caplog.at_level(logging.ERROR):
        _ticks(stack, OTHER)
        _ticks(stack, HELD)
        _ticks(stack, 1111)

    said = _said(caplog)
    assert len(said) == 1, said
    assert "'2222'" in said[0] and 'str' in said[0], said


def test_each_retired_deployment_that_cannot_be_read_is_named(running, caplog):
    stack, trader = running(numeric_ticker=False)
    _armed_and_running(stack)
    _retired(stack, '2222', True)
    _retired(stack, '12', True)

    with caplog.at_level(logging.ERROR):
        _ticks(stack, OTHER)
        _ticks(stack, HELD)

    said = _said(caplog)
    assert len(said) == 2 and "'2222'" in said[0] and "'12'" in said[1], said


@pytest.mark.parametrize('shape', [*sorted(READABLE), 'nothing declared: None', 'nothing declared: an empty list'])
def test_a_retired_deployment_that_can_be_read_is_never_named(running, caplog, shape):
    conids, through_the_loader = {**READABLE, 'nothing declared: None': (None, False),
                                  'nothing declared: an empty list': ([], False)}[shape]
    stack, trader = running(numeric_ticker=False)
    _armed_and_running(stack)
    _retired(stack, conids, through_the_loader)

    with caplog.at_level(logging.ERROR):
        _ticks(stack, OTHER)
        _ticks(stack, HELD)

    assert _said(caplog) == []


# ---------------------------------------------------------------------------
# The exits that ride on the tick.
# ---------------------------------------------------------------------------

def _the_strategy_is_removed(stack, name='alpha'):
    """Its entry is taken out of the file: the deployment is retired and nothing is loaded under its name."""
    del stack.entries[name]
    stack.apply()
    _tick_of_the_service(stack)
    assert stack.runtime.get_strategy(name) is None


class TestTheExitsThatRideOnTheTick:
    """In every test here that is not labelled a control, a retired deployment
    of ANOTHER strategy that cannot be read is in memory (the text '2222'; once
    the float 2222.0). Without the repair each of those ends in TypeError on the
    holding's first tick and nothing is sent; with it, each exit goes out as it
    does when that deployment is not there. The controls pass on both trees."""

    def test_the_max_hold_exit_beside_its_working_stop(self, running, monkeypatch):
        monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', '8')
        stack, trader = running(numeric_ticker=False)
        _armed_and_running(stack)
        _opened_by_the_executor(stack, max_hold_bars=3)
        _manage(stack)
        (stop_id, stop), = stack.sdk.active_stops.items()
        assert (stop['order_type'], stop['action'], stop['quantity'], stop['con_id']) == ('STP', 'SELL', 7.0, HELD)
        _retired(stack, '2222', True)

        _bars(stack, trader, 6)

        assert _sold(stack), _seen(stack)
        assert stack.sdk.cancel_calls == [stop_id] and not stack.sdk.active_stops

    def test_the_flatten_by_time_of_an_adopted_holding(self, running):
        stack, trader = running(numeric_ticker=False)
        _armed_and_running(stack)
        _adopted(stack, close_by_time=dt.time(20, 44))   # 00:39 UTC is 20:39 on the New York clock
        _retired(stack, '2222', True)

        _bars(stack, trader, 8)

        assert _sold(stack), _seen(stack)

    def test_the_strategys_own_close(self, running):
        stack, trader = running(numeric_ticker=False)
        _armed_and_running(stack)
        _opened_by_the_executor(stack)
        _retired(stack, '2222', True)

        _bars(stack, trader, 2)
        bar, = [item for item in stack.in_flight() if item.conid == HELD]
        stack.deliver(bar, action=Action.SELL, quantity=7)

        assert _sold(stack), _seen(stack)

    def test_the_exit_another_retired_deployment_carries(self, running):
        """An adopted holding whose strategy was removed has no managed context:
        its own retired deployment (a list) is all that time-exits it. A lookup
        that gives up on every retired deployment once one cannot be read loses
        this one."""
        stack, trader = running(numeric_ticker=False)
        _armed_and_running(stack)
        _adopted(stack, max_hold_bars=2)
        _tick_of_the_service(stack)
        _retired(stack, '2222', True)                    # first in the list of retired deployments ...
        _the_strategy_is_removed(stack)                  # ... and the one that holds, after it
        assert [type(retired.conids) for retired in stack.runtime._retired_strategies] == [str, list]

        _bars(stack, trader, 5)

        assert _sold(stack), _seen(stack)

    def test_the_exit_goes_out_with_the_unreadable_deployment_after_the_one_that_holds(self, running):
        stack, trader = running(numeric_ticker=False)
        _armed_and_running(stack)
        _adopted(stack, max_hold_bars=2)
        _tick_of_the_service(stack)
        _the_strategy_is_removed(stack)
        _retired(stack, 2222.0, False)
        assert [type(retired.conids) for retired in stack.runtime._retired_strategies] == [list, float]

        _bars(stack, trader, 5)

        assert _sold(stack), _seen(stack)

    def test_a_mapping_goes_on_carrying_the_exit_of_what_it_holds(self, running):
        """A control: SELL BHP 7 without the repair too. ``conids: {1111, 2222,
        3333}`` is a mapping; the strategy trades its keys, and once it is
        retired its deployment alone time-exits an adopted holding. It fails on
        a lookup that matches a mapping to no instrument."""
        stack, trader = running(numeric_ticker=False)
        stack.entries['alpha'] = stack.entry('alpha', conids={1111: None, 2222: None, 3333: None})
        stack.apply()
        assert stack.runtime.enable_strategy('alpha') == StrategyState.RUNNING
        _adopted(stack, max_hold_bars=2)
        _tick_of_the_service(stack)
        _the_strategy_is_removed(stack)
        assert [type(retired.conids) for retired in stack.runtime._retired_strategies] == [dict]

        _bars(stack, trader, 5)

        assert _sold(stack), _seen(stack)

    @pytest.mark.parametrize('shape', ['a tuple', 'a set'])
    def test_a_tuple_or_a_set_goes_on_carrying_the_exit_of_what_it_holds(self, running, shape):
        """A control: the same without the repair."""
        stack, trader = running(numeric_ticker=False)
        _armed_and_running(stack)
        _adopted(stack, max_hold_bars=2)
        _tick_of_the_service(stack)
        _the_strategy_is_removed(stack)
        holder, = stack.runtime._retired_strategies
        holder.conids = READABLE[shape][0]

        _bars(stack, trader, 5)

        assert _sold(stack), _seen(stack)

    def test_nothing_is_sent_for_a_holding_that_is_not_due(self, running):
        """The other direction: with the ticks flowing again, nothing is sent
        for a holding whose exit is not due. (Without the repair: the TypeError.)"""
        stack, trader = running(numeric_ticker=False)
        _armed_and_running(stack)
        _opened_by_the_executor(stack, max_hold_bars=30)
        _retired(stack, '2222', True)

        _bars(stack, trader, 5)

        assert _orders(stack) == [] and stack.sdk.broker[HELD] == 7.0
