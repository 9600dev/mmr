"""A helper's budget against the budgets of the RPCs its command makes. (G112, BUG-75)

A helper gives the command it starts a wall-clock budget and KILLS it when that
runs out. The command, in turn, gives each RPC it makes a budget of its own, and
it is at the end of THAT one that the SDK can say what it knows ("UNKNOWN: direct
order intent ...; reconcile before retrying").

The helper's clock starts first - process start, connect, the upstream check and
contract resolution all come before the RPC that matters. So unless the helper's
budget is LONGER than that RPC's, the helper always gives up first, reports a
connectivity problem, and the SDK's verdict is never printed; the request is by
then with the server, which carries on. Today (BUG-75):

    buy / sell / options / cancel / propose / reject   helper 30 s  =  RPC 30 s    (the helper expires first)
    strategies enable / reload                         helper 30 s  <  RPC 125 s   (an enable that takes 31-125 s is
                                                                                    reported failed and goes RUNNING)
    strategies deploy / undeploy                       helper 30 s  <  RPC 125 s   (both wait for the runtime to
                                                                                    acknowledge the roster)
    approve                                            helper 90 s  >  RPC 30 s    (the one that was fixed)
    close-all-positions / resize-positions             helper 120 s >  RPC 30 s

Both columns are MEASURED, for every state-changing helper. The helper's is the
timeout it hands its subprocess layer. The other is read off the wire: the
helper's own command is run by the real CLI in this process, over a real ``MMR``
whose RPC client keeps the budget each call was given, and the longest is taken.
The comparison rests on nobody's statement of which SDK call a command makes -
`strategies deploy`, whose handler waits on `reload_strategies`, is in no helper's
name. (One table below does name, for each row, the RPC that does the work: it is
the control that the command ran that far.)

What the measure is: the longest budget of ONE RPC. A command makes several in a
row (the upstream check, resolution, the order; one pair per position for a
liquidation), so it is a floor on what the command may legitimately take, not the
whole of it.
"""
from __future__ import annotations

import asyncio
import inspect
from dataclasses import dataclass
from typing import Callable

import pytest

from agent_surface_harness import (STATE_CHANGING_HELPERS, Desk, desk, load_helpers,  # noqa: F401 (fixtures)
                                   no_role_from_the_shell, nothing_leaves_the_process, run_mmr)
from trader.sdk import MMR

BUG_75 = pytest.mark.xfail(strict=True, reason=(
    'BUG-75: state-changing helpers give up at or before the SDK\'s own RPC budget (30 s against 30 s for '
    'orders, 30 s against 125 s for strategies enable / reload - and for deploy / undeploy, whose command waits '
    'on the same reload) and report a failure the SDK has not concluded'))

SDK_DEFAULT = inspect.signature(MMR.__init__).parameters['timeout'].default
CONTROL = inspect.signature(MMR.reload_strategies).parameters['timeout'].default


@dataclass(frozen=True)
class Row:
    call: Callable                # (MMRHelpers, the desk) -> the helper call
    consent: tuple = ()           # what a person adds so that the command acts; the helper does not (BUG-65)


CALLS = {
    'buy': Row(lambda h, desk: h.buy('BHP', market=True, quantity=300, exchange='ASX', currency='AUD')),
    'sell': Row(lambda h, desk: h.sell('BHP', limit_price=44.0, quantity=300)),
    'buy_option': Row(lambda h, desk: h.buy_option('AAPL', '2027-01-15', 250.0, 'C', 5, market=True)),
    'sell_option': Row(lambda h, desk: h.sell_option('AAPL', '2027-01-15', 245.0, 'P', 3, limit_price=2.0)),
    'cancel': Row(lambda h, desk: h.cancel(12345)),
    'cancel_all': Row(lambda h, desk: h.cancel_all()),
    'close_all_positions': Row(lambda h, desk: h.close_all_positions(), consent=('--yes',)),
    'resize_positions': Row(lambda h, desk: h.resize_positions(max_bound=1500.0), consent=('--yes',)),
    # With a quantity: an unsized proposal is sized from the developer's own position_sizing.yaml.
    'propose': Row(lambda h, desk: h.propose('BHP', 'BUY', quantity=300, limit_price=41.5, exchange='ASX',
                                             currency='AUD')),
    'approve': Row(lambda h, desk: h.approve(desk.pending)),
    'reject': Row(lambda h, desk: h.reject(desk.stale, reason='changed thesis')),
    'enable_strategy': Row(lambda h, desk: h.enable_strategy(desk.deployed)),
    'disable_strategy': Row(lambda h, desk: h.disable_strategy(desk.deployed)),
    'reload_strategies': Row(lambda h, desk: h.reload_strategies()),
    # By universe: with --conids the handler builds an SDK of its own to register them.
    'strategy_deploy': Row(lambda h, desk: h.strategy_deploy('smi_bhp', universe='portfolio',
                                                             module='strategies/smi_crossover.py',
                                                             class_name='SMICrossOver')),
    'strategy_undeploy': Row(lambda h, desk: h.strategy_undeploy(desk.deployed)),
}


@dataclass(frozen=True)
class Budgets:
    helper: float                 # what the helper gives the command it starts
    rpcs: dict                    # RPC -> the longest budget the command gave a call of it

    @property
    def sdk(self) -> float:
        """The longest budget the command gave any one RPC."""
        return max(self.rpcs.values())


def _budgets(name: str, desk: Desk) -> Budgets:
    row = CALLS[name]
    module, fake = load_helpers()
    asyncio.run(row.call(module.MMRHelpers, desk))
    (run,) = fake.runs                                   # one command per helper call
    ran = run_mmr([*run.cli_argv, *row.consent], desk.sdk, stdin=run.input or '')
    given: dict = {}
    for call in desk.rpc.calls:
        given[call.name] = max(given.get(call.name, 0), call.options.get('timeout') or SDK_DEFAULT)
    assert given, f'`mmr {" ".join(run.cli_argv)}` reached no RPC: {ran.text}'
    return Budgets(run.timeout, given)


def test_the_table_is_every_state_changing_helper():
    """One row for each helper that changes something at the broker, in the proposal
    store or in the strategy roster: a helper that is in no row has no budget anybody
    looks at."""
    assert set(CALLS) == STATE_CHANGING_HELPERS


def test_the_measurement_sees_both_kinds_of_budget(desk):
    """The client's default, and a per-call override - or the comparisons below
    compare nothing. Each is read from the options the RPC was really made with."""
    assert SDK_DEFAULT > 0 and CONTROL > SDK_DEFAULT
    order = _budgets('buy', desk).rpcs
    assert order['place_order_simple'] == SDK_DEFAULT and set(order.values()) == {SDK_DEFAULT}
    assert _budgets('enable_strategy', desk).rpcs['enable_strategy'] == inspect.signature(
        MMR.enable_strategy).parameters['timeout'].default == CONTROL


@pytest.mark.parametrize('name,waits_on', [
    ('buy', 'place_order_simple'), ('sell', 'place_order_simple'), ('buy_option', 'place_order_simple'),
    ('sell_option', 'place_order_simple'), ('cancel', 'cancel_order'), ('cancel_all', 'cancel_all'),
    ('close_all_positions', 'place_order_simple'), ('resize_positions', 'resize_position'),
    ('propose', 'get_snapshot'), ('approve', 'place_expressive_order'), ('reject', 'execution_snapshot'),
    ('enable_strategy', 'enable_strategy'), ('disable_strategy', 'disable_strategy'),
    ('reload_strategies', 'reload_strategies'), ('strategy_deploy', 'reload_strategies'),
    ('strategy_undeploy', 'reload_strategies'),
])
def test_the_command_a_helper_starts_reaches_the_rpc_that_does_the_work(desk, name, waits_on):
    """The control for every row: the command really ran as far as the call that
    places, cancels, records or reloads - the budget read is that call's, not only
    the upstream check's. (For `reject` it is the question asked of the broker before
    a stale APPROVED proposal is retired; for `propose` the quote it is priced on.)"""
    assert waits_on in _budgets(name, desk).rpcs


# What each column reads TODAY, by name: the table of the module docstring.
TODAY = {
    'buy': (30, SDK_DEFAULT), 'sell': (30, SDK_DEFAULT), 'buy_option': (30, SDK_DEFAULT),
    'sell_option': (30, SDK_DEFAULT), 'cancel': (30, SDK_DEFAULT), 'cancel_all': (30, SDK_DEFAULT),
    'close_all_positions': (120, SDK_DEFAULT), 'resize_positions': (120, SDK_DEFAULT),
    'propose': (30, SDK_DEFAULT), 'approve': (90, SDK_DEFAULT), 'reject': (30, SDK_DEFAULT),
    'enable_strategy': (30, CONTROL), 'disable_strategy': (30, SDK_DEFAULT), 'reload_strategies': (30, CONTROL),
    'strategy_deploy': (30, CONTROL), 'strategy_undeploy': (30, CONTROL),
}
_SHORTER_TODAY = sorted(name for name, (helper, sdk) in TODAY.items() if helper < sdk)
_NOT_LONGER_TODAY = sorted(name for name, (helper, sdk) in TODAY.items() if helper <= sdk)


@pytest.mark.parametrize('name', CALLS)
def test_today_the_two_budgets_are_these(desk, name):
    """TODAY, by name (not endorsed where the first is not above the second: BUG-75)."""
    budgets = _budgets(name, desk)
    assert (budgets.helper, budgets.sdk) == TODAY[name]


def test_the_rows_that_fall_short_today_are_the_four_that_wait_on_the_strategy_runtime():
    assert (SDK_DEFAULT, CONTROL) == (30, 125.0)
    assert _SHORTER_TODAY == ['enable_strategy', 'reload_strategies', 'strategy_deploy', 'strategy_undeploy']
    assert sorted(set(TODAY) - set(_NOT_LONGER_TODAY)) == ['approve', 'close_all_positions', 'resize_positions']


@pytest.mark.parametrize('name', CALLS)
def test_no_helper_gives_its_command_less_than_one_ordinary_rpc_is_given(desk, name):
    """The floor, and it holds for every row today: whatever a command waits on, it
    makes at least one RPC with the client's default budget. A helper that allows
    less than that can never see even that one answer arrive late."""
    assert _budgets(name, desk).helper >= SDK_DEFAULT


@pytest.mark.parametrize('name', [
    pytest.param(name, marks=[BUG_75] if name in _SHORTER_TODAY else []) for name in CALLS])
def test_a_helper_does_not_give_up_before_the_sdk_would(desk, name):
    """At least the budget of the longest RPC its command makes. Less than that and
    the helper reports a failure while the SDK is, by its own rule, still entitled
    to wait for the answer."""
    budgets = _budgets(name, desk)
    assert budgets.helper >= budgets.sdk, (
        f'{name}: the helper allows {budgets.helper} s, its command allows an RPC {budgets.sdk} s ({budgets.rpcs})')


@pytest.mark.parametrize('name', [
    pytest.param(name, marks=[BUG_75] if name in _NOT_LONGER_TODAY else []) for name in CALLS])
def test_a_helper_outlives_the_sdks_own_verdict(desk, name):
    """Strictly longer: the helper's clock starts before the RPC's, so with equal
    budgets the command is killed before it can print what the SDK concluded - the
    UNKNOWN and the intent id never reach the agent."""
    budgets = _budgets(name, desk)
    assert budgets.helper > budgets.sdk, (
        f'{name}: the helper allows {budgets.helper} s, its command allows an RPC {budgets.sdk} s ({budgets.rpcs})')


def test_the_escape_hatch_has_the_default_budget_whatever_the_command():
    """`cli("approve 3")`, `cli("close-all-positions --yes")`: the precaution a named
    helper takes (approve's 90 s) is not taken for the same command typed here."""
    module, fake = load_helpers()
    asyncio.run(module.MMRHelpers.cli('approve 3'))
    asyncio.run(module.MMRHelpers.cancel(12345))
    assert fake.runs[0].timeout == fake.runs[1].timeout
