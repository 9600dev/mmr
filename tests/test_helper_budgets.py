"""A helper's budget against the SDK's budget for the same call. (G112, BUG-75)

A helper gives the command it starts a wall-clock budget and KILLS it when that
runs out. The command, in turn, gives its placement / control RPC a budget of its
own, and it is at the end of THAT one that the SDK can say what it knows ("UNKNOWN:
direct order intent ...; reconcile before retrying").

The helper's clock starts first - process start, connect, the upstream check and
contract resolution all come before the RPC. So unless the helper's budget is
LONGER than the RPC's, the helper always gives up first, reports a connectivity
problem, and the SDK's verdict is never printed; the request is by then with the
server, which carries on. Today (BUG-75):

    buy / sell / options / cancel ...  helper 30 s  =  RPC 30 s     (the helper expires first)
    strategies enable / reload         helper 30 s  <  RPC 125 s    (an enable that takes 31-125 s is
                                                                     reported failed and then goes RUNNING)
    approve                            helper 90 s  >  RPC 30 s     (the one that was fixed)

Both columns are MEASURED here, not written down: the helper's from the timeout it
hands its subprocess layer, the SDK's from the per-call option the real ``MMR``
method asks its RPC client for (or the client's default).
"""
from __future__ import annotations

import asyncio
import inspect

import pytest
from ib_async import Contract

from agent_surface_harness import RecordingRpc, load_helpers, sdk_over
from trader.sdk import MMR

BUG_75 = pytest.mark.xfail(strict=True, reason=(
    'BUG-75: state-changing helpers give up at or before the SDK\'s own RPC budget (30 s against 30 s for '
    'orders, 30 s against 125 s for strategies enable / reload) and report a connectivity problem'))

SDK_DEFAULT = inspect.signature(MMR.__init__).parameters['timeout'].default


def _contract(symbol='BHP', sec_type='STK', **_):
    return Contract(conId=4036812, symbol=str(symbol), secType=sec_type, exchange='SMART', currency='AUD')


# helper name -> (the helper call, the SDK call the CLI makes for it)
CALLS = {
    'buy': (lambda h: h.buy('BHP', market=True, quantity=300),
            lambda sdk: sdk.buy('BHP', quantity=300, market=True)),
    'sell': (lambda h: h.sell('BHP', limit_price=44.0, quantity=300),
             lambda sdk: sdk.sell('BHP', quantity=300, limit_price=44.0)),
    'buy_option': (lambda h: h.buy_option('AAPL', '2027-01-15', 250.0, 'C', 5, market=True),
                   lambda sdk: sdk.buy_option('AAPL', '2027-01-15', 250.0, 'C', 5, market=True)),
    'sell_option': (lambda h: h.sell_option('AAPL', '2027-01-15', 245.0, 'P', 3, limit_price=2.0),
                    lambda sdk: sdk.sell_option('AAPL', '2027-01-15', 245.0, 'P', 3, limit_price=2.0)),
    'cancel': (lambda h: h.cancel(12345), lambda sdk: sdk.cancel(12345)),
    'cancel_all': (lambda h: h.cancel_all(), lambda sdk: sdk.cancel_all()),
    'enable_strategy': (lambda h: h.enable_strategy('orb_googl'), lambda sdk: sdk.enable_strategy('orb_googl')),
    'disable_strategy': (lambda h: h.disable_strategy('orb_googl'), lambda sdk: sdk.disable_strategy('orb_googl')),
    'reload_strategies': (lambda h: h.reload_strategies(), lambda sdk: sdk.reload_strategies()),
    'approve': (lambda h: h.approve(42), None),          # MMR.approve asks for no per-call budget: the default
}


def _helper_budget(name: str) -> float:
    module, fake = load_helpers()
    asyncio.run(CALLS[name][0](module.MMRHelpers))
    (run,) = fake.runs
    return run.timeout


def _sdk_budget(name: str) -> float:
    """The longest budget the SDK gives an RPC of this call."""
    invoke = CALLS[name][1]
    if invoke is None:
        assert 'rpc(timeout' not in inspect.getsource(getattr(MMR, name))
        return SDK_DEFAULT
    rpc = RecordingRpc()
    sdk = sdk_over(rpc)
    sdk._resolve_contract = _contract
    sdk._resolve_option_contract = lambda symbol, expiration, strike, right: _contract(symbol, 'OPT')
    invoke(sdk)
    assert rpc.calls, 'the SDK call reached no RPC'
    return max(call.options.get('timeout') or SDK_DEFAULT for call in rpc.calls)


def test_the_measurement_sees_both_kinds_of_sdk_budget():
    """The default, and a per-call override - or the comparisons below compare nothing."""
    assert _sdk_budget('buy') == SDK_DEFAULT and SDK_DEFAULT > 0
    assert _sdk_budget('enable_strategy') == inspect.signature(MMR.enable_strategy).parameters['timeout'].default
    assert _sdk_budget('reload_strategies') == inspect.signature(MMR.reload_strategies).parameters['timeout'].default
    assert _sdk_budget('enable_strategy') > SDK_DEFAULT


@pytest.mark.parametrize('name', [
    pytest.param(name, marks=[BUG_75] if name in ('enable_strategy', 'reload_strategies') else [])
    for name in CALLS])
def test_a_helper_does_not_give_up_before_the_sdk_would(name):
    """At least the RPC's own budget. Less than that and the helper reports a failure
    while the SDK is, by its own rule, still entitled to wait for the answer."""
    helper, sdk = _helper_budget(name), _sdk_budget(name)
    assert helper >= sdk, f'{name}: the helper allows {helper} s, the SDK allows the RPC {sdk} s'


@pytest.mark.parametrize('name', [
    pytest.param(name, marks=[] if name == 'approve' else [BUG_75]) for name in CALLS])
def test_a_helper_outlives_the_sdks_own_verdict(name):
    """Strictly longer: the helper's clock starts before the RPC's, so with equal
    budgets the command is killed before it can print what the SDK concluded - the
    UNKNOWN and the intent id never reach the agent."""
    helper, sdk = _helper_budget(name), _sdk_budget(name)
    assert helper > sdk, f'{name}: the helper allows {helper} s, the SDK allows the RPC {sdk} s'


def test_the_escape_hatch_has_the_default_budget_whatever_the_command():
    """`cli("approve 3")`, `cli("close-all-positions --yes")`: the precaution a named
    helper takes (approve's 90 s) is not taken for the same command typed here."""
    module, fake = load_helpers()
    asyncio.run(module.MMRHelpers.cli('approve 3'))
    asyncio.run(module.MMRHelpers.cancel(12345))
    assert fake.runs[0].timeout == fake.runs[1].timeout
