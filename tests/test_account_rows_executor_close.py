"""A strategy's close reaches the broker when the account rows carry no number.

tests/test_account_rows_order_paths.py follows an unreadable account row from
the RPC handler to the broker. This is the whole path a strategy's exit takes
before it gets there: the real AutoExecutor, the real ``MMR.propose`` /
``approve``, the real handler and the durable-intent Trader — the stack of
tests/test_executor_close_identity.py — with the account rows read by
production code (``Trader.gather_risk_inputs``, ``Trader.fx_rates_to_base``)
and the SDK's rate table taken from the server's own ``get_fx_rates``.

The rows are IBKR's unset sentinels, which ``float()`` reads as numbers
(BUG-17): the unset double as NetLiquidation, the unset integer as the USD
rate, and both at once.

HARM: a holding whose strategy has said SELL stays open because an account
row is unreadable.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from gate_harness import use_real_account_reader
from review.test_review_strategy_contract import make_work
from test_account_rows_order_paths import _count_net_liquidation_reads
from test_executor_close_identity import (  # noqa: F401  (native is a fixture)
    HELD, NATIVE_OWNER, OTHER, _native_holding_of_four, _native_sell, native)

# name -> (the NetLiquidation row, the USD exchange-rate row)
UNREADABLE_ROWS = {
    'NetLiquidation=unset-double': ('1.7976931348623157E308', '1.0'),
    'USD-rate=unset-integer': ('100000', '2147483647'),
    'both': ('1.7976931348623157E308', '2147483647'),
}


def _the_account_rows_become(ctx, net_liquidation, usd_rate) -> list:
    """From here on the server reads these rows with production code, and the
    SDK is handed the server's own rate table. Returns the list every later
    read of NetLiquidation is appended to."""
    server = ctx.server
    server.client.ib.accountValues = lambda: [
        SimpleNamespace(account=server.ib_account, tag='NetLiquidation', currency='CAD', value=net_liquidation),
        SimpleNamespace(account=server.ib_account, tag='ExchangeRate', currency='USD', value=usd_rate)]
    use_real_account_reader(server)
    ctx.sdk._client.rpc().get_fx_rates = lambda: ctx.api.get_fx_rates()
    return _count_net_liquidation_reads(server)


@pytest.mark.parametrize('rows', list(UNREADABLE_ROWS))
def test_a_strategys_close_reaches_the_broker_when_the_account_rows_carry_no_number(native, rows):
    ctx = native
    _native_holding_of_four(ctx)            # opened, and filled, while the account could be read
    reads = _the_account_rows_become(ctx, *UNREADABLE_ROWS[rows])

    sells = _native_sell(ctx)

    assert [(trade.contract.conId, trade.order.action, float(trade.order.totalQuantity), trade.order.orderType)
            for trade in sells] == [(HELD.conId, 'SELL', 4.0, 'MKT')]
    assert reads == [], 'the close did not read NetLiquidation'
    closing, = ctx.manager.intents.all(strategy=NATIVE_OWNER, conid=HELD.conId, kind='CLOSE')
    assert ctx.proposals.get(closing['payload']['proposal_id']).status == 'EXECUTED'


@pytest.mark.parametrize('rows', list(UNREADABLE_ROWS))
def test_the_same_rows_refuse_the_strategys_next_entry(native, rows):
    """The control: under the rows that let the close through, an ENTRY is
    refused and nothing is sent."""
    ctx = native
    _the_account_rows_become(ctx, *UNREADABLE_ROWS[rows])
    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=OTHER.conId, quantity=4))
    assert ctx.server.placed == []
    opening, = ctx.manager.intents.all(strategy=NATIVE_OWNER, conid=OTHER.conId, kind='OPEN')
    assert opening['status'] == 'REJECTED'
