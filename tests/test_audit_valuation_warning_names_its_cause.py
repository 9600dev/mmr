"""The audit-trail WARNING for an order that could not be valued names the real cause (K3).

``could not value SELL 1 X for the audit trail (no limit, stop or cached price)`` was also
what was written when the order HAD a price and the exchange rate to the account's currency
was what was missing - as for an exit placed right after a reconnect, before the account's
rates had arrived (paper stack, 2026-12-20). The line now says which of the two it was.
Nothing else changed: the row is still recorded as not evaluable, and no order is refused,
sized or sent differently for it (the line count of the file is the same, on purpose: the
execution model's reach ledger is keyed by line).
"""
import asyncio
import logging
from types import SimpleNamespace

import pytest
from ib_async import Stock

from trader.common.ib_compat import new_limit_order, new_market_order
from trader.data.event_store import EventType
from trader.trading.executioner import TradeExecutioner

NIPPON = Stock('NIPPON', 'SMART', 'JPY', conId=101, primaryExchange='TSEJ')


class _Store:
    def __init__(self):
        self.events = []

    def append(self, event):
        self.events.append(event)


def _executioner(rate):
    trader = SimpleNamespace(
        event_store=_Store(), ib_account='DUM000001', trading_runtime_ib_client_id=5,
        client=SimpleNamespace(ib=SimpleNamespace(tickers=lambda: [])),
        convert_notional=lambda notional, currency: None if rate is None else notional * rate)
    executioner = TradeExecutioner()
    executioner.connect(trader)
    return executioner, trader


def _logged(executioner, order, caplog):
    order.orderId = 7
    with caplog.at_level(logging.WARNING):
        asyncio.run(executioner._log_event(EventType.ORDER_CANCELLED, NIPPON, order, is_exit=True))
    return [record.getMessage() for record in caplog.records if 'for the audit trail' in record.getMessage()]


def test_a_priced_order_with_no_exchange_rate_says_it_is_the_rate(caplog):
    executioner, trader = _executioner(rate=None)
    (line,) = _logged(executioner, new_limit_order('SELL', 3, 1500.0, tif='DAY'), caplog)
    assert 'no exchange rate from JPY to the account currency' in line
    assert 'no limit, stop or cached price' not in line
    (event,) = trader.event_store.events
    assert event.metadata['notional_evaluable'] is False and event.metadata['notional'] == 0.0


def test_an_order_with_no_price_to_hand_says_it_is_the_price(caplog):
    executioner, trader = _executioner(rate=0.0065)
    (line,) = _logged(executioner, new_market_order('SELL', 3, tif='DAY'), caplog)
    assert 'no limit, stop or cached price' in line and 'exchange rate' not in line
    assert trader.event_store.events[0].metadata['notional_evaluable'] is False


def test_an_order_that_is_valued_says_nothing_and_is_recorded_in_the_account_currency(caplog):
    executioner, trader = _executioner(rate=0.0065)
    assert _logged(executioner, new_limit_order('SELL', 3, 1500.0, tif='DAY'), caplog) == []
    (event,) = trader.event_store.events
    assert event.metadata['notional_evaluable'] is True
    assert event.metadata['notional'] == pytest.approx(3 * 1500.0 * 0.0065)
