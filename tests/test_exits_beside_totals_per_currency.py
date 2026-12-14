"""Exits beside the totals stated per currency: what reaches the broker is what reached it before.

Owner decision 51 (BUG-58) changes three things an operator or a strategy's
fill passes on the way to an exit, and none that decides one:

  * the `portfolio` / `watch` header prints a line per currency, long and
    short market value apart (it printed one signed sum);
  * every ORDER_FILLED event the order tracker journals records the currency
    of the instrument that filled (it recorded none);
  * `strategies pnl` states its figures per (strategy, currency).

tests/test_exits_beside_the_ledger_and_the_portfolio_view.py holds 22
scenarios with every order written down as it crossed the IB adapter - the
real parser, dispatcher, SDK, TraderServiceApi, Trader, risk gate, placement
chokepoint, reduction coordination, order tracker and journal. That file
passes unchanged on the tree before this change and on the tree with it: the
same 42 orders, the same 3 cancels.

This file runs eight of those scenarios again - a plain close, a partial
close, a close beside a working stop, the reduction half of an order through
zero, a strategy's close, a cover, an emergency close with a resize trim, and
an exit that fills while resting - and shows that each WAS in the state the
change changed: the header the operator closed from had its long and its
short apart, and the fills the exits followed (and made) carry their
currency. The orders are compared with the ones written down there. The
tests of the state fail on the tree before the change; the orders are the
same either way.
"""
import io
import re

import pytest
from rich.console import Console

from test_exits_beside_the_ledger_and_the_portfolio_view import SCENARIOS, _run
from trader.data.event_store import EventStore

VIEWS = [
    'view: close row 1 in the REPL - the long',                                           # a plain close
    'view: partial close of the long',                                                    # a partial close
    'view: close beside the operator\'s own stop - the stop is displaced',                # beside a working stop
    'view: a sell through zero - the reduction, then the opening half',                   # the reduction half
]
LEDGERS = [
    'ledger: a refused exclusion batch, then the executor\'s close',                      # a strategy's close
    'ledger: a refused inclusion, then the cover of a short',
    'ledger: a refused batch, then an emergency close and a resize trim',
    'ledger: a batch refused while an exit is working, and the exit then fills',
]


def _same_orders(floor, name):
    _function, _held, sent, cancels, replies = SCENARIOS[name]
    assert floor.sent() == sent
    assert list(floor.broker.cancels) == cancels
    succeeded = floor.order_replies()
    assert succeeded == (replies if replies is not None else [True] * len(succeeded))


def _header_of(frame):
    from trader import mmr_cli
    out = io.StringIO()
    Console(file=out, width=200, force_terminal=False, color_system=None).print(
        mmr_cli._build_portfolio_cards(frame))
    return next(line for line in out.getvalue().splitlines() if 'Positions:' in line)


@pytest.mark.parametrize('name', VIEWS)
def test_the_header_the_operator_closed_from_had_long_and_short_apart(name, tmp_path, monkeypatch, capsys):
    """The book is 100 AUDIT long at 12.50 and 40 OTHER short at 18.00, both USD: 1,250.00
    long and -720.00 short. The header printed `Positions: $ 530.00` before."""
    floor, *_ = _run(name, tmp_path, monkeypatch)
    capsys.readouterr()

    assert floor.shown, 'the operator did not look before closing'
    frame = floor.shown[0]
    assert dict(zip(frame['symbol'], frame['currency'])) == {'AUDIT': 'USD', 'OTHER': 'USD'}
    header = _header_of(frame)
    assert header.split()[0] == 'USD'
    assert re.search(r'Positions: \$\s+1,250\.00 long\s+\$\s+-720\.00 short$', header), header
    assert '530.00' not in header
    _same_orders(floor, name)


@pytest.mark.parametrize('name', LEDGERS)
def test_the_fills_the_exits_followed_and_made_carry_their_currency(name, tmp_path, monkeypatch, capsys):
    floor, *_ = _run(name, tmp_path, monkeypatch)
    capsys.readouterr()

    fills = EventStore(floor.trader.duckdb_path).list_fills()
    assert fills, 'the scenario journaled no fill'
    assert [event.metadata.get('currency') for event in fills] == ['USD'] * len(fills)
    report = EventStore(floor.trader.duckdb_path).realized_pnl_by_strategy()
    # (a scenario that annotated every fill out of the ledger has no entry to show)
    assert all(entry.get('currency') == 'USD' and 'by_currency' not in entry
               for entry in report['strategies'].values())
    _same_orders(floor, name)


def test_the_exits_compared_are_of_five_kinds_and_more():
    assert len(VIEWS) + len(LEDGERS) == 8 and set(VIEWS + LEDGERS) <= set(SCENARIOS)
    sent = [order for name in VIEWS + LEDGERS for order in SCENARIOS[name][2]]
    assert len(sent) >= 12
    assert {order[1] for order in sent} == {'BUY', 'SELL'}
