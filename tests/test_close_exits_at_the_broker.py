"""What `close` and `close-all-positions` put at the broker: the differential of BUG-24 and BUG-76, kept.

Two repairs changed the operator's exit path:

* BUG-24 - a close takes its side and its clamp only from a position size
  that is a finite number. A size that is not one (NaN: a position IB has
  listed and not yet sized) used to read as a short, so `close --quantity 5`
  on it sent BUY 5, and the server placed that beside the long.
* BUG-76 - `close-all-positions` cancels every working order and then closes
  each position; a close that RAISED (a lost reply) ended the loop, and the
  positions after it stayed open with their stops already cancelled.

This system's first rule is that an exit is never refusable, so what reaches
the broker was MEASURED on the tree before the repairs and on the tree with
them, and this file is that measurement with the orders written down. Every
row is one order as it crossed the IB adapter:

    (symbol, side, quantity, type, limit, stop / trailing amount, trailing percent,
     parent order, transmit, time in force, owner)

Everything that decides is the production code: the parser, the dispatcher,
``MMR.portfolio`` / ``MMR.positions`` / ``MMR.close_position`` / ``MMR.sell`` /
``MMR.cancel_all`` on the operator's side; behind the RPC seam the real
``TraderServiceApi``, ``Trader``, risk gate, placement chokepoint, reduction
coordination, order tracker and durable intent journal (``tests/staged_broker.py``).
Replaced: the transport (a call is bound against the real endpoint's signature
and run), the far side of the IB adapter (it records every order and every
cancel), the portfolio summary (answered from the broker's book - or with the
size a scenario says the server's cache holds), and the strategy service (a
scenario says which strategy holds what, and records what its executor is
handed).

THE RESULT. Where the size can be read - every scenario named ``readable:`` -
both trees put exactly these orders and cancels at the broker. Where it cannot
(``unreadable:``), the orders differ in the scenarios that carry ``before``,
and in no other; ``before`` is what the tree before the repairs sent:

* a LONG whose row says NaN, a quantity asked: BUY q went out, an OPENING
  order beside the long. Now nothing is sent. (BUG-24 itself.)
* a SHORT whose row says NaN, more asked than is held: BUY q went out and the
  server split it - the cover, and an opening order for the excess. Now the
  cover alone, clamped to the short the positions read reports.
* a SHORT whose row says NaN while the positions read cannot be had by the
  CLIENT (it fails, or lists no such row): BUY q went out, and the server -
  whose own read was fine here - placed it as the cover. Now nothing is sent:
  the command cannot tell that BUY reduces, and says so. This is the one place
  where an order that reduced is no longer sent; it is the brief's stated
  refusal ("a close whose size is not finite and whose positions report is
  unreadable, has no row ..."), and `mmr buy X --quantity N --market` still
  covers.

Every other unreadable scenario - a short covered for a stated quantity, with
and without a working stop beside it; a close with no quantity; a strategy's
holding; the liquidation over a book with such a row - is the same on both
trees. No scenario cancels an order on one tree that stays working on the
other.

That includes who is ASKED. A full close of a size that can be read asks the
strategy service who holds the instrument and hands each holding to its
executor (which cancels its protective stop first). A close whose size came
from the positions read never did - against NaN no quantity is "all of it" -
and still does not: the cover of a reported short goes out whole and no
executor is handed anything, whatever the strategy service would have
answered (``unreadable: a short a strategy is said to hold ...``; the first
cut of the repair sent BUY 30 there and handed the holding over).

DECISION 11 (2026-12-13, built as fix unit D64): "`close` takes side and size
from the positions read when the cached row has no size or reads zero". Five
scenarios in which the BUG-24 repair sent NOTHING for a row that says NaN - a
reported long (with and without a quantity, and beside its stop), a reported
short with no quantity asked, a strategy's long - were rewritten to that
answer: the close of the position the positions read reports is sent, as a row
of that size would have sent it. So a full close hands a strategy's holding to
its executor, and a close beside the operator's own stop displaces the stop
when the two together exceed the position ("such a close cancels a stop that
stays working today", as the question put it). They carry ``(decision 11)`` in
their names. The cover that was already sent in this state - a stated quantity
against a reported short - is unchanged in every scenario, the two a strategy
is said to hold included: whole, and nothing handed over. The differential of
THAT change is tests/test_close_from_positions_read_exit_differential.py.

``liquidation:`` scenarios are BUG-76's: a close of `close-all-positions`
that is not answered. ``before`` there is what the old tree sent - the first
closes of the same list, and never an order the new tree does not send: the
repair only ADDS the closes the loop was written to send.

To repeat the comparison for a later change: run this file before and after.
"""
import asyncio
import datetime as dt
from typing import NamedTuple, Optional

import pytest

from command_harness import Listing, catalogue, no_role_and_no_key, run_cli, sdk_over
from gate_harness import GateClock
from staged_broker import ACCOUNT, audit, other, staged_stack
from trader.common.reactivex import SuccessFail
from trader.data.data_access import PortfolioSummary

NAN = float('nan')
MARKS = {100: 12.5, 200: 18.0}
COSTS = {100: 10.0, 200: 20.0}
DAILY = {100: 30.0, 200: 20.0}                         # the order of the rows: AUDIT, then OTHER
LISTINGS = (Listing(100, 'AUDIT', 'SMART', 'NASDAQ', 'USD'), Listing(200, 'OTHER', 'SMART', 'NYSE', 'USD'))


class Lost(NamedTuple):
    """How a close's call ends without an answer: ``error`` is what the client
    raises; ``arrived`` says whether trader_service had the request by then."""
    error: BaseException
    arrived: bool = True


class Service:
    """What the SDK reaches over the RPC. Every call that can place, change or cancel an order
    is the real endpoint's, awaited to its reply."""

    def __init__(self, stack):
        self.stack = stack
        self.catalogue = catalogue(LISTINGS)
        self.cache_says = {}            # conId -> the size the portfolio summary reports for it
        self.positions_read = None      # an exception: the CLIENT's positions read ends in it
        self.unlisted = set()           # conIds the client's positions read does not list
        self.lost = {}                  # conId -> Lost: how that instrument's close goes unanswered
        self.holders = []               # rows of list_strategy_holdings
        self.handed = []                # (strategy, conId) handed to a strategy's executor

    # -- reads ---------------------------------------------------------------
    def get_status(self):
        return {'ib_upstream_connected': True,
                'require_proposal_approval': bool(self.stack.trader.require_proposal_approval)}

    def get_portfolio_summary(self):
        rows = []
        for contract, quantity, _cost in self.stack.broker.positions.values():
            if not quantity:
                continue
            con_id = contract.conId
            mark, cost = MARKS[con_id], COSTS[con_id]
            size = self.cache_says.get(con_id, quantity)
            rows.append(PortfolioSummary(contract, size, mark, quantity * mark, cost, (mark - cost) * quantity,
                                         0.0, ACCOUNT, DAILY[con_id]))
        return rows

    def get_positions(self):
        if self.positions_read is not None:
            raise self.positions_read
        return [row for row in self.stack.trader.get_positions() if row.contract.conId not in self.unlisted]

    def get_account_values(self):
        return {'NetLiquidation': {'value': '100000', 'currency': 'USD'}}

    def get_fx_rates(self):
        return {'USD': 1.0}

    def get_trades(self):
        return {}

    def list_strategy_holdings(self, conid=None):
        return [row for row in self.holders if conid is None or row['conid'] == conid]

    def close_strategy_holding(self, strategy, conid, reason=''):
        self.handed.append((strategy, conid))
        return SuccessFail.success(obj={'strategy': strategy, 'conid': conid, 'status': 'SUBMITTED',
                                        'order_ids': [9001]})

    def resolve_symbol(self, symbol, exchange='', universe='', sec_type=''):
        return self.catalogue.resolve_symbol(symbol=symbol, exchange=exchange, universe=universe,
                                             sec_type=sec_type, first_only=type(symbol) is int)

    # -- the order entry: the real endpoint, and a reply that can be lost -------
    def place_order_simple(self, **arguments):
        lost = self.lost.get(arguments['contract'].conId)
        if lost is not None and not lost.arrived:
            raise lost.error

        async def call():
            reply = await self.stack.api.place_order_simple(**arguments)
            if lost is not None:
                raise lost.error
            return reply
        return call()

    # -- everything else: the real endpoint ------------------------------------
    def __getattr__(self, method):
        endpoint = getattr(self.stack.api, method)

        async def call(**arguments):
            reply = endpoint(**arguments)
            return await reply if asyncio.iscoroutine(reply) else reply
        return call


class Floor:
    """An operator's shell over one real order stack, and what the broker saw."""

    def __init__(self, tmp_path, **held):
        self.stack = staged_stack(tmp_path, gate=True, **held)
        self.api, self.broker, self.trader = self.stack.api, self.stack.broker, self.stack.trader
        self.service = Service(self.stack)
        self.mmr, self.rpc = sdk_over(self.service)
        self.raised = []

    def close(self):
        self.stack.close()

    def type(self, *words):
        """`mmr <words>`. Whatever the command printed, or ended in, what it had sent
        by then is at the broker."""
        try:
            run_cli(self.mmr, list(words))
        except Exception as error:
            self.raised.append(error)

    def tell(self, call):
        """A call made of the SDK itself, as a program makes it."""
        try:
            call()
        except Exception as error:
            self.raised.append(error)

    def stop(self, contract, action, quantity, price, **kwargs):
        reply = asyncio.run(self.api.place_standalone_order(contract, action, quantity, 'STP', aux_price=price,
                                                            **kwargs))
        assert reply.is_success(), reply.error

    def sent(self):
        return [(s.symbol, s.action, s.quantity, s.order_type, s.limit_price, s.aux_price,
                 s.trailing_percent, s.parent_id, s.transmit, s.tif, s.owner) for s in self.broker.sent]


class Scenario(NamedTuple):
    run: object
    held: dict
    sent: list
    cancels: list
    handed: list
    before: Optional[dict]              # what the tree before the repairs put at the broker, where it differs


SCENARIOS = {}


def scenario(name, *, sent, cancels=(), handed=(), before=None, **held):
    def register(function):
        assert name not in SCENARIOS, name
        SCENARIOS[name] = Scenario(function, held, list(sent), list(cancels), list(handed), before)
        return function
    return register


def MKT(symbol, side, quantity, owner='global'):
    return (symbol, side, float(quantity), 'MKT', None, None, None, 0, True, 'DAY', owner)


def STP(symbol, side, quantity, price, owner=''):
    return (symbol, side, float(quantity), 'STP', None, price, None, 0, True, 'GTC', owner)


# ---------------------------------------------------------------------------
# The size can be read: every close is the order it was
# ---------------------------------------------------------------------------

@scenario('readable: a plain close', held=100, sent=[MKT('AUDIT', 'SELL', 100)])
def _(floor):
    floor.type('close', 'AUDIT', '--yes')


@scenario('readable: a partial close', held=100, sent=[MKT('AUDIT', 'SELL', 40)])
def _(floor):
    floor.type('close', 'AUDIT', '--quantity', '40', '--yes')


@scenario('readable: a partial cover', other_held=-40, sent=[MKT('OTHER', 'BUY', 15)])
def _(floor):
    floor.type('close', 'OTHER', '--quantity', '15', '--yes')


@scenario('readable: a close for more than is held is clamped', held=100, other_held=-40,
          sent=[MKT('AUDIT', 'SELL', 100), MKT('OTHER', 'BUY', 40)])
def _(floor):
    floor.type('close', 'AUDIT', '--quantity', '500', '--yes')
    floor.type('close', 'OTHER', '--quantity=-500', '--yes')


@scenario('readable: a close beside the operator\'s own stop - the stop is displaced', held=100, cancels=[1],
          sent=[STP('AUDIT', 'SELL', 100, 8.25), MKT('AUDIT', 'SELL', 100)])
def _(floor):
    floor.stop(audit(), 'SELL', 100, 8.25)
    floor.type('close', 'AUDIT', '--yes')


@scenario('readable: a close beside a strategy\'s stop - deferred, the stop left working', held=100,
          sent=[STP('AUDIT', 'SELL', 100, 8.25, 'orb_audit')])
def _(floor):
    floor.stop(audit(), 'SELL', 100, 8.25, order_ref='orb_audit')
    floor.type('close', 'AUDIT', '--yes')


@scenario('readable: the reduction half of a position-crossing sell, then the opening half', held=100,
          sent=[MKT('AUDIT', 'SELL', 100), MKT('AUDIT', 'SELL', 50)])
def _(floor):
    floor.type('sell', 'AUDIT', '--market', '--quantity', '150')


@scenario('readable: a strategy\'s holding is closed through its executor, the rest directly', held=100,
          handed=[('orb_audit', 100)], sent=[MKT('AUDIT', 'SELL', 60)])
def _(floor):
    floor.service.holders = [{'strategy': 'orb_audit', 'conid': 100, 'quantity': 40.0}]
    floor.type('close', 'AUDIT', '--yes')


@scenario('readable: a short a strategy is said to hold, covered whole - handed over, the rest directly',
          other_held=-40, handed=[('orb_other', 200)], sent=[MKT('OTHER', 'BUY', 30)])
def _(floor):
    floor.service.holders = [{'strategy': 'orb_other', 'conid': 200, 'quantity': 10.0}]
    floor.type('close', 'OTHER', '--quantity', '40', '--yes')


@scenario('readable: the liquidation - the stop cancelled, the long sold, the short covered', held=100,
          other_held=-40, cancels=[1],
          sent=[STP('AUDIT', 'SELL', 100, 8.25), MKT('AUDIT', 'SELL', 100), MKT('OTHER', 'BUY', 40)])
def _(floor):
    floor.stop(audit(), 'SELL', 100, 8.25)
    floor.type('close-all-positions', '--yes')


# ---------------------------------------------------------------------------
# The portfolio row says NaN: the state BUG-24 is about
# ---------------------------------------------------------------------------

@scenario('unreadable: a short, a quantity asked - the cover goes out as it did', other_held=-40,
          sent=[MKT('OTHER', 'BUY', 15)])
def _(floor):
    floor.service.cache_says[200] = NAN
    floor.type('close', 'OTHER', '--quantity', '15', '--yes')


@scenario('unreadable: a short, all of it asked by number - the cover goes out as it did', other_held=-40,
          sent=[MKT('OTHER', 'BUY', 40)])
def _(floor):
    floor.service.cache_says[200] = NAN
    floor.type('close', '--conid', '200', '--quantity', '40', '--yes')


@scenario('unreadable: a short beside the operator\'s own stop, a quantity asked - as it did', other_held=-40,
          sent=[STP('OTHER', 'BUY', 40, 24.0), MKT('OTHER', 'BUY', 15)], cancels=[1])
def _(floor):
    floor.stop(other(), 'BUY', 40, 24.0)
    floor.service.cache_says[200] = NAN
    floor.type('close', 'OTHER', '--quantity', '15', '--yes')


@scenario('unreadable: a short, more asked than is held - the cover, without the opening excess', other_held=-40,
          sent=[MKT('OTHER', 'BUY', 40)],
          before={'sent': [MKT('OTHER', 'BUY', 40), MKT('OTHER', 'BUY', 460)]})
def _(floor):
    floor.service.cache_says[200] = NAN
    floor.type('close', 'OTHER', '--quantity', '500', '--yes')


@scenario('unreadable: a short, no quantity asked - the reported short is covered whole (decision 11)',
          other_held=-40, sent=[MKT('OTHER', 'BUY', 40)])
def _(floor):
    floor.service.cache_says[200] = NAN
    floor.type('close', 'OTHER', '--yes')


@scenario('unreadable: a long, no quantity asked - the reported long is sold whole (decision 11)', held=100,
          sent=[MKT('AUDIT', 'SELL', 100)])
def _(floor):
    floor.service.cache_says[100] = NAN
    floor.type('close', 'AUDIT', '--yes')


@scenario('unreadable: a long, a quantity asked - sold, where a BUY opened beside it (decision 11)', held=100,
          sent=[MKT('AUDIT', 'SELL', 30)], before={'sent': [MKT('AUDIT', 'BUY', 30)]})
def _(floor):
    floor.service.cache_says[100] = NAN
    floor.type('close', 'AUDIT', '--quantity', '30', '--yes')


@scenario('unreadable: a long beside its stop, a quantity asked - sold, the stop displaced (decision 11)',
          held=100, sent=[STP('AUDIT', 'SELL', 100, 8.25), MKT('AUDIT', 'SELL', 30)], cancels=[1],
          before={'sent': [STP('AUDIT', 'SELL', 100, 8.25), MKT('AUDIT', 'BUY', 30)]})
def _(floor):
    floor.stop(audit(), 'SELL', 100, 8.25)
    floor.service.cache_says[100] = NAN
    floor.type('close', 'AUDIT', '--quantity', '30', '--yes')


@scenario('unreadable: a strategy\'s long, no quantity asked - handed to its executor, as a row\'s (decision 11)',
          held=100, sent=[], handed=[('orb_audit', 100)])
def _(floor):
    floor.service.holders = [{'strategy': 'orb_audit', 'conid': 100, 'quantity': 100.0}]
    floor.service.cache_says[100] = NAN
    floor.type('close', 'AUDIT', '--yes')


@scenario('unreadable: a short a strategy is said to hold, all of it asked by number - '
          'the cover whole, nothing handed over, as before', other_held=-40, sent=[MKT('OTHER', 'BUY', 40)])
def _(floor):
    floor.service.holders = [{'strategy': 'orb_other', 'conid': 200, 'quantity': 10.0}]
    floor.service.cache_says[200] = NAN
    floor.type('close', 'OTHER', '--quantity', '40', '--yes')


@scenario('unreadable: a short a strategy is said to hold, all of it asked of the SDK - '
          'the cover whole, nothing handed over, as before', other_held=-40, sent=[MKT('OTHER', 'BUY', 40)])
def _(floor):
    floor.service.holders = [{'strategy': 'orb_other', 'conid': 200, 'quantity': 10.0}]
    floor.service.cache_says[200] = NAN
    floor.tell(lambda: floor.mmr.close_position('OTHER', quantity=40))      # no size handed over: the SDK reads


@scenario('unreadable: a position-crossing sell does not read the row - both halves, as before', held=100,
          sent=[MKT('AUDIT', 'SELL', 100), MKT('AUDIT', 'SELL', 50)])
def _(floor):
    floor.service.cache_says[100] = NAN
    floor.type('sell', 'AUDIT', '--market', '--quantity', '150')


@scenario('unreadable: the liquidation over a long whose row says NaN - the other position is closed, as before',
          held=100, other_held=-40, sent=[MKT('OTHER', 'BUY', 40)])
def _(floor):
    floor.service.cache_says[100] = NAN
    floor.type('close-all-positions', '--yes')


@scenario('unreadable: a short, a quantity asked, the client\'s positions read fails - nothing is sent',
          other_held=-40, sent=[], before={'sent': [MKT('OTHER', 'BUY', 15)]})
def _(floor):
    floor.service.cache_says[200] = NAN
    floor.service.positions_read = TimeoutError('RPC get_positions timed out after 30s')
    floor.type('close', 'OTHER', '--quantity', '15', '--yes')


@scenario('unreadable: a short, a quantity asked, the client\'s positions read lists no such row - nothing is sent',
          other_held=-40, sent=[], before={'sent': [MKT('OTHER', 'BUY', 15)]})
def _(floor):
    floor.service.cache_says[200] = NAN
    floor.service.unlisted = {200}
    floor.type('close', 'OTHER', '--quantity', '15', '--yes')


# ---------------------------------------------------------------------------
# A close of the liquidation that is not answered: the state BUG-76 is about
# ---------------------------------------------------------------------------

@scenario('liquidation: the first close\'s reply is lost - the position after it is still closed',
          held=100, other_held=-40, sent=[MKT('AUDIT', 'SELL', 100), MKT('OTHER', 'BUY', 40)],
          before={'sent': [MKT('AUDIT', 'SELL', 100)]})
def _(floor):
    floor.service.lost[100] = Lost(TimeoutError('RPC place_order_simple timed out after 30s; outcome UNKNOWN'))
    floor.type('close-all-positions', '--yes')


@scenario('liquidation: the first close never reaches trader_service - the position after it is still closed',
          held=100, other_held=-40, sent=[MKT('OTHER', 'BUY', 40)], before={'sent': []})
def _(floor):
    floor.service.lost[100] = Lost(ConnectionError('trader_service closed the connection'), arrived=False)
    floor.type('close-all-positions', '--yes')


@scenario('liquidation: the last close\'s reply is lost - each close went out once, as before',
          held=100, other_held=-40, sent=[MKT('AUDIT', 'SELL', 100), MKT('OTHER', 'BUY', 40)])
def _(floor):
    floor.service.lost[200] = Lost(TimeoutError('RPC place_order_simple timed out after 30s; outcome UNKNOWN'))
    floor.type('close-all-positions', '--yes')


@scenario('liquidation: a single close whose reply is lost is sent once, as before', held=100,
          sent=[MKT('AUDIT', 'SELL', 100)])
def _(floor):
    floor.service.lost[100] = Lost(TimeoutError('RPC place_order_simple timed out after 30s; outcome UNKNOWN'))
    floor.type('close', 'AUDIT', '--yes')


# ---------------------------------------------------------------------------
# The check
# ---------------------------------------------------------------------------

def _run(name, tmp_path, monkeypatch):
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)        # one trading day, whatever the wall clock
    row = SCENARIOS[name]
    with no_role_and_no_key():
        floor = Floor(tmp_path, **row.held)
        try:
            row.run(floor)
            return floor, row
        finally:
            floor.close()


@pytest.mark.parametrize('name', list(SCENARIOS))
def test_what_reaches_the_broker(name, tmp_path, monkeypatch, capsys):
    """THE DIFFERENTIAL. Run on the tree before the repairs it fails for exactly
    the scenarios that carry ``before``, with what ``before`` says."""
    floor, row = _run(name, tmp_path, monkeypatch)
    capsys.readouterr()

    assert floor.sent() == row.sent
    assert list(floor.broker.cancels) == row.cancels
    assert floor.service.handed == row.handed
    assert {s.account for s in floor.broker.sent} <= {ACCOUNT}
    assert floor.raised == []                   # no command ends in an exception


def test_where_the_old_tree_differed_is_stated_and_is_never_a_cancel():
    """The stated differences, as data. In the unreadable state the old tree sent
    MORE - an opening BUY, the opening excess of a cover - or the one cover the
    command can no longer confirm. The BUG-24 repair never cancelled an order
    that then stayed working, nor left working one that was then cancelled:
    ``before`` names orders only. Decision 11 then put, in place of the BUY
    that opened beside a reported long, the SELL of the same size - and beside
    the operator's own stop that close displaces the stop, which is the one
    cancel in these scenarios (``DECISION_11``)."""
    differing = {name: row for name, row in SCENARIOS.items() if row.before}
    assert all(set(row.before) == {'sent'} for row in differing.values())
    assert all(name.startswith(('unreadable: ', 'liquidation: ')) for name in differing)
    for name, row in differing.items():
        if name.startswith('unreadable: '):
            # what was sent before and is sent now is in the same order ...
            kept = [order for order in row.before['sent'] if order in row.sent]
            dropped = [order for order in row.before['sent'] if order not in row.sent]
            # ... what is no longer sent is a market BUY ...
            assert dropped and all(order[1] == 'BUY' and order[3] == 'MKT' for order in dropped), name
            added = [order for order in row.sent if order not in row.before['sent']]
            if name.endswith('(decision 11)'):
                # ... and decision 11 sends the close of the reported long where that BUY stood
                assert row.sent == kept + added and len(added) == len(dropped) == 1, name
                assert added[0] == MKT(dropped[0][0], 'SELL', dropped[0][2]), name
            else:
                assert row.sent == kept and row.cancels == [], name
        else:
            # the liquidation: the old tree sent the first closes of the same list and stopped
            sent_before = row.before['sent']
            assert sent_before == [order for order in row.sent if order in sent_before], name
            assert len(sent_before) < len(row.sent), name
    assert sorted(name for name in differing if name.startswith('unreadable: ')) == [
        'unreadable: a long beside its stop, a quantity asked - sold, the stop displaced (decision 11)',
        'unreadable: a long, a quantity asked - sold, where a BUY opened beside it (decision 11)',
        "unreadable: a short, a quantity asked, the client's positions read fails - nothing is sent",
        "unreadable: a short, a quantity asked, the client's positions read lists no such row - nothing is sent",
        'unreadable: a short, more asked than is held - the cover, without the opening excess',
    ]


    assert sorted(name for name in differing if name.startswith('liquidation: ')) == [
        'liquidation: the first close never reaches trader_service - the position after it is still closed',
        "liquidation: the first close's reply is lost - the position after it is still closed",
    ]


def test_decision_11_changed_five_scenarios_and_only_one_of_them_cancels():
    changed = {name: row for name, row in SCENARIOS.items() if name.endswith('(decision 11)')}
    assert len(changed) == 5 and all(name.startswith('unreadable: ') for name in changed)
    assert [name for name, row in changed.items() if row.cancels] == [
        'unreadable: a long beside its stop, a quantity asked - sold, the stop displaced (decision 11)']
    # each sends the close of the reported position, or hands it whole to the strategy that holds it
    assert all(len([order for order in row.sent if order[3] == 'MKT']) == (0 if row.handed else 1)
               for row in changed.values())


def test_every_readable_scenario_is_the_same_on_both_trees():
    assert not [name for name, row in SCENARIOS.items() if name.startswith('readable: ') and row.before]
    assert sum(1 for name in SCENARIOS if name.startswith('readable: ')) == 10
    assert len(SCENARIOS) == 29
