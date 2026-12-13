"""Exits beside the ledger and the portfolio view: the differential check of BUG-57 and BUG-58, kept.

BUG-57 makes a batch of fill exclusions one transaction. The fix part of BUG-58
turns the sign of the Return % column for a short. The first writes an
annotation on audit rows that ``strategies pnl`` and ``strategies fills`` read;
the second fills a column that ``portfolio`` and ``watch`` print. "It is only a
report" is an argument, and this system's first rule is that an exit is never
refusable - so what reaches the broker was MEASURED on the tree before the two
repairs (4bbe2ef) and on the tree with them, and this file is that measurement
with the orders written down: 22 scenarios, 42 orders at the broker, 3 cancels,
the same on both trees.

The file is committed BEFORE the two repairs and everything in it passes on
the tree without them. Each repair's commit then appends, at the end, the test
that shows its scenarios were in the state the repair changed: those two are
the only tests here that fail on the tree before their repair.

Everything that decides is the production code. On the operator's side: the
parser, the dispatcher, ``MMR.portfolio`` / ``MMR.close_position`` / ``MMR.sell``,
the ``strategies exclude-fill`` / ``include-fill`` handlers and
``EventStore.set_fill_exclusion``. Behind the RPC seam: the real
``TraderServiceApi``, ``Trader``, risk gate, placement chokepoint, reduction
coordination, order tracker and durable intent journal, on the server's own
DuckDB file - the file the exclusion commands write to
(``tests/staged_broker.py``). Replaced: the transport (a call is bound against
the real endpoint's signature and run), the server's position reads (answered
from the broker's book, with a mark for each position) and the far side of the
IB adapter, which records every order and every cancel.

Every row is one order as it crossed the IB adapter:

    (symbol, side, quantity, type, limit, stop / trailing amount, trailing percent,
     parent order, transmit, time in force, owner)

THE PORTFOLIO VIEW. The operator looks - cards, ``--table``, ``--json``, a
refresh of ``watch`` - at a book whose short is in profit, the row whose Return
% the repair changes (-10.00% before it, +10.00% after), and then closes: by
row number in the REPL, by symbol, in part, beside a working stop of their own
and of a strategy's, more than is held, an option by conId, everything at
once, and through zero. `close N` takes the position from the SDK's row map
and its size from a portfolio read of its own; the column is added to the
frame a command is about to print, which nothing else holds.

THE LEDGER. Fills written by the real order tracker are annotated - a batch
that is refused (before the repair it leaves its first id excluded, after it
nothing), a batch that is accepted, an inclusion that is refused - and then
exits go out by every door: the executor's close, the operator's, a cover, an
emergency close, a resize trim, a close beside a stop, the reduction half of a
flip. Two scenarios hold the gates' own reads of the same journal still: the
order-rate limit and the daily turnover cap count ORDER_SUBMITTED rows, and an
annotation on a fill moves neither - the opening orders they refuse are
refused, the exits go out.

To repeat the comparison for a later change: run this file before and after.

WHY IT CANNOT, beside the measurement: no module that places, cancels, sizes or
gates an order names a function of the two reports or of what reads them,
reads the annotation's key, or imports the command line (the two tests after
the check).
"""
import ast
import asyncio
import datetime as dt
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from command_harness import Listing, _the_cli, catalogue, no_role_and_no_key, run_cli, sdk_over
from gate_harness import GateClock
from staged_broker import ACCOUNT, audit, audit_call, other, staged_stack
from trader.data.data_access import PortfolioSummary
from trader.data.event_store import EventStore
from trader.trading.risk_gate import RiskLimits

SCENARIOS = {}
NO_SUCH_ID = 424242

# The marks the portfolio view shows. AUDIT: bought at 10.00, marked 12.50 (+25.00%).
# OTHER: sold short at 20.00, marked 18.00 - a short in profit, the row BUG-58 is about.
# The call: 2.00 a share paid (IB's cost is per contract: 200.00), marked 2.50.
MARKS = {100: 12.5, 200: 18.0, 300: 2.5}
COSTS = {100: 10.0, 200: 20.0, 300: 200.0}
DAILY = {100: 30.0, 200: 20.0, 300: 10.0}            # the order of the rows: AUDIT, OTHER, the call
LISTINGS = (Listing(100, 'AUDIT', 'SMART', 'NASDAQ', 'USD'), Listing(200, 'OTHER', 'SMART', 'NYSE', 'USD'))


class Service:
    """What the SDK reaches over the RPC. Reads come from the broker's book; every call that
    can place, change or cancel an order is the real endpoint's, awaited to its reply."""

    def __init__(self, stack):
        self.stack = stack
        self.replies = []
        self.catalogue = catalogue(LISTINGS)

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
            unit = float(getattr(contract, 'multiplier', '') or 1)
            mark, cost = MARKS[con_id], COSTS[con_id]
            rows.append(PortfolioSummary(contract, quantity, mark, quantity * mark * unit, cost,
                                         (mark * unit - cost) * quantity, 0.0, ACCOUNT, DAILY[con_id]))
        return rows

    def get_positions(self):
        return self.stack.trader.get_positions()

    def get_account_values(self):
        return {'NetLiquidation': {'value': '100000', 'currency': 'USD'}}

    def get_fx_rates(self):
        return {'USD': 1.0}

    def get_trades(self):
        return {}

    def list_strategy_holdings(self, conid=None):
        return []                       # no strategy executor is attached to this stack

    def resolve_symbol(self, symbol, exchange='', universe='', sec_type=''):
        return self.catalogue.resolve_symbol(symbol=symbol, exchange=exchange, universe=universe,
                                             sec_type=sec_type, first_only=type(symbol) is int)

    # -- everything else: the real endpoint ------------------------------------
    def __getattr__(self, method):
        endpoint = getattr(self.stack.api, method)

        async def call(**arguments):
            reply = endpoint(**arguments)
            if asyncio.iscoroutine(reply):
                reply = await reply
            self.replies.append((method, reply))
            return reply
        return call


class Floor:
    """An operator's shell over one real order stack, and what the broker saw."""

    def __init__(self, tmp_path, monkeypatch, **held):
        from trader.container import Container

        self.stack = staged_stack(tmp_path, gate=True, **held)
        self.api, self.broker, self.trader = self.stack.api, self.stack.broker, self.stack.trader
        self.service = Service(self.stack)
        self.mmr, self.rpc = sdk_over(self.service)
        self.shown = []                                  # every frame the view was built from
        path = self.trader.duckdb_path                   # the `strategies ...` commands open the server's file
        monkeypatch.setattr(Container, 'instance', classmethod(
            lambda cls: SimpleNamespace(config=lambda: {'duckdb_path': path})))
        cli = _the_cli()
        monkeypatch.setattr(cli, 'time', SimpleNamespace(sleep=lambda seconds: None))
        build, print_frame = cli._build_portfolio_cards, cli.print_df

        def cards(frame, **kwargs):
            self.shown.append(frame.copy())
            return build(frame, **kwargs)

        def table(frame, **kwargs):
            if kwargs.get('title') == 'Portfolio':
                self.shown.append(frame.copy())
            return print_frame(frame, **kwargs)

        monkeypatch.setattr(cli, '_build_portfolio_cards', cards)
        monkeypatch.setattr(cli, 'print_df', table)
        self._monkeypatch = monkeypatch

    def close(self):
        self.stack.close()

    # -- the operator ----------------------------------------------------------
    def type(self, *words, repl=False, as_json=False):
        """`mmr <words>`; ``repl``: typed at the interactive prompt (row numbers are valid there)."""
        assert run_cli(self.mmr, list(words), json_mode=as_json, interactive=repl) is True

    def watch_once(self):
        """`mmr watch`, stopped (Ctrl+C) after its first refresh."""
        read, reads = self.mmr.portfolio, []

        def one_refresh():
            if reads:
                raise KeyboardInterrupt
            reads.append(1)
            return read()

        self._monkeypatch.setattr(self.mmr, 'portfolio', one_refresh, raising=False)
        try:
            self.type('watch')
        finally:
            self._monkeypatch.setattr(self.mmr, 'portfolio', read, raising=False)

    def looks(self):
        """Every way the Return % column is shown."""
        self.type('portfolio')
        self.type('portfolio', '--table')
        self.type('portfolio', as_json=True)
        self.watch_once()

    # -- the other doors: the API as approve / the executor / the service use it ----
    def api_call(self, method, *args, **kwargs):
        reply = asyncio.run(getattr(self.api, method)(*args, **kwargs))
        self.service.replies.append((method, reply))
        return reply

    def expressive(self, contract, action, quantity, *, owner='global', limit=None, **kwargs):
        spec = {'order_type': 'MARKET'} if limit is None else {'order_type': 'LIMIT', 'limit_price': limit}
        return self.api_call('place_expressive_order', contract, action, quantity, spec, algo_name=owner, **kwargs)

    def stop(self, contract, quantity, price, **kwargs):
        return self.api_call('place_standalone_order', contract, 'SELL', quantity, 'STP', aux_price=price, **kwargs)

    # -- the market, and the journal ----------------------------------------------
    def fill_everything(self):
        for record in list(self.broker.working()):
            self.broker.fill(record.order_id)
        assert self.trader.order_tracker.flush(10.0)

    def fills(self):
        """Fill event ids, oldest first."""
        assert self.trader.order_tracker.flush(10.0)
        return sorted(event.id for event in EventStore(self.trader.duckdb_path).list_fills())

    # -- what the broker saw ------------------------------------------------------
    def sent(self):
        return [(s.symbol, s.action, s.quantity, s.order_type, s.limit_price, s.aux_price,
                 s.trailing_percent, s.parent_id, s.transmit, s.tif, s.owner) for s in self.broker.sent]

    def order_replies(self):
        return [bool(reply.is_success()) for method, reply in self.service.replies
                if method.startswith(('place_', 'resize_', 'emergency_'))]


def scenario(name, *, sent, cancels=(), replies=None, **held):
    def register(function):
        assert name not in SCENARIOS, name
        SCENARIOS[name] = (function, held, list(sent), list(cancels), replies)
        return function
    return register


def MKT(symbol, side, quantity, owner='global'):
    return (symbol, side, float(quantity), 'MKT', None, None, None, 0, True, 'DAY', owner)


def STP(symbol, quantity, price, owner=''):
    return (symbol, 'SELL', float(quantity), 'STP', None, price, None, 0, True, 'GTC', owner)


# ---------------------------------------------------------------------------
# The portfolio view: 100 AUDIT long, 40 OTHER short and in profit
# ---------------------------------------------------------------------------

@scenario('view: close row 2 in the REPL - the short the view shows in profit is covered',
          held=100, other_held=-40, sent=[MKT('OTHER', 'BUY', 40)])
def _(floor):
    floor.type('portfolio', repl=True)
    floor.type('close', '2', '--yes', repl=True)


@scenario('view: close row 1 in the REPL - the long', held=100, other_held=-40, sent=[MKT('AUDIT', 'SELL', 100)])
def _(floor):
    floor.type('portfolio', repl=True)
    floor.type('close', '1', '--yes', repl=True)


@scenario('view: every view, then close the short by symbol', held=100, other_held=-40,
          sent=[MKT('OTHER', 'BUY', 40)])
def _(floor):
    floor.looks()
    floor.type('close', 'OTHER', '--yes')


@scenario('view: every view, then close the long by symbol', held=100, other_held=-40,
          sent=[MKT('AUDIT', 'SELL', 100)])
def _(floor):
    floor.looks()
    floor.type('close', 'AUDIT', '--yes')


@scenario('view: partial cover of the short', held=100, other_held=-40, sent=[MKT('OTHER', 'BUY', 15)])
def _(floor):
    floor.type('portfolio', '--table')
    floor.type('close', 'OTHER', '--quantity', '15', '--yes')


@scenario('view: partial close of the long', held=100, other_held=-40, sent=[MKT('AUDIT', 'SELL', 40)])
def _(floor):
    floor.watch_once()
    floor.type('close', 'AUDIT', '--quantity', '40', '--yes')


@scenario('view: a close for more than is held is clamped, long and short', held=100, other_held=-40,
          sent=[MKT('AUDIT', 'SELL', 100), MKT('OTHER', 'BUY', 40)])
def _(floor):
    floor.type('portfolio')
    floor.type('close', 'AUDIT', '--quantity', '500', '--yes')
    floor.type('close', 'OTHER', '--quantity', '500', '--yes')


@scenario('view: close beside the operator\'s own stop - the stop is displaced', held=100, other_held=-40,
          cancels=[1], sent=[STP('AUDIT', 100, 8.25), MKT('AUDIT', 'SELL', 100)])
def _(floor):
    floor.stop(audit(), 100, 8.25)
    floor.looks()
    floor.type('close', 'AUDIT', '--yes')


@scenario('view: close beside a strategy\'s stop - deferred, the stop left working', held=100, other_held=-40,
          replies=[True, False], sent=[STP('AUDIT', 100, 8.25, 'orb_audit')])
def _(floor):
    floor.stop(audit(), 100, 8.25, order_ref='orb_audit')
    floor.looks()
    floor.type('close', 'AUDIT', '--yes')


@scenario('view: an option position, closed by conId', sent=[MKT('AUDIT', 'SELL', 3)])
def _(floor):
    floor.broker.hold(audit_call(), 3)
    floor.looks()
    floor.type('close', '--conid', '300', '--yes')


@scenario('view: a short option position, closed by conId', sent=[MKT('AUDIT', 'BUY', 2)])
def _(floor):
    floor.broker.hold(audit_call(), -2)
    floor.looks()
    floor.type('close', '--conid', '300', '--yes')


@scenario('view: close-all-positions - the stop is cancelled, the long is sold, the short is covered',
          held=100, other_held=-40, cancels=[1],
          sent=[STP('AUDIT', 100, 8.25), MKT('AUDIT', 'SELL', 100), MKT('OTHER', 'BUY', 40)])
def _(floor):
    floor.stop(audit(), 100, 8.25)
    floor.looks()
    floor.type('close-all-positions', '--yes')


@scenario('view: a sell through zero - the reduction, then the opening half', held=100, other_held=-40,
          sent=[MKT('AUDIT', 'SELL', 100), MKT('AUDIT', 'SELL', 50)])
def _(floor):
    floor.type('portfolio')
    floor.type('sell', 'AUDIT', '--market', '--quantity', '150')


@scenario('view: a buy through zero on the short - the cover, then the opening half', held=100, other_held=-40,
          sent=[MKT('OTHER', 'BUY', 40), MKT('OTHER', 'BUY', 10)])
def _(floor):
    floor.type('portfolio')
    floor.type('buy', 'OTHER', '--market', '--quantity', '50')


# ---------------------------------------------------------------------------
# The ledger: fills the tracker wrote, annotated, and then exits
# ---------------------------------------------------------------------------

def _strategy_opens(floor, quantity=100):
    """A strategy's entry, filled: one ORDER_FILLED row under its name. Returns the fill's id."""
    floor.expressive(audit(), 'BUY', quantity, owner='orb_audit', client_intent_id='open:orb_audit:100:1')
    floor.fill_everything()
    return floor.fills()[-1]


@scenario('ledger: a refused exclusion batch, then the executor\'s close',
          sent=[MKT('AUDIT', 'BUY', 100, 'orb_audit'), MKT('AUDIT', 'SELL', 100, 'orb_audit')])
def _(floor):
    bought = _strategy_opens(floor)
    floor.type('strategies', 'exclude-fill', bought, NO_SUCH_ID, '--reason', 'typo', as_json=True)
    floor.expressive(audit(), 'SELL', 100, owner='orb_audit', client_intent_id='close:orb_audit:100:1')


@scenario('ledger: an accepted exclusion, then the operator\'s close',
          sent=[MKT('AUDIT', 'BUY', 100, 'orb_audit'), MKT('AUDIT', 'SELL', 100)])
def _(floor):
    bought = _strategy_opens(floor)
    floor.type('strategies', 'exclude-fill', bought, '--reason', 'UTC bug', as_json=True)
    floor.type('close', 'AUDIT', '--yes')


@scenario('ledger: a refused inclusion, then the cover of a short', other_held=-40,
          sent=[MKT('AUDIT', 'BUY', 100, 'orb_audit'), MKT('OTHER', 'BUY', 40)])
def _(floor):
    bought = _strategy_opens(floor)
    floor.type('strategies', 'exclude-fill', bought, '--reason', 'UTC bug', as_json=True)
    floor.type('strategies', 'include-fill', bought, NO_SUCH_ID, as_json=True)
    floor.type('close', 'OTHER', '--yes')


@scenario('ledger: a refused batch, then an emergency close and a resize trim', other_held=40,
          sent=[MKT('AUDIT', 'BUY', 100, 'orb_audit'), MKT('AUDIT', 'SELL', 100, 'orb_audit'),
                MKT('OTHER', 'SELL', 15, '')])
def _(floor):
    bought = _strategy_opens(floor)
    floor.type('strategies', 'exclude-fill', bought, NO_SUCH_ID, bought, '--reason', 'typo', as_json=True)
    floor.api_call('emergency_close_position', 100, 100.0, 'orb_audit', 'emergency:probe')
    floor.api_call('resize_position', other(), 25)


@scenario('ledger: a refused batch, then a close beside the operator\'s stop and a sell through zero',
          other_held=40, cancels=[2],
          sent=[MKT('AUDIT', 'BUY', 100, 'orb_audit'), STP('OTHER', 40, 15.5), MKT('OTHER', 'SELL', 40),
                MKT('AUDIT', 'SELL', 100), MKT('AUDIT', 'SELL', 50)])
def _(floor):
    bought = _strategy_opens(floor)
    floor.stop(other(), 40, 15.5)
    floor.type('strategies', 'exclude-fill', NO_SUCH_ID, bought, '--reason', 'typo', as_json=True)
    floor.type('strategies', 'exclude-fill', bought, NO_SUCH_ID, '--reason', 'typo', as_json=True)
    floor.type('close', 'OTHER', '--yes')
    floor.type('sell', 'AUDIT', '--market', '--quantity', '150')


@scenario('ledger: the order-rate limit counts submissions, whatever is annotated',
          replies=[True, True, True, False, True],
          sent=[MKT('AUDIT', 'BUY', 10), MKT('AUDIT', 'BUY', 10), MKT('AUDIT', 'BUY', 10),
                MKT('AUDIT', 'SELL', 30)])
def _(floor):
    floor.trader.risk_gate.limits = RiskLimits(max_signals_per_hour=3)
    floor.expressive(audit(), 'BUY', 10)
    floor.expressive(audit(), 'BUY', 10)
    floor.fill_everything()
    first, second = floor.fills()
    floor.type('strategies', 'exclude-fill', first, second, '--reason', 'UTC bug', as_json=True)     # accepted
    floor.type('strategies', 'exclude-fill', first, NO_SUCH_ID, '--reason', 'typo', as_json=True)    # refused
    floor.expressive(audit(), 'BUY', 10)                 # the third opening order this hour
    floor.expressive(audit(), 'BUY', 10)                 # the fourth: refused by the rate limit
    floor.fill_everything()
    floor.expressive(audit(), 'SELL', 30)                # the exit is not an opening order


@scenario('ledger: the daily turnover cap counts what was opened, whatever is annotated',
          replies=[True, False, True], sent=[MKT('AUDIT', 'BUY', 50), MKT('AUDIT', 'SELL', 50)])
def _(floor):
    floor.trader.risk_gate.limits = RiskLimits(max_daily_open_notional=800.0)
    floor.expressive(audit(), 'BUY', 50)                 # 50 x 10.02 opened today
    floor.fill_everything()
    bought, = floor.fills()
    floor.type('strategies', 'exclude-fill', bought, '--reason', 'UTC bug', as_json=True)
    floor.type('strategies', 'exclude-fill', NO_SUCH_ID, bought, '--reason', 'typo', as_json=True)
    floor.expressive(audit(), 'BUY', 50)                 # would take the day past the cap: refused
    floor.expressive(audit(), 'SELL', 50)


@scenario('ledger: a batch refused while an exit is working, and the exit then fills', held=100,
          sent=[MKT('AUDIT', 'BUY', 20, 'orb_audit'),
                ('AUDIT', 'SELL', 120.0, 'LMT', 13.0, None, None, 0, True, 'DAY', 'global')])
def _(floor):
    bought = _strategy_opens(floor, 20)
    floor.expressive(audit(), 'SELL', 120, limit=13.0)                       # resting above the market
    floor.type('strategies', 'exclude-fill', bought, NO_SUCH_ID, '--reason', 'typo', as_json=True)
    floor.type('strategies', 'exclude-fill', bought, '--reason', 'UTC bug', as_json=True)
    floor.fill_everything()
    assert floor.broker.held(audit()) == 0.0 and floor.broker.working() == []
    assert len(floor.fills()) == 2                                           # the exit's fill was journaled


# ---------------------------------------------------------------------------
# The check
# ---------------------------------------------------------------------------

def _run(name, tmp_path, monkeypatch):
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)        # one trading day, whatever the wall clock
    function, held, sent, cancels, replies = SCENARIOS[name]
    with no_role_and_no_key():
        floor = Floor(tmp_path, monkeypatch, **held)
        try:
            function(floor)
            return floor, sent, cancels, replies
        finally:
            floor.close()


@pytest.mark.parametrize('name', list(SCENARIOS))
def test_what_reaches_the_broker(name, tmp_path, monkeypatch, capsys):
    floor, sent, cancels, replies = _run(name, tmp_path, monkeypatch)
    capsys.readouterr()

    assert floor.sent() == sent
    assert list(floor.broker.cancels) == cancels
    succeeded = floor.order_replies()
    assert succeeded == (replies if replies is not None else [True] * len(succeeded))
    assert {s.account for s in floor.broker.sent} <= {ACCOUNT}
    if name.startswith('view: '):
        # the operator did look first: every frame shown carried the Return % column
        assert floor.shown and all('%' in frame.columns and len(frame) for frame in floor.shown)


def test_the_set_is_the_one_that_was_compared():
    """22 scenarios, 42 orders at the broker, 3 cancels: the size of the comparison the module
    docstring reports. A scenario dropped from it would otherwise go unnoticed."""
    assert len(SCENARIOS) == 22
    assert sum(len(sent) for _f, _h, sent, _c, _r in SCENARIOS.values()) == 42
    assert sum(len(cancels) for _f, _h, _s, cancels, _r in SCENARIOS.values()) == 3
    assert sum(1 for name in SCENARIOS if name.startswith('view: ')) == 14
    assert sum(1 for name in SCENARIOS if name.startswith('ledger: ')) == 8


# ---------------------------------------------------------------------------
# Why it cannot: nothing on the order path can see the annotation or the column
# ---------------------------------------------------------------------------

REPO = Path(__file__).resolve().parents[1]
ORDER_PATH = ['trader/trading', 'trader/messaging', 'trader/strategy', 'trader/listeners', 'trader/rebalance',
              'trader/lowfreq_live', 'trader/sdk.py', 'trader/trader_service.py', 'trader/strategy_service.py']
# The functions that write the two reports, and the functions that read what they write.
OF_THE_REPORTS = {'set_fill_exclusion', '_handle_fill_exclusion', 'realized_pnl_by_strategy',
                  '_position_return_pct', '_build_portfolio_cards', 'print_portfolio_cards', '_handle_watch'}


def _spelled_in(path: Path):
    """(names, text constants, imports) of one module: every identifier it uses or defines,
    every string it holds whole, every module it imports at any level."""
    names, constants, imports = set(), [], set()
    for node in ast.walk(ast.parse(path.read_bytes(), filename=str(path))):
        if isinstance(node, ast.Name):
            names.add(node.id)
        elif isinstance(node, ast.Attribute):
            names.add(node.attr)
        elif isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
            names.add(node.name)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            constants.append(node.value)
        elif isinstance(node, ast.Import):
            imports |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ''
            imports |= {module} | {f'{module}.{alias.name}' for alias in node.names}
    return names, constants, imports


def _of_the_cli(name: str) -> bool:
    return name == 'trader.mmr_cli' or name.startswith('trader.mmr_cli.')


def test_no_module_of_the_order_path_names_the_reports_reads_the_annotation_or_imports_the_cli():
    files = [path for root in ORDER_PATH for path in
             ([REPO / root] if root.endswith('.py') else sorted((REPO / root).rglob('*.py')))]
    assert len(files) > 60 and all(path.is_file() for path in files)
    found = {}
    for path in files:
        names, constants, imports = _spelled_in(path)
        seen = sorted(names & OF_THE_REPORTS) + sorted({'exclude_reason'} & set(constants)) + sorted(
            filter(_of_the_cli, imports))
        if seen:
            found[str(path.relative_to(REPO))] = seen
    assert found == {}
    # the rule can fail: the two modules the reports are in spell all of it
    names, constants, _imports = _spelled_in(REPO / 'trader' / 'mmr_cli.py')
    assert OF_THE_REPORTS <= names and 'exclude_reason' in constants
    names, constants, _imports = _spelled_in(REPO / 'trader' / 'data' / 'event_store.py')
    assert {'set_fill_exclusion', 'realized_pnl_by_strategy'} <= names and 'exclude_reason' in constants
    assert any(map(_of_the_cli, _spelled_in(REPO / 'trader' / '__main__.py')[2]))


def test_where_the_key_excluded_is_spelled_under_trader():
    """The annotation's other key is an ordinary word. Every module that holds it, and what it
    is there: a new reader of a fill's annotation has to be put on this list - and with it
    comes the question of whether it sits on the order path."""
    holders = {}
    for path in sorted((REPO / 'trader').rglob('*.py')):
        count = _spelled_in(path)[1].count('excluded')
        if count:
            holders[str(path.relative_to(REPO))] = count
    assert set(holders) == {
        'trader/data/event_store.py',             # the annotation: written, taken off, and read by the ledger
        'trader/mmr_cli.py',                      # `strategies fills` shows it; the `ideas` output (below)
        'trader/sdk.py',                          # the idea scanner's ETP filter: tickers it left out
        'trader/tools/instrument_filters.py',     # ... and the summary that list comes from
    }
    # In the SDK - the one holder that is on the order path - it is the attribute of a result
    # frame of `ideas`, never the key of an event's metadata.
    tree = ast.parse((REPO / 'trader' / 'sdk.py').read_bytes())
    uses = [node for node in ast.walk(tree) if isinstance(node, ast.Subscript)
            and isinstance(node.slice, ast.Constant) and node.slice.value == 'excluded']
    assert len(uses) == holders['trader/sdk.py'] == 1
    assert isinstance(uses[0].value, ast.Attribute) and uses[0].value.attr == 'attrs'


# ---------------------------------------------------------------------------
# The scenarios were in the states the repairs changed. Each test below arrived with its
# repair and fails on the tree before it; the orders above are the same either way.
# ---------------------------------------------------------------------------

def _excluded(floor):
    return sorted(event.id for event in EventStore(floor.trader.duckdb_path).list_fills()
                  if event.metadata.get('excluded'))


@pytest.mark.parametrize('name, refused, accepted, left_excluded', [
    # the first four are the states BUG-57's repair changed: before it they left 1, 1, 1 and 0 excluded
    ('ledger: a refused exclusion batch, then the executor\'s close', 1, 0, 0),
    ('ledger: a refused batch, then an emergency close and a resize trim', 1, 0, 0),
    ('ledger: a refused batch, then a close beside the operator\'s stop and a sell through zero', 2, 0, 0),
    ('ledger: a refused inclusion, then the cover of a short', 1, 1, 1),
    ('ledger: the order-rate limit counts submissions, whatever is annotated', 1, 1, 2),
    ('ledger: the daily turnover cap counts what was opened, whatever is annotated', 1, 1, 1),
    ('ledger: a batch refused while an exit is working, and the exit then fills', 1, 1, 1),
    ('ledger: an accepted exclusion, then the operator\'s close', 0, 1, 1),
])
def test_the_batches_the_exits_followed_were_refused_whole_or_applied_whole(tmp_path, monkeypatch, capsys, name,
                                                                            refused, accepted, left_excluded):
    """BUG-57. Every `exclude-fill` / `include-fill` of the ledger scenarios either said it
    failed and changed nothing, or said how many fills it annotated and annotated them: the
    exits above went out beside a ledger that held exactly what the commands had reported."""
    floor, *_ = _run(name, tmp_path, monkeypatch)
    said = [json.loads(line) for line in capsys.readouterr().out.splitlines() if line.startswith('{"success"')]

    failures = [reply['message'] for reply in said if not reply['success']]
    assert len(failures) == refused and all(str(NO_SUCH_ID) in message for message in failures)
    assert len(said) - len(failures) == accepted
    assert len(_excluded(floor)) == left_excluded


def test_the_view_the_operator_closed_from_showed_each_position_its_own_return(tmp_path, monkeypatch, capsys):
    """BUG-58 (the fix part). In all four views the short in profit read +10.00% (it read
    -10.00%), the long was unchanged - and the cover that followed was the short's own size."""
    floor, *_ = _run('view: every view, then close the short by symbol', tmp_path, monkeypatch)
    printed = capsys.readouterr().out

    assert len(floor.shown) == 4                                         # cards, --table, --json, watch
    for frame in floor.shown:
        assert dict(zip(frame['symbol'], frame['%'])) == {'AUDIT': 25.0, 'OTHER': 10.0}
        assert dict(zip(frame['symbol'], frame['position'])) == {'AUDIT': 100.0, 'OTHER': -40.0}
    as_json = next(json.loads(line) for line in printed.splitlines() if line.startswith('{"data"'))
    assert {row['symbol']: row['%'] for row in as_json['data']} == {'AUDIT': 25.0, 'OTHER': 10.0}
    assert floor.sent() == [MKT('OTHER', 'BUY', 40)]


def test_the_view_of_a_short_option_changed_too_and_its_close_did_not(tmp_path, monkeypatch, capsys):
    """Disclosed with the repair: the figure of a contract with a multiplier is no return on
    either side, and the sign of a SHORT option row is turned like any other (-98.75 before,
    +98.75 now, for a call written at 2.00 and marked 2.50). The close is the same BUY 2."""
    floor, *_ = _run('view: a short option position, closed by conId', tmp_path, monkeypatch)
    capsys.readouterr()

    assert len(floor.shown) == 4
    for frame in floor.shown:
        assert list(frame['position']) == [-2.0] and list(frame['%']) == [98.75]
    assert floor.sent() == [MKT('AUDIT', 'BUY', 2)]
