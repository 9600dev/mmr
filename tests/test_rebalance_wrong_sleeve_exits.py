"""A WRONG_SLEEVE refusal withholds a plan; it never stands between a sleeve and an exit.

``plan`` / ``propose --sleeve NAME`` refuse a file in NAME's directory that names another sleeve
(BUG-60; ``tests/test_rebalance_command_line.py`` has the command line's side of it). What that
refusal can cost is stated here end to end, because "it is only the rebalancer" is an argument and
this system's first rule is that an exit is never refusable:

* the refused run reads and writes NOTHING - the proposal store, the position groups and the
  ``sleeve_fills`` journal are as they were, no RPC is made, and nothing is sent to or cancelled at
  the broker: a protective stop that is working stays working;
* the sleeve's own SELL proposals, created before the stray file arrived, are still approved by
  hand afterwards and REACH THE BROKER as the orders that go out without any refusal: same
  instrument, side, size, order type and time in force;
* the sleeve the stray file DOES name loses nothing either: given by path, the file still
  proposes that sleeve's SELLs, and they go out;
* and none of this can reach an order that is not a sleeve proposal, because nothing that places,
  cancels or approves an order imports the rebalancer at all.

Everything that decides is the production code: the rebalancer's command line and ``SdkGateway``,
``MMR.propose`` and ``MMR.approve``, the ``ProposalStore``, ``PositionGroupStore`` and
``SleeveFillsStore`` on the server's own DuckDB file, and behind the RPC seam the real
``TraderServiceApi``, ``Trader``, placement chokepoint, reduction coordination and intent journal
(``tests/staged_broker.py``). Replaced: IB's book and prices at the rebalancer's ports, the
catalogue lookup, and the far side of the IB adapter, which records every order and every cancel.

The same scenarios - and exits through the real order stack by every door (a plain and a partial
close, a cover, an exit beside a working stop, the reduction half of a flip, an option, protective
orders, an executor close) - were run against the tree before the fix and the tree after it and
compared order by order: identical, except the refused runs themselves.
"""
from __future__ import annotations

import ast
import asyncio
import contextlib
import datetime as dt
import io
import json
import os
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest

from approve_pipeline_fakes import Instrument, RecordingRpc, make_sdk
from rebalance_fakes import AS_OF, history_database, make_doc
from staged_broker import audit, staged_stack
from test_rebalance_integration import GatewayWithFakedIB
from trader.data.position_groups import PositionGroupStore
from trader.data.proposal_store import ProposalStore
from trader.rebalance.__main__ import main
from trader.rebalance.fills import SleeveFillsStore
from trader.rebalance.plan import PositionLimits
from trader.rebalance.ports import Fill

REPO = Path(__file__).resolve().parents[1]
TODAY = ['--today', '2026-09-29']
# The two instruments the order stack's broker holds (tests/staged_broker.py), as the catalogue lists them.
AUDIT = Instrument('AUDIT', 100)
OTHER = Instrument('OTHER', 200)
PRICES = {'AUDIT': 10.0, 'OTHER': 20.0}


class World:
    """Sleeve `x` holds 100 AUDIT and 40 OTHER: journaled, and at the broker."""

    def __init__(self, tmp_path):
        self.stack = staged_stack(tmp_path, held=100, other_held=40)
        self.broker = self.stack.broker
        self.duckdb_path = self.stack.trader.duckdb_path          # one file, as in production
        self.rpc = RecordingRpc(catalogue=(AUDIT, OTHER))
        # `mmr approve` -> the RPC -> the real handler, Trader and chokepoint
        self.rpc.place = lambda **request: asyncio.run(self.stack.api.place_expressive_order(**request))
        # The split history the adapter reads (corporate_splits): a history database that records no split.
        self.sdk = make_sdk(self.duckdb_path, self.rpc,
                            history_duckdb_path=history_database(tmp_path / 'history.duckdb'))
        self.gateway = GatewayWithFakedIB(self.sdk, positions={'AUDIT': 100.0, 'OTHER': 40.0}, prices=PRICES)
        self.targets = tmp_path / 'targets'
        bought = [Fill(sleeve='x', ticker=ticker, trade_date=dt.date(2026, 9, 1), quantity=quantity, price=10.0,
                       commission=None, exec_id=f'seed.{ticker}', order_id=str(900 + index), proposal_id=90 + index,
                       recorded_at=dt.datetime(2026, 9, 1, 20, 0, tzinfo=dt.timezone.utc))
                  for index, (ticker, quantity) in enumerate((('AUDIT', 100.0), ('OTHER', 40.0)))]
        assert SleeveFillsStore(self.duckdb_path).record(bought) == 2

    def close(self) -> None:
        self.stack.close()

    def file(self, under: str, says: str, as_of: str = AS_OF, **over) -> Path:
        """``<targets>/<under>/<as_of>.json`` whose own ``sleeve`` is ``says``."""
        folder = self.targets / under
        folder.mkdir(parents=True, exist_ok=True)
        path = folder / f'{as_of}.json'
        path.write_text(json.dumps(make_doc(sleeve=says, as_of=as_of, prices_as_of=as_of, **over)), encoding='utf-8')
        return path

    def run(self, *argv: str) -> tuple[int, str, str, int]:
        """(exit code, stdout, stderr, how often a gateway was asked for)."""
        built: list = []
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stderr(err):
            code = main(list(argv), gateway_factory=lambda: built.append(1) or self.gateway,
                        limits=PositionLimits(), out=out)
        return code, out.getvalue(), err.getvalue(), len(built)

    def by_name(self, command: str, sleeve: str, *flags: str):
        return self.run(command, '--sleeve', sleeve, '--targets-dir', str(self.targets), *TODAY, *flags)

    # -- what is stored ------------------------------------------------------------------------
    def proposals(self) -> list[tuple]:
        return sorted((p.id, p.symbol, p.action, p.quantity, p.status, p.group, p.source, tuple(p.order_ids or ()))
                      for p in ProposalStore(self.duckdb_path).query(status=None, limit=1000))

    def stored(self) -> dict:
        """Everything a run of the rebalancer can write, read back from the file."""
        groups = PositionGroupStore(self.duckdb_path)
        connection = duckdb.connect(self.duckdb_path, read_only=True)
        try:
            journal = sorted(connection.execute('SELECT sleeve, ticker, quantity, exec_id FROM sleeve_fills').fetchall())
        finally:
            connection.close()
        return {'proposals': self.proposals(), 'journal': journal,
                'groups': {name: sorted(groups.get_members(name)) for name in ('sleeve_x', 'sleeve_y', 'sleeve_z')
                           if groups.get_group(name) is not None}}

    # -- the operator's hand, and what the broker was sent ----------------------------------------
    def approve(self, *proposal_ids: int) -> None:
        for proposal_id in proposal_ids:
            reply = self.sdk.approve(proposal_id)
            assert reply.is_success(), reply.error

    def protect(self, quantity: float, stop: float) -> int:
        """`mmr protect`: a GTC stop on the AUDIT position; its broker order id."""
        placed = asyncio.run(self.stack.api.place_standalone_order(audit(), 'SELL', quantity, 'STP', aux_price=stop))
        assert placed.is_success(), placed.error
        return placed.obj.order.orderId

    def sent(self) -> list[tuple]:
        """(conId, side, size, type, stop price, time in force, outside regular hours, owner) of every
        order that crossed the IB adapter, in the order it was sent."""
        return [(s.con_id, s.action, s.quantity, s.order_type, s.aux_price, s.tif, s.outside_rth, s.owner)
                for s in self.broker.sent]

    def working(self) -> list[tuple]:
        return sorted((s.con_id, s.action, s.quantity, s.order_type) for s in self.broker.working())


@pytest.fixture
def world(tmp_path):
    built = World(tmp_path)
    try:
        yield built
    finally:
        built.close()


# Sleeve x's decision: OTHER leaves, AUDIT goes from 100 shares to 50 (0.05 of $10,000 at $10).
X_DECIDES = {'weights': {'AUDIT': 0.05}}
X_SELLS = [('OTHER', 'SELL', 40.0, 'sleeve_x'), ('AUDIT', 'SELL', 50.0, 'sleeve_x')]
X_ORDERS = [(OTHER.con_id, 'SELL', 40.0, 'MKT', None, 'DAY', False, 'proposal'),
            (AUDIT.con_id, 'SELL', 50.0, 'MKT', None, 'DAY', False, 'proposal')]


def _waiting(world) -> list[tuple]:
    """(symbol, side, size, group) of the proposals still waiting for the operator."""
    return [(row[1], row[2], row[3], row[5]) for row in world.proposals() if row[4] == 'PENDING']


def _x_has_sells_waiting(world) -> None:
    """Sleeve x's decision of 2026-09-25, proposed and not yet approved."""
    world.file('x', 'x', as_of='2026-09-25', **X_DECIDES)
    code, _, err, _ = world.by_name('propose', 'x')
    assert (code, err) == (0, '') and _waiting(world) == X_SELLS
    assert [row[0] for row in world.proposals()] == [1, 2]


# ---------------------------------------------------------------------------
# 1. The refused run changes nothing, and the sleeve's exits go out after it
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('command', ['plan', 'propose'])
def test_a_refused_run_reads_writes_sends_and_cancels_nothing(world, command):
    _x_has_sells_waiting(world)
    stop = world.protect(50, 8.25)                                # the operator's stop on what will remain
    stray = world.file('x', 'y', weights={'OTHER': 0.5})          # a NEWER file under x that names sleeve y
    stored, calls, sent = world.stored(), list(world.rpc.calls), world.sent()

    code, out, err, built = world.by_name(command, 'x')

    assert (code, out, built) == (1, '', 0)
    assert err == f"refused (WRONG_SLEEVE): {stray} is for sleeve 'y', not 'x'\n"
    assert world.stored() == stored and _waiting(world) == X_SELLS      # proposals, groups, journal: as they were
    assert stored['groups'] == {'sleeve_x': ['AUDIT', 'OTHER']}
    assert world.rpc.calls == calls                                     # nothing was asked of trader_service
    assert world.sent() == sent == [(AUDIT.con_id, 'SELL', 50.0, 'STP', 8.25, 'GTC', True, '')]
    assert world.broker.cancels == [] and world.broker.status(stop) == 'Submitted'


def test_the_sleeves_sells_are_approved_after_the_refusal_and_reach_the_broker_unchanged(world):
    """R7 for this fix: in the very state it refuses, the sleeve's exits still go out."""
    _x_has_sells_waiting(world)
    world.file('x', 'y', weights={'OTHER': 0.5})
    assert world.by_name('propose', 'x')[0] == 1                  # refused: WRONG_SLEEVE (the test above)

    world.approve(1, 2)

    assert world.sent() == X_ORDERS and world.broker.cancels == []
    assert world.working() == [(AUDIT.con_id, 'SELL', 50.0, 'MKT'), (OTHER.con_id, 'SELL', 40.0, 'MKT')]
    assert [(row[4], row[7]) for row in world.proposals()] == [('EXECUTED', (1,)), ('EXECUTED', (2,))]


def test_those_are_the_orders_sent_when_no_stray_file_and_no_refusal_were_ever_there(world):
    """The control for the test above: the same sleeve, no stray file, no refused run."""
    _x_has_sells_waiting(world)
    world.approve(1, 2)
    assert world.sent() == X_ORDERS and world.broker.cancels == []


def test_the_sleeve_proposes_its_sells_again_once_its_own_file_is_the_newest(world):
    """The refusal is about the FILE, not a state the sleeve is left in: nothing has to be released."""
    world.file('x', 'y', as_of='2026-09-25', weights={'OTHER': 0.5})
    assert world.by_name('propose', 'x')[0] == 1 and world.proposals() == []
    world.file('x', 'x', **X_DECIDES)                             # the sleeve's own decision, newer
    code, _, err, built = world.by_name('propose', 'x')
    assert (code, err, built) == (0, '', 1) and _waiting(world) == X_SELLS
    world.approve(1, 2)
    assert world.sent() == X_ORDERS


# ---------------------------------------------------------------------------
# 2. The sleeve the stray file names loses nothing: by path its SELLs are proposed, and go out
# ---------------------------------------------------------------------------

def test_the_stray_file_given_by_path_still_sells_for_the_sleeve_it_names(world):
    """Sleeve x's holdings, a file that says `x` and sells them, filed under `z`: `--sleeve z` refuses
    it, and the path proposes x's SELLs - which then reach the broker."""
    stray = world.file('z', 'x', **X_DECIDES)
    code, out, err, built = world.by_name('propose', 'z')
    assert (code, out, built) == (1, '', 0) and err == f"refused (WRONG_SLEEVE): {stray} is for sleeve 'x', not 'z'\n"
    assert world.proposals() == []

    code, _, err, built = world.run('propose', str(stray), *TODAY)

    assert (code, err, built) == (0, '', 1) and _waiting(world) == X_SELLS
    assert {row[6] for row in world.proposals()} == {f'rebalance:x:{AS_OF}'}
    world.approve(1, 2)
    assert world.sent() == X_ORDERS


@pytest.mark.parametrize('by', ['name', 'path'])
def test_a_sleeves_own_file_sells_the_same_by_name_and_by_path(world, by):
    own = world.file('x', 'x', **X_DECIDES)
    code, _, err, _ = world.by_name('propose', 'x') if by == 'name' else world.run('propose', str(own), *TODAY)
    assert (code, err) == (0, '') and _waiting(world) == X_SELLS
    world.approve(1, 2)
    assert world.sent() == X_ORDERS


# ---------------------------------------------------------------------------
# 3. Nothing that places, cancels or approves an order imports the rebalancer
# ---------------------------------------------------------------------------
#
# tests/test_rebalance_static.py and tests/test_rebalance_allowlist.py show that the rebalancer cannot
# reach an order. This is the other direction, and it is why a refusal added to its command line
# cannot refuse, delay or resize one: the order path does not load it.

ORDER_PATH = ['trader/trading', 'trader/messaging', 'trader/strategy', 'trader/listeners', 'trader/sdk.py',
              'trader/trader_service.py', 'trader/strategy_service.py']


def _imports(path: Path) -> set[str]:
    found: set[str] = set()
    for node in ast.walk(ast.parse(path.read_bytes(), filename=str(path))):
        if isinstance(node, ast.Import):
            found |= {alias.name for alias in node.names}
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ''
            found |= {module} | {f'{module}.{alias.name}' for alias in node.names}
    return found


def _of_the_rebalancer(name: str) -> bool:
    return name == 'trader.rebalance' or name.startswith('trader.rebalance.')


def test_no_module_of_the_order_path_imports_the_rebalancer_at_any_level():
    files = [path for root in ORDER_PATH for path in
             ([REPO / root] if root.endswith('.py') else sorted((REPO / root).rglob('*.py')))]
    assert len(files) > 40 and all(path.is_file() for path in files)
    found = {str(path.relative_to(REPO)): sorted(filter(_of_the_rebalancer, _imports(path))) for path in files}
    assert {name: imports for name, imports in found.items() if imports} == {}
    # the rule can fail: the rebalancer's own command line is full of such imports
    assert any(map(_of_the_rebalancer, _imports(REPO / 'trader' / 'rebalance' / '__main__.py')))


def test_a_process_that_imports_the_order_path_and_the_cli_has_not_loaded_the_rebalancer():
    """What runs: trader_service's runtime and RPC handlers, the chokepoint, the executor, the strategy
    runtime, the SDK and `mmr` itself - in a fresh interpreter, as each service starts."""
    code = ('import json, sys\n'
            'import trader.trading.trading_runtime, trader.trading.executioner\n'
            'import trader.messaging.trader_service_api, trader.messaging.strategy_service_api\n'
            'import trader.strategy.auto_executor, trader.strategy.strategy_runtime\n'
            'import trader.sdk, trader.mmr_cli\n'
            'print(json.dumps(sorted(name for name in sys.modules if "rebalance" in name or "sleeve" in name)))\n')
    done = subprocess.run([sys.executable, '-c', code], capture_output=True, text=True, timeout=300,
                          env=dict(os.environ), cwd=str(REPO))
    assert done.returncode == 0, done.stderr
    assert json.loads(done.stdout.strip().splitlines()[-1]) == []
