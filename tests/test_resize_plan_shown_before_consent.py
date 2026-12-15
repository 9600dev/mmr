"""`resize-positions`: the plan shown before consent is what will happen, and a bound that is
not a positive amount is refused (fix unit C73: BUG-275, BUG-277, BUG-295).

BUG-275. For a position with a working order on the side the trim would trade, the consent
screen listed a trim and, under "Associated orders to adjust", the stop being resized with it
(`STP SELL 100 -> STP SELL 50`). Neither happens: the server leaves such a position untouched
('DEFERRED ... No orders changed'), and said so only after the operator had answered yes. The
same on a grow plan (`--min-bound`): every row was listed as a BUY and the server defers each
one by rule. The plan now says, per row, that the row will be deferred and why; the block of
promised stop adjustments is a list of the working orders that keep a position from being
resized; the --json plan carries the same per row. WHAT IS SENT DOES NOT CHANGE: every row is
still handed to the server, which decides against the broker as before.

BUG-277. `--max-bound -1` was accepted: the scale factor went negative, every target rounded
to zero, and the plan - once confirmed - trimmed every unprotected position to nothing. A
negative bound, and one that is not a number, is refused by the command line and by the SDK's
plan functions before the portfolio is read. A bound of 0 keeps its meaning.

BUG-295 (this handler's part). The plan's total can include rows the broker does not confirm:
a remembered row of a position sold while MMR was not listening, another account's row
(tests/test_stale_portfolio_row_at_the_broker.py, family 3). Each such row is marked, and one
line says so before the command asks for confirmation. The plan and the orders it sends are
unchanged: whether such rows should count toward the total is the owner's (decision 166).

WHAT IS REAL: the stack of tests/test_stale_portfolio_row_at_the_broker.py - the CLI parser and
dispatcher, ``MMR``, every RPC call bound against ``TraderServiceApi``, the RPC handlers, the
real ``Trader`` over ib_async's ``IB``; an order is what its ``PlaceOrderRequest`` frame says.
"""
import asyncio
import contextlib
import io
import json
import math
import re

import pytest

import command_harness
from command_harness import a_wide_screen
from ib_boundary_harness import close_trader
from test_open_order_count_and_exits import _traffic
from test_stale_portfolio_row_at_the_broker import (
    AIG, AUDIT, LISTINGS, ME, OUR_AUDIT, STALE_AIG, THEIR_XOM, THEM, XOM, _LoopRpc, _sdk, _sent, _Service,
    _the_world,
)
from trader.sdk import MMR, compute_resize_deltas

OUR_XOM = (ME, XOM, '50', 50.0)                     # a second holding: 50 XOM at 50 = 2,500

_ANSI = re.compile(r'\x1b\[[0-9;?]*[A-Za-z]')


def _run(mmr, argv: str, *, json_mode: bool):
    """``(what was printed, exit status)`` of one command through the production parser and
    dispatcher. Module state the dispatcher writes is put back afterwards."""
    cli = command_harness._the_cli()
    if command_harness._PARSER is None:
        command_harness._PARSER = cli.build_parser()
    saved = (cli._json_mode, cli._exit_code, cli._interactive)
    cli._interactive = False
    cli._exit_code = 0
    printed = io.StringIO()
    try:
        args = command_harness._PARSER.parse_args((['--json'] if json_mode else []) + argv.split())
        with contextlib.redirect_stdout(printed), a_wide_screen():
            cli.dispatch(mmr, args)
        return _ANSI.sub('', printed.getvalue()), cli._exit_code
    finally:
        cli._json_mode, cli._exit_code, cli._interactive = saved


class _Stage:
    """The world of one test: what the commands printed and what reached the broker."""

    def __init__(self, trader, ib, gateway, rpc, mmr):
        self.trader, self.ib, self.gateway, self.rpc, self.mmr = trader, ib, gateway, rpc, mmr
        self._start = len(gateway.sent)

    async def run(self, argv: str, *, json_mode: bool = True):
        out, status = await asyncio.to_thread(_run, self.mmr, argv, json_mode=json_mode)
        for _ in range(3):
            await asyncio.sleep(0)                          # let the gateway answer what was just sent
        if json_mode:
            documents = [line for line in out.splitlines() if line.startswith('{')]
            return (json.loads(documents[-1]) if documents else None), status
        return out, status

    def mark(self):
        self._start = len(self.gateway.sent)

    def sent(self) -> list:
        return _sent(self.trader, _traffic(self.gateway, self._start))

    def asked(self, method: str) -> list:
        return [call for call in self.rpc.calls if call.method == method]

    def working(self) -> list:
        return sorted((trade.contract.symbol, trade.order.orderType, trade.order.action,
                       float(trade.order.totalQuantity), trade.orderStatus.status)
                      for trade in self.ib.openTrades())


@contextlib.asynccontextmanager
async def _stage(directory, *, held=100, cache=(OUR_AUDIT,), also_held=()):
    """``held`` AUDIT at 10 at the broker; ``also_held``: more positions the broker reports,
    as cache rows ``(account, contract, size, price)``."""
    trader, api, ib, gateway = await _the_world(directory, held=held, cache=list(cache) + list(also_held))
    try:
        for account, contract, size, price in also_held:
            gateway.position_rows.append((account, contract, size, price))
            gateway.position(account, contract, size)
        rpc = _LoopRpc(_Service(api, trader, LISTINGS, ()), asyncio.get_running_loop())
        yield _Stage(trader, ib, gateway, rpc, _sdk(rpc, directory))
    finally:
        close_trader(trader)


def _row(document, symbol):
    return next(adj for adj in document['adjustments'] if adj['symbol'] == symbol)


def _table_line(text, symbol):
    return next(line for line in text.splitlines() if re.search(rf'[│┃|]\s*{symbol}\s*[│┃|]', line))


HALVE = 'resize-positions --max-bound 1750'         # 1,000 AUDIT + 2,500 XOM = 3,500 -> 1,750: x 0.5


# --------------------------------------------------------------------------
# BUG-277: a bound that is negative, or not a number, is refused before any read
# --------------------------------------------------------------------------

class TestABoundThatIsNotAnAmountIsRefused:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('flag', ['--max-bound', '--min-bound'])
    @pytest.mark.parametrize('json_mode', [True, False])
    async def test_a_negative_bound_is_refused_before_the_portfolio_is_read(self, tmp_path, flag, json_mode):
        """Before: `--max-bound -1 --yes` sold both positions to nothing (SELL 100 AUDIT, SELL 50
        XOM); `--min-bound -1` planned nothing and said the book was within its bounds."""
        async with _stage(tmp_path, also_held=[OUR_XOM]) as stage:
            answer, status = await stage.run(f'resize-positions {flag} -1 --yes', json_mode=json_mode)
            assert status == 1
            said = answer['message'] if json_mode else answer
            assert flag in said and '-1' in said
            if json_mode:
                assert answer['success'] is False and 'adjustments' not in answer
            assert [call.method for call in stage.rpc.calls
                    if call.method in ('get_portfolio_summary', 'get_positions', 'get_trades', 'resize_position')] == []
            assert stage.sent() == []

    @pytest.mark.asyncio
    async def test_a_bound_that_is_not_a_number_is_refused(self, tmp_path):
        async with _stage(tmp_path) as stage:
            answer, status = await stage.run('resize-positions --max-bound nan --yes')
            assert status == 1 and answer['success'] is False and '--max-bound' in answer['message']
            assert stage.asked('get_portfolio_summary') == [] and stage.sent() == []

    @pytest.mark.asyncio
    async def test_a_bound_of_zero_keeps_its_meaning(self, tmp_path):
        """`--max-bound 0` trims every unprotected position to nothing, as it did."""
        async with _stage(tmp_path, also_held=[OUR_XOM]) as stage:
            document, status = await stage.run('resize-positions --max-bound 0 --yes')
            assert status == 0 and document['success'] is True
            assert sorted(stage.sent()) == ['MKT SELL 100 AUDIT DAY [exit]', 'MKT SELL 50 XOM DAY [exit]']

    @pytest.mark.asyncio
    async def test_the_sdks_plan_function_raises_before_it_reads(self, tmp_path):
        async with _stage(tmp_path, also_held=[OUR_XOM]) as stage:
            for bounds in (dict(max_bound=-1.0), dict(min_bound=-1.0), dict(max_bound=float('nan')),
                           dict(max_bound=float('-inf')), dict(max_bound='900')):
                with pytest.raises(ValueError, match='bound'):
                    await asyncio.to_thread(lambda: stage.mmr.compute_resize_plan(**bounds))
            assert stage.rpc.calls == []
            # ... and a bound that IS an amount plans as it did: no bound at all (the spec's own
            # way of asking for the total), 0, and a positive one.
            plan = await asyncio.to_thread(lambda: stage.mmr.compute_resize_plan(max_bound=float('inf')))
            assert plan['current_total'] == 3500.0 and plan['adjustments'] == []
            plan = await asyncio.to_thread(lambda: stage.mmr.compute_resize_plan(max_bound=0))
            assert sorted((adj['symbol'], adj['target_qty']) for adj in plan['adjustments']) == [('AUDIT', 0), ('XOM', 0)]
            plan = await asyncio.to_thread(lambda: stage.mmr.compute_resize_plan(max_bound=1750.0))
            assert sorted((adj['symbol'], adj['target_qty']) for adj in plan['adjustments']) == [('AUDIT', 50), ('XOM', 25)]

    POSITIONS = [{'symbol': 'A', 'conId': 1, 'position': 100.0, 'mktPrice': 10.0, 'marketValue': 1000.0}]

    @pytest.mark.parametrize('bounds', [(-1, None), (None, -1), (-0.5, None), (float('nan'), None),
                                        (None, float('nan')), (float('-inf'), None), ('900', None), (None, [900])])
    def test_the_pure_plan_function_raises(self, bounds):
        with pytest.raises(ValueError, match='bound'):
            compute_resize_deltas(self.POSITIONS, *bounds)

    def test_the_pure_plan_function_for_bounds_that_are_amounts(self):
        """Unchanged: 0, a positive bound, no bound, an infinite maximum, a whole number."""
        assert compute_resize_deltas(self.POSITIONS, None, None) == (1.0, [])
        assert compute_resize_deltas(self.POSITIONS, float('inf'), None) == (1.0, [])
        factor, (row,) = compute_resize_deltas(self.POSITIONS, 0, None)
        assert factor == 0.0 and (row['action'], row['target_qty'], row['delta_qty']) == ('SELL', 0, -100.0)
        factor, (row,) = compute_resize_deltas(self.POSITIONS, 900.0, None)
        assert math.isclose(factor, 0.9) and (row['action'], row['target_qty']) == ('SELL', 90)
        factor, (row,) = compute_resize_deltas(self.POSITIONS, None, 2000)
        assert factor == 2.0 and (row['action'], row['target_qty']) == ('BUY', 200)
