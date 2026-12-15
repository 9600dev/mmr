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
    AIG, AUDIT, LISTINGS, ME, OUR_AUDIT, STALE_AIG, THEIR_AUDIT, THEIR_XOM, THEM, XOM, _LoopRpc, _sdk, _sent,
    _Service, _the_world,
)
from trader.sdk import compute_resize_deltas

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
        self._start = self._origin = len(gateway.sent)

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

    def the_gateway_lists_its_working_orders(self):
        """IB answers a client's open-orders request with the orders of that client it has
        working - the read the server's resize decides "no working exit" from. The harness's
        gateway answers with ``open_order_rows`` alone, so the orders working now are put there
        (without this the server's read misses a working stop and the trim cancels it: the
        state of BUG-276, tests/test_resize_names_the_exits_its_trim_cancelled.py)."""
        for trade in self.ib.openTrades():
            request = [r for r in self.gateway.place_requests() if r.orderId == trade.order.orderId][-1]
            self.gateway.open_order_rows.append((request, trade.orderStatus.status, trade.orderStatus.permId, None))
        self.mark()

    def sent(self) -> list:
        return _sent(self.trader, _traffic(self.gateway, self._start))

    def sent_from_the_start(self) -> list:
        return _sent(self.trader, _traffic(self.gateway, self._origin))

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
# BUG-275: a row the server will defer is shown as deferred, before consent
# --------------------------------------------------------------------------

class TestAProtectedPositionIsShownAsDeferred:
    """100 AUDIT under a working stop for 100, and 50 XOM with no working order."""

    @pytest.mark.asyncio
    async def test_the_json_plan_marks_the_protected_row_and_not_the_other(self, tmp_path):
        async with _stage(tmp_path, also_held=[OUR_XOM]) as stage:
            placed, _ = await stage.run('protect AUDIT --stop 8')
            assert placed['success'] is True
            (stop,) = [trade.order.orderId for trade in stage.ib.openTrades()]
            document, status = await stage.run(HALVE + ' --dry-run')
            assert status == 0 and document['dry_run'] is True and document['executed'] is False
            audit, xom = _row(document, 'AUDIT'), _row(document, 'XOM')
            assert (audit['action'], audit['target_qty'], audit['will_defer']) == ('SELL', 50, True)
            assert audit['blocking_order_ids'] == [stop]
            assert f'order #{stop} protects this position; nothing will change' in audit['defer_reason']
            assert (xom['action'], xom['target_qty'], xom['will_defer']) == ('SELL', 25, False)
            assert xom['blocking_order_ids'] == [] and xom['defer_reason'] == ''
            assert stage.sent()[1:] == []                   # a dry run sends nothing (the stop is [0])

    @pytest.mark.asyncio
    async def test_the_screen_shows_it_deferred_with_the_order_id_and_promises_no_stop_change(self, tmp_path):
        async with _stage(tmp_path, also_held=[OUR_XOM]) as stage:
            await stage.run('protect AUDIT --stop 8')
            (stop,) = [trade.order.orderId for trade in stage.ib.openTrades()]
            text, status = await stage.run(HALVE + ' --dry-run', json_mode=False)
            assert status == 0 and 'Dry run' in text
            audit, xom = _table_line(text, 'AUDIT'), _table_line(text, 'XOM')
            assert f'will be DEFERRED - order #{stop} protects this position; nothing will change' in audit
            assert 'SELL' not in audit                      # ... in place of a trim
            assert 'SELL' in xom and 'DEFERRED' not in xom
            # No "old -> new" line for the stop: nothing resizes it.
            assert 'Associated orders to adjust' not in text
            assert not [line for line in text.splitlines() if re.search(r'STP SELL 100\b.*→', line)]
            # The working order that keeps the position as it is is named, with what to do.
            assert 'cancel / protect / close' in text
            assert [line for line in text.splitlines() if f'#{stop}' in line and 'STP SELL 100' in line]
            # ... and, under the table, how many rows will be left alone and what that means
            # for the total the heading promises.
            assert ('1 of 2 position(s) will be left as they are: the total will not reach $1,750.'
                    in ' '.join(text.split()))

    @pytest.mark.asyncio
    async def test_a_plan_with_no_deferred_row_does_not_say_the_total_will_be_missed(self, tmp_path):
        """The control of the sentence above: both rows are plain trims."""
        async with _stage(tmp_path, also_held=[OUR_XOM]) as stage:
            text, status = await stage.run(HALVE + ' --dry-run', json_mode=False)
            assert status == 0 and 'SELL' in _table_line(text, 'AUDIT') and 'SELL' in _table_line(text, 'XOM')
            assert 'will be left as they are' not in text and 'DEFERRED' not in text

    @pytest.mark.asyncio
    async def test_executing_the_plan_sends_exactly_what_it_sent_before(self, tmp_path):
        """Every row is still handed to the server, the deferred one included: the server decides
        against the broker as before, and the stop is as it was."""
        async with _stage(tmp_path, also_held=[OUR_XOM]) as stage:
            await stage.run('protect AUDIT --stop 8')
            stage.the_gateway_lists_its_working_orders()
            document, status = await stage.run(HALVE + ' --yes')
            assert sorted((call.arguments['contract'].symbol, call.arguments['target_quantity'])
                          for call in stage.asked('resize_position')) == [('AUDIT', 50), ('XOM', 25)]
            assert stage.sent() == ['MKT SELL 25 XOM DAY [exit]']
            assert ('AUDIT', 'STP', 'SELL', 100.0, 'Submitted') in stage.working()
            assert status == 1 and document['executed'] is True
            (failure,) = document['results']['failures']
            assert failure.startswith('AUDIT: DEFERRED: 1 working SELL order(s) protect this position')

    @pytest.mark.asyncio
    async def test_a_plain_resting_sell_limit_defers_the_row_too(self, tmp_path):
        """The server's rule is any working order on the trim's side, not only a stop."""
        async with _stage(tmp_path, also_held=[OUR_XOM]) as stage:
            placed, _ = await stage.run('sell AUDIT --limit 12 --quantity 100')
            assert placed['success'] is True
            (limit,) = [trade.order.orderId for trade in stage.ib.openTrades()]
            stage.the_gateway_lists_its_working_orders()
            document, _ = await stage.run(HALVE + ' --dry-run')
            audit = _row(document, 'AUDIT')
            assert audit['will_defer'] is True and audit['blocking_order_ids'] == [limit]
            text, _ = await stage.run(HALVE + ' --dry-run', json_mode=False)
            assert f'will be DEFERRED - order #{limit} protects this position' in _table_line(text, 'AUDIT')
            executed, _ = await stage.run(HALVE + ' --yes')
            assert stage.sent() == ['MKT SELL 25 XOM DAY [exit]']
            assert executed['results']['failures'][0].startswith('AUDIT: DEFERRED:')

    @pytest.mark.asyncio
    async def test_an_order_on_the_other_side_defers_nothing(self, tmp_path):
        """A resting BUY beside a long is not on the side a trim trades: the server trims, and
        the plan must not say "nothing will change" for an order that goes out."""
        async with _stage(tmp_path, also_held=[OUR_XOM]) as stage:
            trade = stage.ib.placeOrder(AUDIT, _limit('BUY', 5, 9.0, stage.trader.ib_account))
            stage.gateway.accept(trade.order.orderId, 'Submitted')
            await asyncio.sleep(0)
            stage.mark()
            document, _ = await stage.run(HALVE + ' --dry-run')
            audit = _row(document, 'AUDIT')
            assert audit['will_defer'] is False and audit['blocking_order_ids'] == []
            await stage.run(HALVE + ' --yes')
            assert sorted(stage.sent()) == ['MKT SELL 25 XOM DAY [exit]', 'MKT SELL 50 AUDIT DAY [exit]']

    @pytest.mark.asyncio
    async def test_another_accounts_order_and_a_cancelled_one_defer_nothing(self, tmp_path):
        """The server counts the working orders of ITS account. A SELL of another account of the
        login in the same instrument, and a stop that has been cancelled, leave the row a trim."""
        async with _stage(tmp_path, also_held=[OUR_XOM]) as stage:
            stage.gateway.foreign_order(900, AUDIT, action='SELL', quantity=100, order_type='STP', stop=8.0,
                                        account=THEM, client_id=3)
            await stage.run('protect XOM --stop 40')
            (stop,) = [trade.order.orderId for trade in stage.ib.openTrades() if trade.contract.conId == XOM.conId]
            cancelled, _ = await stage.run(f'cancel {stop}')
            assert cancelled['success'] is True
            await asyncio.sleep(0)
            stage.mark()
            document, _ = await stage.run(HALVE + ' --dry-run')
            assert [(adj['symbol'], adj['will_defer'], adj['blocking_order_ids'])
                    for adj in sorted(document['adjustments'], key=lambda adj: adj['symbol'])] == [
                ('AUDIT', False, []), ('XOM', False, [])]
            await stage.run(HALVE + ' --yes')
            assert sorted(stage.sent()) == ['MKT SELL 25 XOM DAY [exit]', 'MKT SELL 50 AUDIT DAY [exit]']


def _limit(action, quantity, price, account):
    from trader.common.ib_compat import new_limit_order
    return new_limit_order(action, quantity, price, account=account, tif='GTC')


class TestAGrowPlanIsShownAsDeferred:
    GROW = 'resize-positions --min-bound 7000'      # 3,500 -> 7,000: x 2

    @pytest.mark.asyncio
    async def test_every_row_is_marked_with_the_reason_and_executing_it_sends_nothing(self, tmp_path):
        async with _stage(tmp_path, also_held=[OUR_XOM]) as stage:
            document, status = await stage.run(self.GROW + ' --dry-run')
            assert status == 0
            assert sorted((adj['symbol'], adj['action'], adj['target_qty'], adj['will_defer'])
                          for adj in document['adjustments']) == [('AUDIT', 'BUY', 200, True), ('XOM', 'BUY', 100, True)]
            for adj in document['adjustments']:
                assert 'a grow is an opening' in adj['defer_reason'] and adj['blocking_order_ids'] == []
            text, _ = await stage.run(self.GROW + ' --dry-run', json_mode=False)
            for symbol in ('AUDIT', 'XOM'):
                line = _table_line(text, symbol)
                assert 'will be DEFERRED - a grow is an opening' in line and 'BUY' not in line
            # Every row: the screen says, before it asks, that this plan reaches nothing.
            assert ('2 of 2 position(s) will be left as they are: the total will not reach $7,000.'
                    in ' '.join(text.split()))
            executed, status = await stage.run(self.GROW + ' --yes')
            assert stage.sent() == []                       # as before: the server defers a grow by rule
            assert status == 1 and len(executed['results']['failures']) == 2
            assert all('use a reviewed proposal to grow' in line for line in executed['results']['failures'])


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
            # The command's own refusal, under the command's name - not the SDK's ValueError as
            # the dispatcher's handler words it ('Error: --max-bound must be ...').
            assert ' '.join(said.split()).startswith(f'resize-positions: {flag} must be an amount of zero or more')
            assert 'Error:' not in said
            if json_mode:
                assert answer['success'] is False and 'adjustments' not in answer
            assert [call.method for call in stage.rpc.calls
                    if call.method in ('get_portfolio_summary', 'get_positions', 'get_trades', 'resize_position')] == []
            assert stage.sent() == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize('json_mode', [True, False])
    async def test_a_negative_bound_beside_a_good_one_is_what_the_answer_names(self, tmp_path, json_mode):
        """`--max-bound -1 --min-bound 5`: the minimum IS greater than the maximum, and that is not
        what is wrong with the command. The bound that is not an amount is refused first, by name;
        the answer about the order of the two bounds is for two bounds that are amounts."""
        async with _stage(tmp_path, also_held=[OUR_XOM]) as stage:
            def reads():
                return [call.method for call in stage.rpc.calls if call.method in (
                    'get_portfolio_summary', 'get_positions', 'get_trades', 'resize_position')]
            answer, status = await stage.run('resize-positions --max-bound -1 --min-bound 5 --yes', json_mode=json_mode)
            assert status == 1
            said = ' '.join((answer['message'] if json_mode else answer).split())
            assert said.startswith('resize-positions: --max-bound must be an amount of zero or more') and '-1' in said
            assert 'cannot be greater than' not in said
            assert reads() == [] and stage.sent() == []
            # The control: two amounts in the wrong order are answered as they were.
            answer, status = await stage.run('resize-positions --max-bound 5 --min-bound 10 --yes', json_mode=json_mode)
            assert status == 1
            said = ' '.join((answer['message'] if json_mode else answer).split())
            assert said == '--min-bound cannot be greater than --max-bound'
            assert reads() == [] and stage.sent() == []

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


# --------------------------------------------------------------------------
# BUG-295: rows of the plan's total that the broker does not confirm are marked
# --------------------------------------------------------------------------

BOUND_900 = 'resize-positions --max-bound 900'


class TestRowsTheBrokerDoesNotConfirmAreMarked:
    """100 AUDIT are held (1,000 at 10). The orders are those of
    tests/test_stale_portfolio_row_at_the_broker.py, family 3: SELL 10, SELL 52, SELL 100."""

    @pytest.mark.asyncio
    async def test_a_book_the_broker_confirms_has_no_mark(self, tmp_path):
        async with _stage(tmp_path) as stage:
            document, _ = await stage.run(BOUND_900 + ' --dry-run')
            assert document['positions_read'] is True and document['unconfirmed_rows'] == []
            assert _row(document, 'AUDIT')['broker_confirmed'] is True
            text, _ = await stage.run(BOUND_900 + ' --dry-run', json_mode=False)
            assert 'does not report' not in text and 'not confirmed' not in text
            await stage.run(BOUND_900 + ' --yes')
            assert stage.sent() == ['MKT SELL 10 AUDIT DAY [exit]']

    @pytest.mark.asyncio
    async def test_a_remembered_row_is_marked_and_the_order_is_the_same(self, tmp_path):
        async with _stage(tmp_path, cache=[OUR_AUDIT, STALE_AIG]) as stage:
            document, _ = await stage.run(BOUND_900 + ' --dry-run')
            assert _row(document, 'AUDIT')['broker_confirmed'] is True
            assert _row(document, 'AIG')['broker_confirmed'] is False
            assert document['unconfirmed_rows'] == [
                {'symbol': 'AIG', 'conId': AIG.conId, 'account': ME, 'position': 11.0, 'value': 869.0}]
            assert (document['current_total'], document['target_total']) == (1869.0, 900.0)     # unchanged
            text, status = await stage.run(BOUND_900, json_mode=False)       # no --yes: it cannot ask
            assert status == 1 and 'pass --yes' in text
            said = text.index('the positions read does not report')
            assert said < text.index('pass --yes')                           # ... before it asks
            assert 'AIG' in text[said:] and 'not confirmed' in _table_line(text, 'AIG')
            assert 'not confirmed' not in _table_line(text, 'AUDIT')
            assert stage.sent() == []
            await stage.run(BOUND_900 + ' --yes')
            assert stage.sent() == ['MKT SELL 52 AUDIT DAY [exit]']

    @pytest.mark.asyncio
    async def test_another_accounts_row_is_marked_and_the_order_is_the_same(self, tmp_path):
        async with _stage(tmp_path, cache=[OUR_AUDIT, THEIR_XOM]) as stage:
            document, _ = await stage.run(BOUND_900 + ' --dry-run')
            assert [(row['symbol'], row['account']) for row in document['unconfirmed_rows']] == [('XOM', THEM)]
            assert _row(document, 'XOM')['broker_confirmed'] is False
            assert _row(document, 'AUDIT')['broker_confirmed'] is True
            await stage.run(BOUND_900 + ' --yes')
            assert stage.sent() == ['MKT SELL 100 AUDIT DAY [exit]']

    @pytest.mark.asyncio
    async def test_another_accounts_row_of_an_instrument_we_hold_is_marked_and_ours_is_not(self, tmp_path):
        """The positions read reports AUDIT - for the trading account. The other account's row
        of the same instrument is not confirmed by that."""
        async with _stage(tmp_path, cache=[OUR_AUDIT, THEIR_AUDIT]) as stage:
            document, _ = await stage.run(BOUND_900 + ' --dry-run')
            assert sorted((adj['account'], adj['broker_confirmed']) for adj in document['adjustments']) == [
                (ME, True), (THEM, False)]
            assert [(row['symbol'], row['account'], row['position']) for row in document['unconfirmed_rows']] == [
                ('AUDIT', THEM, 500.0)]

    @pytest.mark.asyncio
    async def test_the_second_read_is_the_raw_one_and_keeps_the_row_numbers(self, tmp_path):
        """``MMR.positions()`` rewrites the numbers the interactive `close N` uses; the plan asks
        the positions read itself and leaves the map as the portfolio read made it."""
        async with _stage(tmp_path, cache=[OUR_AUDIT, STALE_AIG]) as stage:
            await asyncio.to_thread(stage.mmr.portfolio)
            numbers = dict(stage.mmr._position_map)
            assert sorted(numbers.values()) == ['AIG', 'AUDIT']
            await stage.run(BOUND_900 + ' --dry-run')
            assert stage.mmr._position_map == numbers
            assert len(stage.asked('get_positions')) == 1

    @pytest.mark.asyncio
    async def test_positions_that_cannot_be_read_mark_nothing_and_the_plan_stands(self, tmp_path):
        async with _stage(tmp_path, cache=[OUR_AUDIT, STALE_AIG]) as stage:
            def unreadable():
                raise ConnectionError('positions unavailable')
            stage.rpc.server.get_positions = unreadable
            document, status = await stage.run(BOUND_900 + ' --dry-run')
            assert status == 0 and document['positions_read'] is False and document['unconfirmed_rows'] == []
            assert [adj['broker_confirmed'] for adj in document['adjustments']] == [None, None]
            text, _ = await stage.run(BOUND_900 + ' --dry-run', json_mode=False)
            assert 'the positions could not be read' in text and 'not confirmed' not in _table_line(text, 'AIG')
            await stage.run(BOUND_900 + ' --yes')
            assert stage.sent() == ['MKT SELL 52 AUDIT DAY [exit]']
