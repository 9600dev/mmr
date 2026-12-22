"""A remembered row of a position that is not held, at the broker - what decision 11 keeps (BUG-23).

``mmr close``, ``close-all-positions``, ``protect``, ``resize-positions`` and the SDK's position
sizer all start from the portfolio summary. When ``ib.portfolio()`` fails or lists nothing, the
server answers it from a cache that never removes an entry and has no account filter
(``Trader._get_portfolio_summary_sync``). BUG-23: a position closed while MMR was not listening
stays listed against a flat broker, and ``close AIG`` asked for 11 shares to be sold short.

The repair of that defect (fix unit U27, 2026-12-12: stop listing a remembered row that claims a
holding nobody has) was built, reviewed, and TAKEN OUT AGAIN on 2026-12-13. Its exit-safety
argument was: the summary is a read, and an order sized from a row that is left out could only
have been an OPENING order, because the server classifies against the same positions. That is
true of the positions as they are when the summary is asked, and of the one order built from
that one row. It is not true of what the server finds when the order ARRIVES, and it is not true
of everything else that is sized from the rows. The remediation pass's first rule is pointwise -
no fix may refuse, delay, shrink or resize an order the server classifies as an exit in a case
where today's code sends it - and "exit" means what the SERVER classifies against the position
the broker reports. Four families of order were measured in which leaving a row out changes one:

1. THE RACE (review of 2026-12-13). The client reads the summary; the server classifies when the
   order arrives. A position in the instrument of a remembered row that is reported between the
   two turns the order sized from that row into an exit: ``close AIG`` and ``close-all-positions``
   sell the 11 the broker now reports, ``protect AIG --stop 70`` places a working stop on them.
   With the row left out the client finds nothing to close or protect and sends nothing; asked
   again a moment later, it sends the same order. No rule that leaves the row out can keep the
   first one, which is why the repair went back to the owner and was not narrowed again.
2. THE SIZER, IN A STATE THAT STANDS STILL (the same review). ``propose X SELL --market`` with
   neither quantity nor amount is sized by the SDK's position sizer, which reads the number of
   rows and the day's PnL of each from the summary and holds a proposal back at its position
   limit and at its daily-loss limit - a SELL of a held instrument like any other. A remembered
   gain on a row of a position that does not exist offsets a real loss; without the row the
   auto-sized exit is blocked. (The same inputs decide an auto-sized OPEN, the executor's
   included, in both directions; those are pinned beside it.)
3. THE RESIZE TOTAL (found while the repair was built, 2026-12-12). ``resize-positions`` scales
   every holding by the total of the rows, so a row that is not held, or not ours, sizes the trim
   of the row beside it.
4. THE LAST MARK OF A CLOSED POSITION (the same day). On a flat account the zero-quantity mark of
   a position closed that day is the only row that carries its loss to the sizer.

THE OWNER'S ANSWER (2026-12-13, row 11 of the decisions log; the question was remediation
decision 6, "position readers", and its rider: does the first rule cover an order that is an exit
only because a position it was not sized from was reported between the client's read and the
server's?): "exits keep the cache". The summary is not filtered. Before a connection's first
positions sync, and whenever ``ib.portfolio()`` fails or lists nothing, `close`,
`close-all-positions`, `protect`, the resize totals and the sizer's inputs are what the cache
remembers - a row of a position closed while MMR was not listening and a row of another account
of the same login included - because a summary that unlists such rows delays an exit in the
moment a position is reported. What bounds it: `close` and `close-all-positions` may only reduce
(decision 25, fix unit D34: the short that gave BUG-23 its name is not sent, in any
configuration), and `close` asks the positions read when the row reads zero or has no size (the
same row 11, fix unit D64).

Every test below drives the real stack. The tests named KEPT state what that answer keeps - in
the state the defect is named after, in the race, in two more places the review found (a row of
the OTHER listing of a held ticker; a strategy that still attributes the row) and with the
proposal requirement on. Each is an order, a working protective order or a request to the server
that exists because the row is listed, and each fails on a tree whose summary leaves the row
out: a filter cannot land unseen. KEPT IS NOT PRAISE, CASE BY CASE: a close of one listing still
asks for another, `close-all-positions` still cancels the stop of a held position it never
closes; the owner took those with the answer. The tests still named TODAY (sections 2, 2b and 3:
the sizer and the resize totals) are as they were written and still say what a remembered row
does there - a remembered gain of nothing hides a real loss from the sizer, a row that is not
held sizes the trim of the row beside it - which the same answer leaves as it is. The tests with
neither word are the controls: the same moment with nothing remembered or with a last, zero,
mark (a zero row sends `close` on to the positions read: fix unit D64), the book of one row, the
loss the sizer must go on hearing of. What the summary itself lists is stated, as plain tests
since fix unit D66 (they were strict xfails of the opposite), in
tests/test_portfolio_summary_source.py and tests/test_cli_buy_sell_dispatch.py.

WHAT WEIGHED ON THE ANSWER is in the last section: with ``require_proposal_approval`` on (which
the remediation plan records as the running configuration; the shipped default is off) the
short that gave BUG-23 its name was already refused at the RPC gate, the exit of the race was
not, and among what the stale row still costs there is the stop that `close-all-positions`
cancels.

DECISION 25 (2026-12-13, built as fix unit D34) is the answer for the short: `mmr close` and
`close-all-positions` tell the server the order may only reduce (``reduce_only``), in every
configuration. The six cases of this file in which a close went out as an opening order, or
with an opening order beside its reduction, were rewritten to that: the part that reduces the
position the server finds is placed, the rest is not sent, and when nothing reduces nothing is
sent and the command says so. Everything else the row does - the exit of the race, the stop
`close-all-positions` cancels, the resize total, the sizer - is as it was, and by decision 11
stays so.

WHAT IS REAL. The CLI parser and dispatcher, ``MMR``, the binding of every RPC call against
``TraderServiceApi``, the RPC handlers, ``Trader`` (durable intent journal, risk gate, splitter,
chokepoint, reduction coordination, ``get_positions`` and the summary itself), the event store
and ib_async's ``IB``: an order is what its ``PlaceOrderRequest`` frame says, and what the server
called it is the ``exit_class`` stamp of its own ``ORDER_SUBMITTED`` event. The SDK runs on a
worker thread and its calls are executed on the trader's event loop, as in production. Scripted:
the gateway's answers, the catalogue, the strategy service, a healthy account. (Section 2b runs a
real ``AutoExecutor`` over another stack; ``_the_servers_own_readers`` says what is real there.)

    'MKT SELL 11 AIG DAY for global [exit]'     type, side, quantity, instrument, time in force,
                                                owner, and what the server called it
    'STP SELL 11 AIG stop 70 GTC [exit]'        a protective order (no owner name)
"""
import asyncio
import contextlib
import inspect
import io
import json
from dataclasses import dataclass
from types import SimpleNamespace

import pytest
from ib_async import PnLSingle, PortfolioItem, Position, Stock

from command_harness import Call, Desk, Listing, RecordingRpc, run_cli
from ib_boundary_harness import OTHER_ACCOUNT, close_trader, feed_cache, real_ib
from review.test_review_order_contract import _stock
from review.test_review_strategy_contract import make_work
from test_executor_close_identity import HELD, NATIVE_OWNER, OTHER, native  # noqa: F401  (native: a fixture)
from test_open_order_count_and_exits import _traffic, _world
from trader.common.reactivex import SuccessFail
from trader.data.event_store import EventType
from trader.messaging.trader_service_api import TraderServiceApi
from trader.sdk import MMR
from trader.trading.portfolio import Portfolio

ME, THEM = 'DU_REVIEW_FAKE', OTHER_ACCOUNT
AUDIT = _stock()                                            # conId 100: the harness's stock
AUDIT_NYSE = Stock('AUDIT', 'SMART', 'USD', conId=101)      # another listing under the same ticker
AIG = Stock('AIG', 'SMART', 'USD', conId=61319701)
XOM = Stock('XOM', 'SMART', 'USD', conId=13977)
NAMES = {100: 'AUDIT', 101: 'AUDIT(NYSE)', 61319701: 'AIG', 13977: 'XOM'}

LISTINGS = (
    Listing(100, 'AUDIT', 'SMART', 'NASDAQ', 'USD'),
    Listing(61319701, 'AIG', 'SMART', 'NYSE', 'USD'),
    Listing(13977, 'XOM', 'SMART', 'NYSE', 'USD'),
)
TWO_LISTINGS_OF_AUDIT = LISTINGS + (Listing(101, 'AUDIT', 'SMART', 'NYSE', 'USD'),)

# A cache row: (account, contract, size as IB sends it, price).
STALE_AIG = (ME, AIG, '11', 79.0)                   # closed while MMR was not listening: a non-zero row
ZERO_AIG = (ME, AIG, '0', 79.0)                     # the last mark of a position closed since
ZERO_XOM = (ME, XOM, '0', 50.0)
OUR_AUDIT = (ME, AUDIT, '100', 10.0)                # the held position's own row, remembered
THEIR_XOM = (THEM, XOM, '5000', 50.0)               # another account's row
THEIR_AUDIT = (THEM, AUDIT, '500', 10.0)            # ... for an instrument we hold
STALE_AUDIT_NYSE = (ME, AUDIT_NYSE, '11', 20.0)     # a stale row of the OTHER listing of a ticker we hold


# --------------------------------------------------------------------------
# The stack
# --------------------------------------------------------------------------

class _Service:
    """The real ``TraderServiceApi`` over the real ``Trader``, with the answers this harness has no
    service behind: the catalogue, the strategy service and the status line."""

    def __init__(self, api, trader, listings, strategy_holdings):
        self._api = api
        self._trader = trader
        self._desk = Desk(listings=listings)
        self._strategy_holdings = list(strategy_holdings)
        self.handed_to_a_strategy: list = []

    def __getattr__(self, name):
        return getattr(self._api, name)

    def resolve_symbol(self, symbol, exchange='', universe='', sec_type=''):
        return self._desk.resolve_symbol(symbol, exchange=exchange, universe=universe, sec_type=sec_type)

    def resolve_contract(self, contract):
        return self._desk.resolve_contract(contract)

    def list_strategy_holdings(self, conid=None):
        return [row for row in self._strategy_holdings if conid is None or row['conid'] == conid]

    def close_strategy_holding(self, strategy, conid, reason=''):
        self.handed_to_a_strategy.append((strategy, conid))
        return SuccessFail.success(obj={'strategy': strategy, 'conid': conid, 'status': 'SUBMITTED',
                                        'order_ids': [], 'detail': ''})

    def get_status(self):
        return {'ib_upstream_connected': True,
                'require_proposal_approval': bool(self._trader.require_proposal_approval)}


# How a client learns what is held, and the one call a command makes before it reads anything.
_POSITION_READS = ('get_portfolio_summary', 'get_positions')
_BEFORE_ANY_READ = ('get_status',)


class _LoopRpc(RecordingRpc):
    """``RecordingRpc`` (every call bound against the real endpoint signature and recorded) whose
    handlers run on the trader's event loop while the caller - the SDK, on its own thread - waits,
    as an RPC client does.

    ``moment`` is a change of the world made ONCE, when the client has finished reading what is
    held and before anything else of its command reaches the server: after its positions read
    when it makes one (`close` asks the positions when the summary has no row for what was
    typed), otherwise before its first call that is not a read. It is the window between a
    client's read and the server's classification of the order built from it."""

    def __init__(self, server, loop, moment=None):
        super().__init__(server)
        self.loop = loop
        self._moment = moment
        self._has_read = False

    def the_moment(self):
        moment, self._moment = self._moment, None
        if moment is not None:
            moment()

    def invoke(self, method, args, kwargs):
        endpoint = getattr(TraderServiceApi, method, None)
        if endpoint is None or not getattr(endpoint, '_is_rpc_method', False):
            raise AttributeError(f'TraderServiceApi has no RPC method {method!r}')
        bound = inspect.signature(endpoint).bind(None, *args, **kwargs)
        bound.apply_defaults()
        arguments = {name: value for name, value in bound.arguments.items() if name != 'self'}
        self.calls.append(Call(method, arguments))

        async def call():
            if self._has_read and method not in _POSITION_READS + _BEFORE_ANY_READ:
                self.the_moment()                           # the client has moved on from reading
            reply = getattr(self.server, method)(**arguments)
            reply = await reply if inspect.isawaitable(reply) else reply
            if method in _POSITION_READS:
                self._has_read = True
            if method == 'get_positions':
                self.the_moment()                           # the second, and last, read of what is held
            return reply

        return asyncio.run_coroutine_threadsafe(call(), self.loop).result(60)


def _sdk(rpc, directory) -> MMR:
    from unittest.mock import MagicMock
    mmr = MMR.__new__(MMR)
    mmr._client = rpc
    mmr._data_client = mmr._massive_rest_client = mmr._twelvedata_rest_client = None
    mmr._timeout = 5
    mmr._subscriptions = []
    mmr._position_map, mmr._contract_map, mmr._contract_by_conid = {}, {}, {}
    mmr._ambiguous_symbols = set()
    mmr._container = MagicMock()
    # The SDK's own stores (the proposal store) live under the test's directory, not the checkout.
    mmr._container.config.return_value = {'duckdb_path': str(directory / 'sdk.duckdb')}
    mmr._market_order_notes = lambda contract: []           # which session the venue is in: not this file's
    return mmr


async def _the_world(directory, *, held=0, cache=(), pnl=(), requirement=False):
    """``(trader, api, ib, gateway)``.

    ``held`` shares of AUDIT are at the broker and in the positions read; nothing else is.
    ``cache`` is what the connection BEFORE this one fed into the portfolio cache - real
    ``updatePortfolio`` messages through a real ``IB`` whose socket has since dropped. On the
    current connection ``ib.portfolio()`` lists nothing (no portfolio update has arrived on it)
    and the positions sync has completed. ``pnl``: the day's PnL the server remembers per
    instrument. ``requirement``: ``require_proposal_approval``, as trader.yaml sets it.
    """
    trader, api, ib, gateway = await _world(directory, held=held, others=None)
    # This gateway answers every order at once. The waits for its answers are long, so that an
    # event loop starved by a busy machine is never read as an order the broker did not take.
    trader.ACCEPTANCE_TIMEOUT_S = 10.0
    trader.executioner._cancel_wait_timeout = 10.0
    trader.require_proposal_approval = requirement
    old, old_gateway = real_ib(account=trader.ib_account)
    feed_cache(trader, old)
    for account, contract, size, price in cache:
        old_gateway.portfolio(account, contract, size, price=price)
    old_gateway.drop_socket()
    for contract, daily in pnl:
        trader.pnl.cache[str((trader.ib_account, contract.conId))] = PnLSingle(
            account=trader.ib_account, conId=contract.conId, dailyPnL=daily)
    return trader, api, ib, gateway


def reported(contract, size):
    """The broker reports ``size`` of ``contract`` in the pinned account: a ``position`` message on
    the current connection, as after a fill MMR did not make (another client, TWS, the phone)."""
    def report(gateway):
        gateway.position_rows.append((ME, contract, size, 10.0))
        gateway.position(ME, contract, size)
    report.__name__ = f'{size} {contract.symbol} reported'
    return report


def _sent(trader, traffic) -> list:
    """Every frame that places or cancels an order, in the order written, each order with what
    the SERVER called it: the ``exit_class`` stamp of its ``ORDER_SUBMITTED`` event."""
    called = {int(event.order_id): 'exit' if (event.metadata or {}).get('exit_class') else 'opening'
              for event in trader.event_store.query_all(limit=500)
              if event.event_type == EventType.ORDER_SUBMITTED}
    out, placed = [], []
    for kind, what in traffic:
        if kind == 'cancel':
            out.append(f'cancel {placed.index(what)}')
            continue
        placed.append(what['orderId'])
        order, contract = what['order'], what['contract']
        text = f"{order['orderType']} {order['action']} {float(order['totalQuantity']):g} {NAMES[contract['conId']]}"
        if 'auxPrice' in order:
            text += f" stop {order['auxPrice']:g}"
        text += f" {order['tif']}"
        owner = order.get('orderRef', '').split('|')[0]
        if owner:
            text += f' for {owner}'
        out.append(f"{text} [{called.get(int(what['orderId']), 'no ORDER_SUBMITTED event')}]")
    return out


@dataclass
class Seen:
    listed: list            # the summary before the first step: (account, instrument, size)
    sent: list              # the frames, see _sent
    replies: list           # each command's own JSON reply (None when it printed none)
    calls: list             # the RPC calls that can place, change or cancel an order: (method, action, quantity)
    reduce_only: list       # of each direct order asked for: did the client say it may only reduce
    handed: list            # holdings handed to a strategy's executor: (strategy, conId)
    working: list           # (instrument, type, action, quantity, status) of the orders working at the end
    held: list              # (instrument, size) of the server's positions read at the end
    read: list              # the client's reads of what is held, in order


def _listed(trader) -> list:
    return [(row.account, NAMES[row.contract.conId], row.position) for row in trader._get_portfolio_summary_sync()]


async def _observe(directory, state, steps, *, moment=None, listings=LISTINGS, strategy_holdings=()) -> Seen:
    """Run ``steps`` in ``state``; ``moment`` (see ``_LoopRpc``) is made during the first step that
    reads what is held, or right after it when that step asked nothing more of the server."""
    trader, api, ib, gateway = await _the_world(directory, **state)
    try:
        service = _Service(api, trader, listings, strategy_holdings)
        rpc = _LoopRpc(service, asyncio.get_running_loop(),
                       moment=(lambda: moment(gateway)) if moment is not None else None)
        mmr = _sdk(rpc, directory)
        listed = _listed(trader)
        start, replies = len(gateway.sent), []
        for step in steps:
            if isinstance(step, str):
                printed = io.StringIO()

                def command(argv=step):
                    with contextlib.redirect_stdout(printed):
                        run_cli(mmr, argv.split())
                await asyncio.to_thread(command)
                documents = [line for line in printed.getvalue().splitlines() if line.startswith('{')]
                replies.append(json.loads(documents[-1]) if documents else None)
            else:
                replies.append(await asyncio.to_thread(step, mmr))
            rpc.the_moment()                                # ... if the command asked nothing after its read
            for _ in range(3):
                await asyncio.sleep(0)                      # let the gateway answer what was just sent
        return Seen(
            listed=listed,
            sent=_sent(trader, _traffic(gateway, start)),
            replies=replies,
            calls=[(call.method, call.arguments.get('action'), call.arguments.get('quantity'))
                   for call in rpc.changes()],
            reduce_only=[call.arguments.get('reduce_only') for call in rpc.sent('place_order_simple')],
            handed=service.handed_to_a_strategy,
            working=sorted((NAMES[trade.contract.conId], trade.order.orderType, trade.order.action,
                            float(trade.order.totalQuantity), trade.orderStatus.status)
                           for trade in ib.openTrades()),
            held=sorted((NAMES[position.contract.conId], float(position.position))
                        for position in trader.get_positions()),
            read=[call.method for call in rpc.calls if call.method in _POSITION_READS])
    finally:
        close_trader(trader)


FLAT_WITH_A_STALE_ROW = dict(held=0, cache=[STALE_AIG])


# --------------------------------------------------------------------------
# 0. The defect, where it stands still: nothing is held and nothing is reported
# --------------------------------------------------------------------------

class TestTheDefectWhereItStandsStill:
    """BUG-23 at the broker, as the controls of everything below: the account is flat and stays
    flat, the cache remembers 11 AIG. That the summary lists the row, by decision, is stated in
    tests/test_portfolio_summary_source.py and tests/test_cli_buy_sell_dispatch.py."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize('command', ['close AIG --yes', 'close-all-positions --yes'])
    async def test_a_close_of_the_remembered_row_is_asked_for_and_sends_nothing(self, tmp_path, command):
        """Decision 25: a close only reduces. The SELL 11 of the row is still asked for - the
        row is still listed - and the server, which finds nothing held, sends nothing. (Until
        fix unit D34 it went out, with the proposal requirement off: 'MKT SELL 11 AIG DAY for
        global [opening]', a short of 11 working at the broker.)"""
        seen = await _observe(tmp_path, FLAT_WITH_A_STALE_ROW, [command])
        assert seen.listed == [(ME, 'AIG', 11.0)] and seen.held == []
        assert seen.calls[-1] == ('place_order_simple', 'SELL', 11.0)
        assert seen.sent == [] and seen.working == []
        if command.startswith('close AIG'):                 # (close-all prints its lines for people only)
            assert seen.replies[-1]['success'] is False
            assert 'AIG is no longer held' in seen.replies[-1]['message']
            assert 'nothing was sent' in seen.replies[-1]['message']

    @pytest.mark.asyncio
    async def test_KEPT_a_stop_for_the_remembered_row_is_asked_for_and_refused_by_the_server(self, tmp_path):
        """`protect` is the one of the four whose order the server refuses outright when nothing
        is held: a standalone protective order must reduce the position the broker reports. The
        request still reaches it, sized from the row."""
        seen = await _observe(tmp_path, FLAT_WITH_A_STALE_ROW, ['protect AIG --stop 70'])
        assert seen.calls == [('place_standalone_order', 'SELL', 11.0)]
        assert seen.sent == [] and seen.working == []
        assert seen.replies[-1]['success'] is False

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('requirement', 'after_the_cancel'), [
        (False, []),                                        # the short is not sent: a close only reduces (decision 25)
        (True, []),                                         # the short is refused at the proposal gate
    ], ids=['proposal requirement off', 'proposal requirement on'])
    async def test_KEPT_close_all_cancels_the_stop_of_a_held_position_and_does_not_close_it(
            self, tmp_path, requirement, after_the_cancel):
        """What the stale row costs a PROTECTIVE order, in a state that stands still and in both
        configurations. 100 AUDIT are held under a working stop and have no row of their own; the
        summary lists only the 11 AIG nobody has. `close-all-positions` cancels every order, asks
        for the SELL of the row - which is no longer sent in either configuration (decision 25;
        with the requirement off it went out as an opening order until fix unit D34) - and never
        looks at AUDIT, which stays open without its stop."""
        state = dict(held=100, cache=[STALE_AIG], requirement=requirement)
        # (--quantity and --force: with no row for AUDIT, `protect` has neither a size nor a mark)
        the_stop = 'protect AUDIT --stop 8 --quantity 100 --force'
        seen = await _observe(tmp_path, state, [the_stop, 'close-all-positions --yes'])
        assert seen.listed == [(ME, 'AIG', 11.0)]
        assert seen.sent == ['STP SELL 100 AUDIT stop 8 GTC [exit]', 'cancel 0'] + after_the_cancel
        assert seen.held == [('AUDIT', 100.0)]
        assert [order for order in seen.working if order[0] == 'AUDIT'] == []


# --------------------------------------------------------------------------
# 1. The race: a position reported between the client's read and the server's
# --------------------------------------------------------------------------

class TestAPositionReportedBetweenTheClientsReadAndTheServers:
    """The account is flat when the client reads the summary, which lists the 11 AIG the cache
    remembers. Before the order built from that row reaches the server, the broker reports a
    position in AIG (a fill MMR did not make). The server classifies against what it finds THEN.

    Each KEPT test is an order - or a working protective order - that exists on this tree and
    does not exist on a tree whose summary leaves the row out (measured on e573a1e, the repair
    as built: nothing is sent, 'no open position'). The command asked again a moment later
    sends it there too, so what such a repair does to this exit is DELAY it to a retry - the
    reason for the owner's answer: exits keep the cache."""

    @pytest.mark.asyncio
    async def test_KEPT_close_sells_what_was_reported_and_the_server_calls_it_an_exit(self, tmp_path):
        seen = await _observe(tmp_path, FLAT_WITH_A_STALE_ROW, ['close AIG --yes'], moment=reported(AIG, '11'))
        assert seen.listed == [(ME, 'AIG', 11.0)]
        assert seen.read == ['get_portfolio_summary']       # the row answered: the positions were not asked
        assert seen.sent == ['MKT SELL 11 AIG DAY for global [exit]']
        assert seen.working == [('AIG', 'MKT', 'SELL', 11.0, 'Submitted')] and seen.held == [('AIG', 11.0)]
        assert seen.replies[-1]['success'] is True

    @pytest.mark.asyncio
    async def test_close_of_a_smaller_position_is_an_exit_and_the_rest_is_not_sent(self, tmp_path):
        """5 are reported, 11 are remembered: the server splits the SELL 11 it is handed into the
        reduction of what is there and an opening part for the rest (a remembered size that is
        no longer true: decision 6). Decision 25: the reduction is placed, the rest is not sent,
        and the command says so. (Until fix unit D34 the rest went out beside it: 'MKT SELL 6
        AIG DAY for global [opening]'.)"""
        seen = await _observe(tmp_path, FLAT_WITH_A_STALE_ROW, ['close AIG --yes'], moment=reported(AIG, '5'))
        assert seen.calls == [('place_order_simple', 'SELL', 11.0)]
        assert seen.sent == ['MKT SELL 5 AIG DAY for global [exit]']
        assert seen.held == [('AIG', 5.0)]
        assert seen.replies[-1]['success'] is True
        assert seen.replies[-1]['notes'] == [
            '5 of 11 were still held and are being closed; the rest was not sent: close only reduces']

    @pytest.mark.asyncio
    async def test_KEPT_close_all_sells_what_was_reported_and_the_server_calls_it_an_exit(self, tmp_path):
        seen = await _observe(tmp_path, FLAT_WITH_A_STALE_ROW, ['close-all-positions --yes'],
                              moment=reported(AIG, '11'))
        assert seen.calls == [('cancel_all', None, None), ('place_order_simple', 'SELL', 11.0)]
        assert seen.sent == ['MKT SELL 11 AIG DAY for global [exit]']
        assert seen.working == [('AIG', 'MKT', 'SELL', 11.0, 'Submitted')] and seen.held == [('AIG', 11.0)]

    @pytest.mark.asyncio
    async def test_KEPT_protect_places_a_working_stop_on_what_was_reported(self, tmp_path):
        """The protective order of the four: with the row left out there is no stop at all until
        somebody asks again."""
        seen = await _observe(tmp_path, FLAT_WITH_A_STALE_ROW, ['protect AIG --stop 70'],
                              moment=reported(AIG, '11'))
        assert seen.read == ['get_portfolio_summary']
        assert seen.sent == ['STP SELL 11 AIG stop 70 GTC [exit]']
        assert seen.working == [('AIG', 'STP', 'SELL', 11.0, 'Submitted')] and seen.held == [('AIG', 11.0)]
        assert seen.replies[-1]['success'] is True

    # The controls: the same moment on this tree whenever the cache does NOT remember a size for
    # the instrument. The exit of the tests above is not something MMR sets out to send - it is
    # there because a row of a position that did not exist happened to be listed.

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('remembered', 'reads'), [
        ([], ['get_portfolio_summary', 'get_positions']),   # no row: `close` goes on to ask the positions
        # a zero row no longer answers 'nothing to close' by itself (decision 11, fix unit D64): the
        # positions read is asked - before the position is reported, so it has nothing to close either
        ([ZERO_AIG], ['get_portfolio_summary', 'get_positions']),
    ], ids=['nothing remembered', 'its last zero mark'])
    async def test_the_same_moment_without_a_remembered_size_close_sends_nothing(self, tmp_path, remembered, reads):
        seen = await _observe(tmp_path, dict(held=0, cache=remembered), ['close AIG --yes'],
                              moment=reported(AIG, '11'))
        assert seen.listed == [(ME, 'AIG', 0.0)] * len(remembered) and seen.read == reads
        assert seen.held == [('AIG', 11.0)]                 # reported, as above ...
        assert seen.calls == [] and seen.sent == []         # ... and nothing is sent for it
        assert seen.replies[-1]['success'] is False and 'no open position' in seen.replies[-1]['message']

    @pytest.mark.asyncio
    @pytest.mark.parametrize('remembered', [[], [ZERO_AIG]], ids=['nothing remembered', 'its last zero mark'])
    async def test_the_same_moment_without_a_remembered_size_protect_places_nothing(self, tmp_path, remembered):
        """Since fix unit C72 (BUG-288) a `protect` that found no size in the summary asks the
        positions once, to say what they list. The position is reported AFTER that read (the
        moment of ``_LoopRpc``), so the read lists nothing and the sentence is the old one."""
        seen = await _observe(tmp_path, dict(held=0, cache=remembered), ['protect AIG --stop 70'],
                              moment=reported(AIG, '11'))
        assert seen.read == ['get_portfolio_summary', 'get_positions'] and seen.held == [('AIG', 11.0)]
        assert seen.calls == [] and seen.sent == [] and seen.working == []
        assert seen.replies[-1]['success'] is False and 'no open position' in seen.replies[-1]['message']

    @pytest.mark.asyncio
    @pytest.mark.parametrize('remembered', [[], [ZERO_AIG]], ids=['nothing remembered', 'its last zero mark'])
    async def test_the_same_moment_without_a_remembered_size_close_all_closes_nothing(self, tmp_path, remembered):
        seen = await _observe(tmp_path, dict(held=0, cache=remembered), ['close-all-positions --yes'],
                              moment=reported(AIG, '11'))
        assert seen.read == ['get_portfolio_summary'] and seen.held == [('AIG', 11.0)]
        assert seen.calls == [] and seen.sent == []


# --------------------------------------------------------------------------
# 2. The sizer, in a state that stands still
# --------------------------------------------------------------------------

@pytest.fixture
def a_fixed_sizer(monkeypatch):
    """The SDK sizer's configuration, fixed - 1,000 a trade, a daily-loss limit of 2,000 - and not
    the operator's files (position_sizing.yaml; trader.yaml's risk limits)."""
    import trader.sdk as sdk
    from trader.trading.position_sizing import PositionSizingConfig
    sizing = PositionSizingConfig(base_position_usd=1000, min_position_usd=1, max_position_usd=10000,
                                  min_confidence_scale=0, volatility_adjustment=False,
                                  daily_loss_limit_usd=2000.0)
    monkeypatch.setattr(PositionSizingConfig, 'load', staticmethod(lambda path=None: sizing))
    monkeypatch.setattr(sdk, '_gate_daily_loss_limit', lambda: None)


def _told_to_the_sizer(mmr):
    state = mmr._get_portfolio_state()
    return state.position_count, state.daily_pnl


AN_AUTO_SIZED_SELL = ['propose AUDIT SELL --market --confidence 1.0', 'approve 1']
AN_AUTO_SIZED_BUY = ['propose AUDIT BUY --market --confidence 1.0', 'approve 1']


def _sizing(seen):
    """(amount, capped by) of the proposal's sizing, and whether `approve` executed it."""
    result = seen.replies[0]['data']['sizing_result']
    return result['amount'], result['capped_by'], seen.replies[1]['success']


class TestWhatTheSizerIsToldAndTheExitItSizes:
    """`propose X SELL --market` with neither quantity nor amount is sized by the SDK's position
    sizer, like a BUY: it reads the number of rows with a size and each row's day PnL from the summary and
    holds the proposal back at its position limit and at its daily-loss limit. 100 AUDIT are
    held (they have no row of their own: no portfolio update has arrived on this connection)."""

    @pytest.mark.asyncio
    async def test_TODAY_an_auto_sized_exit_goes_out_because_a_remembered_gain_offsets_a_real_loss(
            self, tmp_path, a_fixed_sizer):
        """XOM was closed today 2,500 down - its zero mark is remembered. AIG is a row of a
        position that does not exist, with +5,000 remembered for the day from the connection
        before. The sizer is told +2,500 and sizes the exit: SELL 100 AUDIT, a reduction. On a
        tree whose summary leaves the AIG row out (e573a1e) the sizer is told -2,500, the
        proposal has no size and `approve` sends nothing - in a state that stands still."""
        state = dict(held=100, cache=[ZERO_XOM, STALE_AIG], pnl=[(XOM, -2500.0), (AIG, 5000.0)])
        seen = await _observe(tmp_path, state, AN_AUTO_SIZED_SELL)
        assert seen.listed == [(ME, 'XOM', 0.0), (ME, 'AIG', 11.0)]
        assert _sizing(seen) == (1000.0, '', True)
        assert seen.sent == ['MKT SELL 100 AUDIT DAY for proposal [exit]']

    @pytest.mark.asyncio
    async def test_TODAY_the_sizer_holds_an_auto_sized_exit_back_after_a_losing_day(self, tmp_path, a_fixed_sizer):
        """The control, and a finding of its own: without the remembered gain the same exit is
        blocked by the sizer's daily-loss limit - on this tree, with no stale row anywhere, and
        on the repair as built (the zero mark stays listed there too)."""
        state = dict(held=100, cache=[ZERO_XOM], pnl=[(XOM, -2500.0)])
        seen = await _observe(tmp_path, state, AN_AUTO_SIZED_SELL)
        assert _sizing(seen) == (0.0, 'daily_loss_limit', False)
        assert 'No valid quantity or amount specified' in seen.replies[1]['message']
        assert seen.sent == []

    @pytest.mark.asyncio
    async def test_TODAY_an_auto_sized_exit_is_held_back_for_the_remembered_loss_of_nothing(
            self, tmp_path, a_fixed_sizer):
        """The mirror, and the one place where leaving the row out SENDS an exit this tree does
        not: -2,500 remembered for the AIG that does not exist blocks the SELL of the 100 AUDIT
        that do (on e573a1e: sized 1,000, SELL 100 AUDIT)."""
        state = dict(held=100, cache=[STALE_AIG], pnl=[(AIG, -2500.0)])
        seen = await _observe(tmp_path, state, AN_AUTO_SIZED_SELL)
        assert _sizing(seen) == (0.0, 'daily_loss_limit', False)
        assert seen.sent == []

    @pytest.mark.asyncio
    async def test_TODAY_an_auto_sized_open_goes_out_because_a_remembered_gain_hides_a_real_loss(
            self, tmp_path, a_fixed_sizer):
        """The opening side of the first test, on a flat account: (1 position, +2,500) is what the
        sizer is told, and the BUY is sized and placed. With the AIG row left out it is told
        (none, -2,500) and refuses (the same at a real AutoExecutor: the next class). The
        server's risk gate reads the account's own daily PnL and is not part of this."""
        state = dict(held=0, cache=[ZERO_XOM, STALE_AIG], pnl=[(XOM, -2500.0), (AIG, 5000.0)])
        told = await _observe(tmp_path / 'told', state, [_told_to_the_sizer])
        assert told.replies == [(1, 2500.0)]          # XOM's zero mark is no position; its loss is counted
        seen = await _observe(tmp_path / 'sized', state, AN_AUTO_SIZED_BUY)
        assert _sizing(seen) == (1000.0, '', True)
        assert seen.sent == ['MKT BUY 100 AUDIT DAY for proposal [opening]']

    @pytest.mark.asyncio
    async def test_TODAY_an_auto_sized_open_is_held_back_for_the_remembered_loss_of_nothing(
            self, tmp_path, a_fixed_sizer):
        """The one direction in which leaving the row out lets an OPENING through, stated by the
        repair itself: nothing is held, 11 AIG are remembered with -2,500 for the day from the
        connection before. The sizer is told (1 row, -2,500) and refuses; with the row left out
        it is told (0, 0.0) and the BUY is sized and placed."""
        state = dict(held=0, cache=[STALE_AIG], pnl=[(AIG, -2500.0)])
        told = await _observe(tmp_path / 'told', state, [_told_to_the_sizer])
        assert told.replies == [(1, -2500.0)]
        seen = await _observe(tmp_path / 'sized', state, AN_AUTO_SIZED_BUY)
        assert _sizing(seen) == (0.0, 'daily_loss_limit', False)
        assert seen.sent == []

    @pytest.mark.asyncio
    async def test_the_last_mark_of_a_closed_position_is_how_the_sizer_learns_of_its_loss(
            self, tmp_path, a_fixed_sizer):
        """Family 4. Nothing is held; XOM's zero mark is the only row and carries the day's
        -2,500: the auto-sized open is refused. A summary that does not list the mark tells the
        sizer of no row and no loss and the open is placed (the brief's own rule, measured),
        which is why the repair as built kept zero marks listed."""
        state = dict(held=0, cache=[ZERO_XOM], pnl=[(XOM, -2500.0)])
        told = await _observe(tmp_path / 'told', state, [_told_to_the_sizer])
        assert told.replies == [(0, -2500.0)]
        seen = await _observe(tmp_path / 'sized', state, AN_AUTO_SIZED_BUY)
        assert _sizing(seen) == (0.0, 'daily_loss_limit', False)
        assert seen.sent == []


# --------------------------------------------------------------------------
# 2b. The same sizer, asked by a real AutoExecutor
# --------------------------------------------------------------------------

def _the_servers_own_readers(ctx, remembered, pnl):
    """The ``native`` stack (tests/test_executor_close_identity.py: a real ``AutoExecutor`` over the
    real SDK propose / approve, the real ``TraderServiceApi`` and the review harness's coordinated
    ``Trader``) stubs both position readers. This puts the server's own back: ``ib.positions()`` is
    the fixture's inventory, ``ib.portfolio()`` lists nothing, the connection has synced, the
    portfolio cache remembers ``remembered`` [(contract, size)] with ``pnl`` for the day, and the
    SDK's sizer reads the real summary."""
    server, broker = ctx.server, ctx.server.client.ib
    broker.positions = lambda account='': [
        Position(server.ib_account, contract, ctx.inventory[contract.conId], 10)
        for contract in (HELD, OTHER) if ctx.inventory[contract.conId]]
    broker.portfolio = lambda account='': []
    broker.isConnected = lambda: True
    server._positions_synced_ib = broker
    server.portfolio = Portfolio()
    for contract, size in remembered:
        server.portfolio.add_portfolio_item(PortfolioItem(
            contract=contract, position=size, marketPrice=10.0, marketValue=float(size) * 10.0, averageCost=10.0,
            unrealizedPNL=0.0, realizedPNL=0.0, account=server.ib_account))
    server.pnl = SimpleNamespace(cache={})
    for contract, daily in pnl:
        server.pnl.cache[str((server.ib_account, contract.conId))] = PnLSingle(
            account=server.ib_account, conId=contract.conId, dailyPnL=daily)
    del server.get_positions                                # the fixture's stub -> Trader.get_positions
    rpc = ctx.sdk._client.rpc()
    rpc.get_portfolio_summary = lambda: asyncio.run(ctx.api.get_portfolio_summary())
    rpc.get_positions = lambda: server.get_positions()
    del ctx.sdk._get_portfolio_state                        # the fixture's stub -> MMR._get_portfolio_state
    ctx.sdk._contract_map, ctx.sdk._position_map, ctx.sdk._contract_by_conid = {}, {}, {}


def _the_executors_auto_sized_open(ctx, remembered, pnl):
    """Nothing is held; the strategy signals BUY with no quantity. Returns what the sizer was
    told, the orders handed to the broker and the status of the executor's OPEN intent."""
    ctx.inventory[HELD.conId] = ctx.inventory[OTHER.conId] = 0.0
    _the_servers_own_readers(ctx, remembered, pnl)
    state = ctx.sdk._get_portfolio_state()
    ctx.manager._process_signal(make_work(strategy_name=NATIVE_OWNER, conid=HELD.conId))
    placed = [(trade.order.action, float(trade.order.totalQuantity), trade.order.orderType)
              for trade in ctx.server.placed]
    intents = [intent['status'] for intent in ctx.manager.intents.all(strategy=NATIVE_OWNER, conid=HELD.conId)]
    return (state.position_count, state.daily_pnl), placed, intents


class TestTheSameSizerAskedByARealAutoExecutor:
    """The executor's opens are auto-sized through the same `propose`, so what the summary lists
    decides them too. OTHER is the instrument closed today 2,500 down; AIG the row of a position
    that does not exist. (60 shares: 1,000 a trade at the signal's probability of 0.6, at 10.)"""

    def test_TODAY_the_open_goes_out_because_a_remembered_gain_hides_a_real_loss(self, native, a_fixed_sizer):
        """The review's X4. With the AIG row left out (e573a1e) the sizer is told (0, -2,500) and
        the executor's OPEN intent is REJECTED: an opening newly refused by that repair."""
        told, placed, intents = _the_executors_auto_sized_open(
            native, remembered=[(OTHER, 0), (AIG, 11)], pnl=[(OTHER, -2500.0), (AIG, 5000.0)])
        assert told == (1, 2500.0)
        assert placed == [('BUY', 60.0, 'MKT')] and intents == ['WORKING']

    def test_TODAY_the_open_is_held_back_for_the_remembered_loss_of_nothing(self, native, a_fixed_sizer):
        """50 OTHER are remembered from before a reconnect with -2,500 on the day; none are held.
        With that row left out (e573a1e) the sizer is told (0, 0.0) and BUY 60 is placed: the one
        opening that repair let through, as its own record said."""
        told, placed, intents = _the_executors_auto_sized_open(
            native, remembered=[(OTHER, 50)], pnl=[(OTHER, -2500.0)])
        assert told == (1, -2500.0)
        assert placed == [] and intents == ['REJECTED']

    def test_the_last_mark_of_a_closed_position_refuses_the_open(self, native, a_fixed_sizer):
        """The control, and family 4 at the executor: OTHER's zero mark is all the cache remembers.
        A summary that does not list it (the brief's own rule) places BUY 60 here."""
        told, placed, intents = _the_executors_auto_sized_open(
            native, remembered=[(OTHER, 0)], pnl=[(OTHER, -2500.0)])
        assert told == (0, -2500.0)
        assert placed == [] and intents == ['REJECTED']


# --------------------------------------------------------------------------
# 3. What else is sized from the rows
# --------------------------------------------------------------------------

RESIZE = ['resize-positions --max-bound 900 --yes']


class TestARowThatIsNotHeldSizesTheExitOfTheRowBesideIt:
    """Family 3. 100 AUDIT are held (1,000 at 10). The resize plan scales every row by bound /
    total of the rows. Each TODAY order is an exit the server places in full - and is resized,
    or dropped, by a summary that takes the other row out one by one (the remediation brief's
    own design, built first and measured: SELL 10, SELL 10 and nothing at all, in this order).
    The repair as built served the whole cache beside a held row for exactly this reason."""

    @pytest.mark.asyncio
    async def test_the_trim_of_a_book_of_one_row(self, tmp_path):
        seen = await _observe(tmp_path, dict(held=100, cache=[OUR_AUDIT]), RESIZE)
        assert seen.sent == ['MKT SELL 10 AUDIT DAY [exit]']             # 1,000 to a bound of 900

    @pytest.mark.asyncio
    async def test_TODAY_a_stale_row_beside_it_makes_the_trim_five_times_as_large(self, tmp_path):
        seen = await _observe(tmp_path, dict(held=100, cache=[OUR_AUDIT, STALE_AIG]), RESIZE)
        assert seen.listed == [(ME, 'AUDIT', 100.0), (ME, 'AIG', 11.0)]
        assert seen.sent == ['MKT SELL 52 AUDIT DAY [exit]']             # 1,000 + 11 x 79 = 1,869 to 900

    @pytest.mark.asyncio
    async def test_TODAY_another_accounts_row_beside_it_sells_the_whole_position(self, tmp_path):
        seen = await _observe(tmp_path, dict(held=100, cache=[OUR_AUDIT, THEIR_XOM]), RESIZE)
        assert seen.listed == [(ME, 'AUDIT', 100.0), (THEM, 'XOM', 5000.0)]
        assert seen.sent == ['MKT SELL 100 AUDIT DAY [exit]']            # 251,000 to 900

    @pytest.mark.asyncio
    async def test_TODAY_another_accounts_row_for_what_we_hold_is_how_close_all_finds_it(self, tmp_path):
        """The held 100 AUDIT have no row of their own; the only row is another account's 500 of
        the same instrument. `close-all-positions` asks for SELL 500 from it: the server places
        100 as the reduction of what we hold and does not send the other 400 (decision 25: a
        close only reduces; until fix unit D34 they went out as 'MKT SELL 400 AUDIT DAY for
        global [opening]'). Without that row `close-all-positions` finds no position at all
        (the summary is empty)."""
        seen = await _observe(tmp_path, dict(held=100, cache=[THEIR_AUDIT]), ['close-all-positions --yes'])
        assert seen.listed == [(THEM, 'AUDIT', 500.0)]
        assert seen.calls == [('cancel_all', None, None), ('place_order_simple', 'SELL', 500.0)]
        assert seen.sent == ['MKT SELL 100 AUDIT DAY for global [exit]']


# --------------------------------------------------------------------------
# 4. Two more things the row decides (the review's m4 and m12)
# --------------------------------------------------------------------------

class TestWhatElseTheRowDecides:
    @pytest.mark.asyncio
    async def test_KEPT_close_asks_for_the_other_listing_and_leaves_the_held_one_open(self, tmp_path):
        """100 AUDIT (NASDAQ, conId 100) are held and have no row; the cache remembers 11 of the
        NYSE listing under the same ticker. `close AUDIT` matches the row by ticker and asks for
        SELL 11 of conId 101, of which nothing is held: nothing is sent (decision 25: a close
        only reduces; until fix unit D34 it went out, 'MKT SELL 11 AUDIT(NYSE) DAY for global
        [opening]') - and the held 100 are not touched. With the row left out `close` reads the
        positions and sends SELL 100 of conId 100 - an exit this tree does NOT send. (BUG-23's
        twin: the stale row is of another instrument than the one typed.)"""
        seen = await _observe(tmp_path, dict(held=100, cache=[STALE_AUDIT_NYSE]), ['close AUDIT --yes'],
                              listings=TWO_LISTINGS_OF_AUDIT)
        assert seen.listed == [(ME, 'AUDIT(NYSE)', 11.0)] and seen.held == [('AUDIT', 100.0)]
        assert seen.calls == [('place_order_simple', 'SELL', 11.0)]
        assert seen.sent == [] and seen.working == []
        assert seen.replies[-1]['success'] is False and 'is no longer held' in seen.replies[-1]['message']

    @pytest.mark.asyncio
    async def test_KEPT_close_reaches_the_strategy_that_still_attributes_the_row(self, tmp_path):
        """A strategy's executor still attributes 11 AIG to itself; the broker holds none. `close
        AIG` finds the row and hands the holding to that executor (which then waits: the review
        measured its request PENDING with no order). With the row left out `close` answers 'no
        open position' and the executor is never asked."""
        seen = await _observe(tmp_path, FLAT_WITH_A_STALE_ROW, ['close AIG --yes'],
                              strategy_holdings=[{'strategy': 'orb_x', 'conid': AIG.conId, 'quantity': 11.0}])
        assert seen.handed == [('orb_x', AIG.conId)]
        assert seen.calls == [('close_strategy_holding', None, None)] and seen.sent == []
        assert seen.replies[-1]['success'] is True


# --------------------------------------------------------------------------
# 5. The same orders with the proposal requirement on
# --------------------------------------------------------------------------

class TestWhatTheProposalGateDoesWithTheSameOrders:
    """``require_proposal_approval: true`` is what the remediation plan records for the running
    stack (the shipped default is false). The RPC gate then never hands a direct order the
    authority to open: it asks the server's splitter how much of the order opens exposure,
    refuses a pure opening and lets only the reduction of a crossing order through. So in that
    configuration the short that gives BUG-23 its name does not reach the broker - and the exit
    of the race does. (What the stale row still costs there: the first class's last test.)"""

    REQUIRED = dict(held=0, cache=[STALE_AIG], requirement=True)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('command', 'calls'), [
        ('close AIG --yes', [('place_order_simple', 'SELL', 11.0)]),
        ('close-all-positions --yes', [('cancel_all', None, None), ('place_order_simple', 'SELL', 11.0)]),
    ])
    async def test_KEPT_the_short_of_the_stale_row_is_asked_for_and_refused_at_the_gate(
            self, tmp_path, command, calls):
        seen = await _observe(tmp_path, self.REQUIRED, [command])
        assert seen.calls == calls
        assert seen.sent == [] and seen.working == []
        if command.startswith('close AIG'):                 # (close-all prints its lines for people only)
            assert seen.replies[-1]['success'] is False
            assert 'require_proposal_approval is true' in seen.replies[-1]['message']

    @pytest.mark.asyncio
    @pytest.mark.parametrize('command', ['close AIG --yes', 'close-all-positions --yes'])
    async def test_KEPT_the_exit_of_the_race_goes_out(self, tmp_path, command):
        seen = await _observe(tmp_path, self.REQUIRED, [command], moment=reported(AIG, '11'))
        assert seen.sent == ['MKT SELL 11 AIG DAY for global [exit]']
        assert seen.working == [('AIG', 'MKT', 'SELL', 11.0, 'Submitted')]

    @pytest.mark.asyncio
    async def test_KEPT_only_the_reduction_of_the_race_goes_out(self, tmp_path):
        seen = await _observe(tmp_path, self.REQUIRED, ['close AIG --yes'], moment=reported(AIG, '5'))
        assert seen.calls == [('place_order_simple', 'SELL', 11.0)]
        assert seen.sent == ['MKT SELL 5 AIG DAY for global [exit]']
        assert seen.held == [('AIG', 5.0)]

    @pytest.mark.asyncio
    async def test_KEPT_the_stop_of_the_race_is_placed(self, tmp_path):
        seen = await _observe(tmp_path, self.REQUIRED, ['protect AIG --stop 70'], moment=reported(AIG, '11'))
        assert seen.sent == ['STP SELL 11 AIG stop 70 GTC [exit]']
        assert seen.working == [('AIG', 'STP', 'SELL', 11.0, 'Submitted')]
