from ib_async import TradeLogEntry
from ib_async.contract import Contract
from ib_async.objects import PnLSingle, PortfolioItem, Position
from ib_async.order import Order, OrderStatus, Trade
from ib_async.ticker import Ticker
from reactivex.abc import DisposableBase
from reactivex.disposable import Disposable
from reactivex.observer import Observer
from trader.common.ib_compat import account_money, is_inventory_listing_route, num, whole_market_route
from trader.common.logging_helper import setup_logging
from trader.common.orders_first import asked_for, ORDER
from trader.common.reactivex import SuccessFail, SuccessFailEnum
from trader.data.data_access import PortfolioSummary, SecurityDefinition
from trader.data.universe import Universe
from trader.messaging.clientserver import hold_until_done, RPCHandler, rpcmethod
from trader.objects import TickList, TradeLogSimple
from trader.trading import price_unit_registry
from trader.trading.strategy import StrategyConfig, StrategyState
from typing import List, Optional, Tuple, Union

import asyncio
import datetime as dt
import math
import reactivex.operators as ops
import time
import trader.trading.trading_runtime as runtime
import uuid


logging = setup_logging(module_name='trader_service_api')

def _routed(trader, contract):
    """Routable copy of a contract that is not one; any other value is returned AS IS.

    Two shapes are replaced:

    * ``exchange=''`` — a held contract as IB reports it; IB rejects
      market-data and order requests on it (321);
    * a US stock whose route is its LISTING exchange (``primaryExchange``
      empty or the same) — accepted by IB, and sent to that exchange directly
      instead of through SMART (see ``is_inventory_listing_route``). Under
      ib_async 3 this is the shape of every portfolio contract, so a ``close``
      built from the book would otherwise leave SMART; it is also the shape of
      a stored universe row for the home listing.

    A caller's contract object keeps its identity whenever it was already
    routable.
    """
    if isinstance(contract, Contract) and (
            not (contract.exchange or '').strip() or is_inventory_listing_route(contract)):
        return trader.routable_contract(contract)
    return contract


class TraderServiceApi(RPCHandler):
    def __init__(self, trader):
        self.trader: runtime.Trader = trader

    @staticmethod
    def _placement_deadline_s() -> float:
        from trader.trading.executioner import TradeExecutioner
        return TradeExecutioner.placement_deadline_s()

    # json can't encode Dict's with keys that aren't primitive and hashable
    # so we often have to convert to weird containers like List[Tuple]
    @rpcmethod
    def get_positions(self) -> list[Position]:
        return self.trader.get_positions()

    @rpcmethod
    async def get_pairs_held(self) -> list[Position]:
        """The currency pairs that are held, those that ``get_positions`` leaves out too (``Trader.pairs_held``). A read."""
        return await self.trader.pairs_held()

    @rpcmethod
    async def get_position_records(self) -> str:
        """Same precision and sorting as CLI positions, without importing
        the data stack in every short-lived consumer. Read IB on its loop,
        format the detached list in a worker.
        """
        pairs = await self.trader.pairs_held()
        positions = [row for row in self.trader.get_positions() if row.contract.secType != 'CASH'] + pairs

        def render():
            from trader.data.position_records import position_frame
            frame = position_frame(positions)
            if not frame.empty:
                frame.insert(0, '#', range(1, len(frame) + 1))
            return frame.to_json(orient='records', date_format='iso')

        return await asyncio.to_thread(render)

    @rpcmethod
    def get_portfolio(self) -> list[PortfolioItem]:
        return self.trader.client.ib.portfolio()

    @rpcmethod
    async def get_portfolio_summary(self) -> list[PortfolioSummary]:
        return await self.trader.get_portfolio_summary()

    @rpcmethod
    async def get_universes(self) -> dict[str, int]:
        def counts():
            return self.trader.universe_accessor.list_universes_count()

        return await asyncio.to_thread(counts)

    @rpcmethod
    def get_trades(self) -> dict[int, list[Trade]]:
        return self.trader.book.get_trades()

    @rpcmethod
    def get_working_trades(self) -> list[Trade]:
        """One current record per working identity, including uncertain orders."""
        rows = self.trader.book.working_orders(
            self.trader.ib_account, lambda trade: self.trader.ended_elsewhere(trade))
        # An open-order replay can supply an Order without contract/status.
        # Keep it visible. Never manufacture a symbol or a broker status.
        return [trade if trade is not None else Trade(
            contract=Contract(), order=order, orderStatus=OrderStatus(status='Unknown'))
                for order, trade in rows]

    @rpcmethod
    async def get_pending_proposal_count(self) -> int:
        """Use the service's database even for a host CLI beside Docker."""
        from trader.data.proposal_store import pending_count
        return await asyncio.to_thread(pending_count, self.trader.duckdb_path)

    @rpcmethod
    async def get_pending_proposal_value(self) -> float:
        """A fresh aggregate from the service's book, off the broker loop."""
        from trader.data.proposal_store import pending_value
        return await asyncio.to_thread(pending_value, self.trader.duckdb_path)

    @rpcmethod
    def get_trade_log(self) -> list[TradeLogSimple]:
        return self.trader.book.get_trade_log()

    @rpcmethod
    def get_orders(self) -> dict[int, list[Order]]:
        return self.trader.book.get_orders()

    @rpcmethod
    def get_pnl(self) -> list[PnLSingle]:
        return self.trader.get_pnl()

    @rpcmethod
    async def place_order_simple(
        self, contract: Contract,
        action: str,
        equity_amount: Optional[float],
        quantity: Optional[float],
        limit_price: Optional[float],
        market_order: bool = False,
        stop_loss_percentage: float = 0.0,
        algo_name: str = 'global',
        debug: bool = False,
        skip_risk_gate: bool = False,
        approver_key: str = '',
        client_intent_id: str = '',
        allow_overnight: bool = False,
        reduce_only: bool = False,
    ) -> SuccessFail[Trade]:
        # The placement deadline is counted from HERE, the handler's entry -
        # not from the moment the placement starts: with the approval
        # requirement on, an order sized from an amount waits for a quote
        # below (up to 17 s) before there is a placement to wait for, and
        # counted from its start the answer could come after the caller's own
        # 30 s RPC timeout (the owner's decision 16a of 2026-12-13).
        loop = asyncio.get_running_loop()
        entered = loop.time()
        # This order's one wait for the position picture has not begun (the
        # owner's answer A of 2026-12-16; see Trader._position_picture_behind).
        from trader.trading.trading_runtime import position_picture_wait_begins
        position_picture_wait_begins()
        # Position records carry exchange=''; IB rejects market-data and order
        # requests on that shape (321). Supply the routing venue at the boundary.
        contract = _routed(self.trader, contract)
        # todo: we'll have to make the cli async so we can subscribe to the trade
        # changes as orders get hit etc
        logging.debug('place_order_simple returns a submission receipt; executions require reconciliation')
        from trader.trading.trading_runtime import Action
        # Strict: any string not literally BUY/SELL must be refused, not silently
        # coerced. The old `'BUY' in action else SELL` turned a typo like 'BYU'
        # (or lowercase 'buy') into a live SELL.
        _a = str(action).strip().upper()
        if _a == 'BUY':
            act = Action.BUY
        elif _a == 'SELL':
            act = Action.SELL
        else:
            # Refused before the trader is asked: no intent is claimed, no
            # exit cancelled, no order reserved. The reply says so (BUG-182).
            return SuccessFail.never_sent(
                error=f'invalid action {action!r}: expected "BUY" or "SELL"')

        # skip_risk_gate is kept for wire compatibility but no longer trusted:
        # exemption is decided by asking the trader whether the order is
        # exit-class (reduces the live broker position), never by the flag.
        if skip_risk_gate:
            logging.warning(
                'place_order_simple: skip_risk_gate=True is deprecated and IGNORED — '
                'exit-class orders are detected server-side from the live broker position')

        # `debug` is kept for wire compatibility and does nothing (the
        # owner's decision 57 of 2026-12-13). It used to move a limit order's
        # price away from the market in the order builder; the builder no
        # longer takes it. The order is built, classified, gated and placed
        # exactly as the same request without the flag. It is still handed to
        # the Trader below, where nothing reads it: its value is part of the
        # durable intent's fingerprint, and a request claimed before the flag
        # was retired has to be the same intent when it is repeated.
        if debug:
            logging.warning(
                'place_order_simple: debug is retired and ignored: the order is built at '
                'the price asked for')

        # Proposal-approval gate: when require_proposal_approval is on in
        # trader.yaml, reject direct buy/sell that would INCREASE exposure.
        # Exit-class orders (closes — including close-all and resize deltas,
        # which only ever reduce positions) are exempt: a close must never be
        # blocked behind a proposal. All actionable *new* trades have to come
        # in via place_expressive_order, which the approve() path uses after
        # a proposal has been reviewed. Defensive against LLM loops / scripts
        # firing direct orders that weren't in a reviewed plan.
        #
        # The gate asks how much of the order OPENS exposure, not whether the
        # order is exit-class. Those differ for a position-crossing order, and
        # the difference was a live hole: exit-class is direction-aware and not
        # size-clamped, so a SELL 3 against 1 held classified as an exit and
        # the WHOLE order was exempted here — including the 2 shares that open
        # a short. Splitting the order downstream did not help, because this
        # gate had already waved it through. Found live 2026-07-27, after the
        # split itself was written. One resolver now answers for both.
        allow_open = True
        if getattr(self.trader, 'require_proposal_approval', False):
            # With the requirement on, this path never hands the server
            # authority to open - whatever the pre-check below concludes. The
            # pre-check reads the position ONCE, here; the server reads it
            # again under the account order lock, after the journal claim and
            # a quote wait, and places what reduces the position it finds
            # THERE. Forwarding True for "a pure reduction, as seen here" let
            # a close whose position had gone in between (its stop filled, a
            # second close landed) go out as an open with no approved
            # proposal, and let a request the pre-check cannot size - a
            # quantity of 0 / 0.0 / False / '' sent with an amount - through
            # to be sized from the amount and opened. The pre-check remains
            # an early refusal; it is no longer what withholds the authority.
            allow_open = False
            if quantity is None:
                if equity_amount is None:
                    # Neither a quantity nor an amount: the request has no
                    # size, and is refused for that - at once, in the words
                    # the executioner's order builder has always used and the
                    # same request gets where proposals are not required. It
                    # used to wait for a market-data quote first and was then
                    # answered "FX rate unavailable" on an account whose rate
                    # was there to be read (BUG-417). Nothing has been asked
                    # of anybody: no quote, no position, no order lock, no
                    # journal claim. (The SDK refuses such an order before it
                    # gets here; this is for a caller that goes round it.)
                    return SuccessFail.never_sent(error='equity_amount or quantity need to be specified')
                try:
                    if price_unit_registry.not_known(contract):
                        await self.trader._learn_the_price_unit(contract)
                    with asked_for(ORDER):
                        tick = await self.trader.client.get_snapshot(contract)
                    rate = self.trader.convert_notional(1.0, contract.currency)
                    if rate is None or rate <= 0 or equity_amount is None:
                        return SuccessFail.never_sent(error='Cannot size base-currency amount: FX rate unavailable')
                    sized = self.trader.executioner.helper_create_order(
                        contract, act, tick, equity_amount / rate, None, limit_price,
                        market_order, stop_loss_percentage, algo_name)
                    quantity = num(sized.order.totalQuantity)
                    equity_amount = None
                except Exception as ex:
                    return SuccessFail.never_sent(error=f'Cannot resolve order quantity: {ex}')
            def look():
                try:
                    return self.trader.split_for_order(contract, _a, quantity)
                except Exception as ex:
                    logging.warning(
                        'proposal gate: split check failed (%s) — treating as an open', ex)
                    return None

            plan = look()
            # The position picture (the owner's answer A of 2026-12-16).
            # This look is the one that refuses at the front door, and it is
            # made before the order lock: where the trader knows the picture
            # it was made on is incomplete or behind (the states are
            # Trader._position_picture_behind's: a fill of its own that the
            # broker has not yet reported as a position is one), the order
            # waits here, at most Trader.POSITION_PICTURE_WAIT_S in total,
            # and the look is taken again. In no such state nothing is
            # awaited and nothing is read. (A trader object that has no such
            # question - a stand-in - knows of no such state.)
            if (hasattr(self.trader, '_position_picture_behind')
                    and self.trader._position_picture_behind(contract) is True):
                await self.trader._wait_for_the_position_picture(contract)
                plan = look()
            if plan is None or plan.open_qty > 0:
                if plan is not None and plan.reduce_qty > 0:
                    # A flip: the reduction is a close and closes are never
                    # blocked behind a proposal, but the opening remainder is
                    # a new trade. Let the reduction through and refuse the
                    # remainder downstream, which leaves the caller flat.
                    allow_open = False
                    logging.warning(
                        'proposal gate: %s %s %s crosses zero — allowing the '
                        'reduction of %s, refusing the opening remainder of %s '
                        '(require_proposal_approval is true)',
                        _a, quantity, getattr(contract, 'symbol', '?'),
                        plan.reduce_qty, plan.open_qty)
                else:
                    # Said here, once, at WARNING: this refusal used to leave
                    # no line in the trader's log at all - the caller's reply
                    # was its only trace (BUG-349; the Trader's own refusal of
                    # the same kind says its line since fix unit C15). A log
                    # line and nothing else: the reply is the one it was, and
                    # no audit event is written (which refusals leave one, and
                    # where it may be written, is the owner's - decision 104).
                    # The position is stated as this handler knows it: by what
                    # its one look (the split above) made of the order. It is
                    # not read a second time for the line.
                    logging.warning(
                        'direct order refused before the trader was asked: %s %s %s (conId %s) may not '
                        'open (require_proposal_approval is true) and no share of it reduces the '
                        'position as read for this request (%s)',
                        _a, quantity, getattr(contract, 'symbol', '?'), getattr(contract, 'conId', '?'),
                        'the position could not be read, or the order not split against it' if plan is None
                        else f'against it {plan.reduce_qty} would reduce and {plan.open_qty} would open')
                    # The front-door refusal: the trader has not been asked,
                    # so nothing was sent - and the reply states it (BUG-182).
                    return SuccessFail.never_sent(
                        error=(
                            'Direct order rejected: require_proposal_approval is true. '
                            'New trades must go through propose → approve (see `mmr propose` '
                            'and `mmr approve`). Orders that reduce an existing position '
                            '(closes, resize trims) are exempt automatically.'
                            # One sentence for the caller who MEANT a reduction
                            # (BUG-177, the part that needs no decision). The
                            # server cannot tell the two states apart: nothing
                            # is held, or a fill of a moment ago has not been
                            # reported as a position yet (measured: 0.38 s
                            # after a fill a complete read did not list the
                            # holding). Nothing was filed for this request, so
                            # it can simply be asked again. It adds none of the
                            # words a caller files a reply by.
                            ' If this order was meant to reduce a position: the trader read none '
                            'that it reduces - the broker reports none for this account, or IB has '
                            'not reported it yet (in the moments after a fill); in that case repeat '
                            'the request as a new one.'
                        ),
                    )

        # `reduce_only` (what `mmr close` sends; the owner's decision 25 of
        # 2026-12-13): the request carries no authority to open, whatever
        # require_proposal_approval says. With the requirement off a close
        # was handed on free to open, so one whose position had gone by the
        # time the server read it under the order lock (its stop filled, a
        # second close landed) went on through the opening gates and, passing
        # them, opened the other side; one whose position had shrunk sent the
        # rest as an opening order (BUG-03). The server splits the order
        # under the lock as it splits every direct order: what reduces the
        # position it reads THERE is placed, an opening part is not sent, and
        # when no share reduces - flat, the other side, a position it cannot
        # read - nothing is sent.
        #
        # It can only WITHHOLD: any truthy value does, nothing here hands the
        # authority back, and with the requirement on it changes nothing (the
        # block above has withheld it already). No position is read for it
        # here - the split under the lock decides - and it is NOT passed on:
        # the Trader's signatures, and with them the fingerprint of every
        # intent, are what they were.
        if reduce_only:
            allow_open = False

        # A direct order is answered at its deadline, and its placement runs
        # on (the owner's decision 16a of 2026-12-13: "a direct order answers
        # UNKNOWN at its deadline"). The whole placement - the wait for the
        # account order lock and everything under it - used to be awaited
        # here BEFORE the bounded wait began, so the bound could never
        # expire: a close queued behind a stalled order was answered when
        # that order ended (measured: 59.9 s after it was asked for), and the
        # caller's own 30 s transport timeout was the only limit (BUG-67).
        #
        # The id the deadline's answer names. A caller that sent none gets the
        # one the Trader would have generated for it (`simple:<uuid>`,
        # _run_order_intent), generated here so that it is known when the
        # deadline passes - and only where the Trader would have generated
        # one: with a durable journal. A Trader without one runs the order
        # under no intent, and is handed none.
        if not client_intent_id and isinstance(getattr(self.trader, 'duckdb_path', None), str):
            client_intent_id = f'simple:{uuid.uuid4().hex}'

        def not_confirmed() -> str:
            # What the caller is told when the deadline passes and the
            # placement has not ended: the order may still be placed, it must
            # not be sent again, and where to look.
            return (f'UNKNOWN: order placement did not confirm within {self._placement_deadline_s():.0f}s; '
                    'the order MAY have been placed. Do not resend: reconcile with '
                    '`mmr orders`, `mmr trades` and `mmr reservations`'
                    + (f' (intent {client_intent_id})' if client_intent_id else ''))

        async def placed() -> SuccessFail:
            # The placement of the order and the reply it ends with: what
            # this handler did in its own body until it answered at a
            # deadline. It is run as a task (below) that the handler waits
            # for until the deadline and no longer; either way it runs to its
            # end, and the working exits the order cancelled are accounted
            # for here exactly as they were.
            task = asyncio.Event()
            disposable: DisposableBase = Disposable()
            result: Optional[SuccessFail] = None

            def on_next(trade: Trade):
                nonlocal result
                result = SuccessFail.success(obj=trade)
                task.set()

            def on_error(ex):
                nonlocal result
                # An exception with no text (asyncio.TimeoutError, a bare
                # RuntimeError()) used to leave here as a failure with an empty
                # error: `--json` printed "error": "". Its type name is the least
                # that can be said (BUG-183).
                text = str(ex)
                result = SuccessFail.fail(error=text if text.strip() else type(ex).__name__, exception=ex)
                task.set()

            def on_completed():
                task.set()

            observer = Observer(on_next=on_next, on_completed=on_completed, on_error=on_error)


            observable = await self.trader.place_order_simple(
                contract=contract,
                action=act,
                equity_amount=equity_amount,
                quantity=quantity,
                limit_price=limit_price,
                market_order=market_order,
                stop_loss_percentage=stop_loss_percentage,
                algo_name=algo_name,
                debug=debug,
                skip_risk_gate=skip_risk_gate,
                approver_key=approver_key,
                allow_open=allow_open,
                client_intent_id=client_intent_id,
                allow_overnight=bool(allow_overnight),
            )
            disposable = observable.pipe(ops.take(1)).subscribe(observer)

            # The bound is derived from the chokepoint's documented waits (own
            # reduction cancel 8s + broker receipt 8s + submission audit 5s, plus
            # slack) rather than a flat 10s that expired on placements which
            # then completed. It stays under the SDK's 30s RPC timeout.
            try:
                await asyncio.wait_for(task.wait(), timeout=self._placement_deadline_s())
            except asyncio.TimeoutError:
                if result is None:
                    result = SuccessFail.fail(error=not_confirmed())
            disposable.dispose()
            # The working exits reduction coordination cancelled for this order.
            # The trader accounts for them itself, under its own order lock, and
            # hands the outcome over on the observable: the list for a placed
            # order (it becomes the reply's warnings), an EMPTY list for a failed
            # one, whose error already carries the sentence about them. Reading
            # the executioner's record from here - after the lock has been
            # released - is kept only for a trader that handed nothing over: one
            # running without a durable journal, which cannot state that nothing
            # was sent, so that branch reports and never re-places.
            displaced = getattr(observable, 'displaced', None)
            if not isinstance(displaced, list):
                displaced = []
                executioner = getattr(self.trader, 'executioner', None)
                if executioner is not None and hasattr(executioner, 'pop_displaced'):
                    displaced = executioner.pop_displaced()
            # ... and whether the exit went out SMALLER than it was asked for,
            # because other working orders or an unconfirmed earlier send hold the
            # rest (BUG-206). Handed over by the trader in the same way, read
            # under its own order lock; a trader that hands nothing over (one
            # running without a durable journal) names no cut, and its record is
            # dropped when the next workflow takes the lock. It goes on the reply
            # of a PLACED order, as `cut` - a field of its own: `warnings` is
            # where cancelled exits are named, and the command line prints them
            # as "replaced". Nothing here can cost the reply.
            cuts = getattr(observable, 'cut', None)
            if (result is not None and result.is_success() and isinstance(cuts, list)
                    and cuts and all(isinstance(cut, dict) for cut in cuts)):
                result.cut = cuts
            # Which reading a request that contradicts itself got (it says
            # market and states a limit; a quantity of 0 with an amount - the
            # owner's decision 6 of 2026-12-13): on the reply of an order that
            # was PLACED, in whole or in part, as `notes`. The trader hands
            # the list over for such a request and for no other.
            request_notes = getattr(observable, 'request_notes', None)
            if (result is not None and result.is_success() and isinstance(request_notes, list)
                    and request_notes and all(isinstance(note, str) for note in request_notes)):
                result.notes = list(request_notes)
            # The one warning a PLACED direct order carries when the working exits it
            # cancelled could not be read or described (BUG-224).
            exits_not_listed = ('working exit order(s) may have been cancelled to make room for this order and '
                                'could not be listed: check `mmr orders`')
            if result is not None:
                if not result.is_success() and getattr(observable, 'not_submitted', False) is True:
                    # The trader's own statement: this intent reserved no broker
                    # order. It used to be lost here, where the failure is rebuilt
                    # from the observable's error (BUG-30).
                    result.not_submitted = True
                if displaced and result.is_success():
                    # Bookkeeping about an order that is AT THE BROKER: it must
                    # not cost the caller the reply. Describing the list was
                    # outside any guard; had it failed, a close that was placed
                    # would have been answered with an error, and might have been
                    # sent again (BUG-224).
                    try:
                        from trader.trading.executioner import describe_displaced
                        result.warnings = describe_displaced(displaced)
                        for line in result.warnings:
                            logging.warning('place_order_simple: %s', line)
                    except Exception as ex:
                        logging.error(
                            'place_order_simple: the order was placed; could not describe the working exits '
                            'it cancelled (%s: %s) - check `mmr orders`', type(ex).__name__, ex)
                        result.warnings = [exits_not_listed]
                elif result.is_success() and getattr(observable, 'displaced_unlisted', False) is True:
                    # The trader could not read the list at all (it has logged
                    # why): the same single warning.
                    result.warnings = [exits_not_listed]
                elif isinstance(displaced, list) and displaced:
                    # The order FAILED after coordination cancelled working exits
                    # to make room for it (a `close` displaces the operator's own
                    # stop). The failure used to say nothing about them: position
                    # still held, stop gone, operator not told (AUDIT B1.9).
                    # Reached only for a trader that handed nothing over (see
                    # above): its failures never carry not_submitted, so this
                    # reports the cancelled orders and re-places nothing. A trader
                    # with a durable journal has said it all in the error already
                    # and hands over an empty list.
                    # Accounting for them must never replace the failure itself.
                    symbol = getattr(contract, 'symbol', '?')
                    try:
                        note = await self.trader._account_for_displaced(
                            displaced, symbol, restore=bool(getattr(result, 'not_submitted', False)))
                    except Exception as ex:
                        logging.error('place_order_simple: could not account for displaced exits: %s', ex)
                        # The sentence names the orders, in the bracketed form of
                        # the others: this place holds the list and printed no
                        # ids (BUG-224). Reading an id cannot raise here: an
                        # entry that cannot be read is named '?'.
                        cancelled_ids = []
                        for item in displaced:
                            try:
                                cancelled_ids.append(getattr(item[1], 'orderId', '?'))
                            except Exception:
                                cancelled_ids.append('?')
                        note = (f' Working exit order(s) {cancelled_ids} were CANCELLED to make '
                                f'room for this placement and could not be accounted for '
                                f'({type(ex).__name__}: {ex}): check `mmr orders` '
                                f'and re-protect {symbol} if it is still held.')
                    base = str(result.error or result.exception or 'order placement failed').rstrip('.')
                    result.error = f'{base}.{note}'
                result.client_intent_id = getattr(observable, 'client_intent_id', client_intent_id)
                outcome = getattr(observable, 'execution_outcome', None)
                if outcome is not None:
                    result.execution_outcome = outcome
                    if outcome['opening']['status'] != 'SUBMITTED':
                        result.error = f"PARTIAL: reduction SUBMITTED; opening {outcome['opening']['status']}: {outcome['opening'].get('error', '')}"
            if result is None:
                # The placement ended and produced neither an order nor an error.
                # No path of the trader ends that way today; if one ever does, the
                # caller is not handed a failure without words (BUG-183). What
                # became of the order is not known here, and the reply says so: it
                # states nothing about what was sent and re-places nothing.
                intent = getattr(observable, 'client_intent_id', client_intent_id)
                result = SuccessFail.fail(error=(
                    'UNKNOWN: the placement ended without a result; the order MAY have been placed - '
                    'reconcile with `mmr orders`' + (f' (intent {intent})' if intent else '')))
                result.client_intent_id = intent
            return result

        def ended(finished) -> None:
            # One log line for a placement that ended AFTER its caller was
            # answered UNKNOWN at the deadline: WARNING when the order was
            # placed, ERROR when it was not. The reply has gone, so this line
            # is the only place that says what became of the order - and
            # which working exits it cancelled (they are the warnings of the
            # reply nobody was left to read, or part of the failure's own
            # sentence).
            head = (f"place_order_simple: the direct order {_a} "
                    f"{quantity if quantity is not None else f'amount {equity_amount}'} "
                    f"{getattr(contract, 'symbol', '?')} (conId {getattr(contract, 'conId', '?')}), answered "
                    f"UNKNOWN at its deadline ({f'intent {client_intent_id}' if client_intent_id else 'no intent id'}), "
                    f"has ENDED")
            try:
                if finished.cancelled():
                    logging.error('%s: its placement was CANCELLED before it finished - what it sent is not '
                                  'known here: check `mmr orders`', head)
                    return
                raised = finished.exception()
                if raised is not None:
                    logging.error('%s: its placement FAILED with %s: %s - check `mmr orders`',
                                  head, type(raised).__name__, raised)
                    return
                reply = finished.result()
                if reply.is_success():
                    cancelled = '; '.join(str(line) for line in (getattr(reply, 'warnings', None) or []))
                    # ... and the two other things that reply says about a
                    # PLACED order, which nobody was left to read either:
                    # that the exit went out SMALLER than it was asked for
                    # and which orders hold the rest (`cut`, BUG-206 - the
                    # head above names the size ASKED), and which reading a
                    # request that contradicts itself got (`notes`,
                    # decision 6). Words only; an order with neither is
                    # said exactly as it was.
                    #
                    # Guarded by themselves: these two are words ABOUT the
                    # order, and reading them must not cost the line the
                    # order's number, which it has always said. A record that
                    # cannot be said (never one the trader makes) is named as
                    # that, and the line is otherwise the one it was.
                    cut = notes = ''
                    try:
                        cut = '; '.join(str(record.get('line')) for record in (getattr(reply, 'cut', None) or [])
                                        if isinstance(record, dict) and record.get('line'))
                        notes = '; '.join(note for note in (getattr(reply, 'notes', None) or [])
                                          if isinstance(note, str))
                    except Exception as ex:
                        notes = (f'what its reply says about a cut or the reading it got could not be read here '
                                 f'({type(ex).__name__}) - check `mmr orders`')
                    logging.warning(
                        '%s: it was PLACED as order %s%s%s%s%s', head,
                        getattr(getattr(reply.obj, 'order', None), 'orderId', '?'),
                        f' ({reply.error})' if reply.error else '',
                        f'. Working exits: {cancelled}' if cancelled else '',
                        f'. Cut: {cut}' if cut else '',
                        f'. Notes: {notes}' if notes else '')
                else:
                    logging.error(
                        '%s: it was NOT placed as asked: %s%s', head, reply.error,
                        ' (the trader states that nothing was sent)'
                        if getattr(reply, 'not_submitted', False) is True else '')
            except Exception as ex:
                # A line about an order must not become an exception in the
                # event loop's callback handling, where nothing would say
                # which order.
                logging.error('%s: its outcome could not be read (%s: %s) - check `mmr orders`',
                              head, type(ex).__name__, ex)

        # The placement is a task of its own. Started EAGERLY (asyncio,
        # Python 3.12): it runs here and now, up to its first real wait - so
        # a direct order asks for the account order lock in the same step of
        # the event loop in which its request is handled, exactly as it did
        # when the handler awaited the placement itself. Scheduled the
        # ordinary way (ensure_future) it would begin one turn of the loop
        # later, and a request handled in between - an opening on the approve
        # path, say - would take the lock ahead of an exit that was asked for
        # before it.
        #
        # hold_until_done keeps a strong reference to it until it ends.
        # asyncio keeps only weak references to its tasks: once this handler
        # has answered and returned, a placement that waits on something
        # nobody else holds would be collected in the middle of an exit
        # ("Task was destroyed but it is pending").
        placement = hold_until_done(asyncio.Task(placed(), loop=loop, eager_start=True))
        # The placement has taken this order's wait for the position picture
        # with it (a task copies the context it is made in): nothing of it is
        # left behind in the context this handler was called in.
        position_picture_wait_begins()

        # asyncio.wait, never wait_for: wait_for CANCELS what it waited for,
        # and a placement cancelled at the deadline is an exit that queued for
        # the order lock and is then never sent. The placement is never
        # cancelled from here; it runs on under the lock rules it has always
        # run under, and is sent when its turn comes.
        remaining = max(0.0, self._placement_deadline_s() - (loop.time() - entered))
        finished, _still_running = await asyncio.wait({placement}, timeout=remaining)
        if not finished:
            placement.add_done_callback(ended)
            unanswered = SuccessFail.fail(error=not_confirmed())
            unanswered.client_intent_id = client_intent_id
            return unanswered
        # Ended in time: its own reply, as it always was (and its own
        # exception, if the Trader raised one).
        return placement.result()

    @rpcmethod
    def cancel_order(self, order_id: int) -> SuccessFail[Trade]:
        """Ask IB to cancel one order of this API client.

        Success means the request was written and ib_async answered with the
        order's Trade - also for an order that had already ended (`mmr
        to-market` requires that answer, and a locally finished status is not
        always the broker's last word); the caller reads the Trade's status
        for what happened. A cancel that was not made says why (BUG-234: the
        failure used to carry no text, "Cancel failed: None")."""
        order = self.trader.cancel_order(order_id)
        if order:
            answer = SuccessFail.success(order)
            if ended := self.trader.ended_by_the_cancel_of(order_id):
                answer.warnings = ended
            return answer
        else:
            return SuccessFail.fail(error=self.trader.cancel_not_made(order_id))

    @rpcmethod
    def cancel_all(self) -> SuccessFail[list[int]]:
        return self.trader.cancel_all()

    @rpcmethod
    async def get_snapshot(self, contract: Contract, delayed: bool) -> Ticker:
        # Position records carry exchange=''; IB rejects market-data and order
        # requests on that shape (321). Supply the routing venue at the boundary.
        contract = _routed(self.trader, contract)
        return await self.trader.client.get_snapshot(contract=contract, delayed=delayed)

    @rpcmethod
    async def get_order_fees(self, order_ids: list[int]) -> dict:
        """What IBKR charged for these orders of this service, by order (``Trader.fees_of_orders``). A read."""
        return await self.trader.fees_of_orders(order_ids)

    @rpcmethod
    async def get_opening_quote(self, contract: Contract) -> dict:
        """The quote of ``contract`` and whether an OPENING may be sized or
        valued on it, judged by this service (``Trader.opening_quote``; owner
        decision 7). A read: ``MMR.approve`` asks it before it turns an
        amount into shares for an entry that does not reduce a position, and
        ``MMR.to_market`` before it cancels an order whose market replacement
        would open. Routed like ``get_snapshot``."""
        contract = _routed(self.trader, contract)
        return await self.trader.opening_quote(contract)

    @rpcmethod
    async def get_price_steps(self, contract: Contract) -> dict:
        """Which prices the instrument has, by IBKR's schedule: ``{'steps': [[from, step], ...], 'magnifier': n}``, or ``{'why'}``
        that is not known (``Trader.price_steps``). ``MMR.propose`` asks it for an opening that states prices, and the
        command line after IBKR has refused one. No order waits for it."""
        return await self.trader.price_steps(_routed(self.trader, contract))

    @rpcmethod
    async def get_market_depth(self, contract: Contract, num_rows: int = 5, is_smart_depth: bool = False) -> dict:
        # Position records carry exchange=''; IB rejects market-data and order
        # requests on that shape (321). Supply the routing venue at the boundary.
        contract = _routed(self.trader, contract)
        return await self.trader.get_market_depth(contract, num_rows, is_smart_depth)

    @rpcmethod
    def publish_contract(self, contract: Contract, delayed: bool) -> bool:
        self.trader.publish_contract(contract, delayed)
        return True

    @rpcmethod
    def view_contract(self, contract: Contract, delayed: bool, viewer: str) -> float:
        return self.trader.view_contract(contract, delayed, viewer)

    @rpcmethod
    def release_view(self, con_id: int, viewer: str) -> bool:
        self.trader.release_view(con_id, viewer)
        return True

    @rpcmethod
    def get_published_contracts(self) -> list[int]:
        return list(self.trader.zmq_pubsub_contracts.keys())

    @rpcmethod
    def get_unique_client_id(self) -> int:
        return self.trader.get_unique_client_id()

    @rpcmethod
    async def resolve_contract(self, contract: Contract) -> list[SecurityDefinition]:
        with asked_for(ORDER):                               # it may be the first thing that a sale waits for
            return await self.trader.resolve_contract(contract)

    @rpcmethod
    async def resolve_symbol(
        self,
        symbol: Union[str, int],
        exchange: str = '',
        universe: str = '',
        sec_type: str = ''
    ) -> list[SecurityDefinition]:
        return await self.trader.resolve_symbol(symbol, exchange, universe, sec_type)

    @rpcmethod
    async def resolve_universe(
        self,
        symbol: Union[str, int],
        exchange: str,
        universe: str,
        sec_type: str,
    ) -> list[tuple[str, SecurityDefinition]]:
        return await self.trader.resolve_universe(symbol, exchange, universe, sec_type)

    @rpcmethod
    def release_client_id(self, client_id: int) -> bool:
        self.trader.release_client_id(client_id)
        return True

    @rpcmethod
    async def get_shortable_shares(self, contract: Contract) -> float:
        return await self.trader.get_shortable_shares(contract)

    @rpcmethod
    async def get_strategies(self) -> SuccessFail[list[StrategyConfig]]:
        return await self.trader.get_strategies()

    @rpcmethod
    async def enable_strategy(self, name: str) -> SuccessFail[StrategyState]:
        return await self.trader.enable_strategy(name)

    @rpcmethod
    async def disable_strategy(self, name: str) -> SuccessFail[StrategyState]:
        return await self.trader.disable_strategy(name)

    @rpcmethod
    async def reload_strategies(self, recheck_arming: bool = False) -> SuccessFail[list[StrategyConfig]]:
        # Owner decision 49: ``recheck_arming`` marks the operator's own
        # reload; it is passed on only when it is True.
        if recheck_arming is True:
            return await self.trader.reload_strategies(recheck_arming=True)
        return await self.trader.reload_strategies()

    @rpcmethod
    async def adopt_legacy_holding(self, strategy: str, conid: int,
                                   avg_cost: Optional[float] = None) -> SuccessFail[dict]:
        """Operator-attested ownership for a holding attributed before ownership
        epochs; forwarded to strategy_service like enable/disable/reload."""
        return await self.trader.adopt_legacy_holding(strategy, int(conid), avg_cost)

    @rpcmethod
    async def list_execution_intents(self, strategy: Optional[str] = None, conid: Optional[int] = None,
                                     active_only: bool = True) -> list[dict]:
        """Executor intents from strategy_service's journal; forwarded like
        adopt_legacy_holding. Raises ConnectionError when strategy_service is
        unreachable (a list has no failure channel)."""
        return await self.trader.list_execution_intents(
            strategy, None if conid is None else int(conid), bool(active_only))

    @rpcmethod
    async def list_strategy_holdings(self, conid: Optional[int] = None) -> list[dict]:
        """Holdings the strategy executor attributes to a strategy; forwarded to
        strategy_service. Raises ConnectionError when it is unreachable."""
        return await self.trader.list_strategy_holdings(None if conid is None else int(conid))

    @rpcmethod
    async def close_strategy_holding(self, strategy: str, conid: int, reason: str = '') -> SuccessFail[dict]:
        """An operator's close of a strategy holding, carried out by the
        strategy's executor; forwarded to strategy_service like adopt."""
        return await self.trader.close_strategy_holding(str(strategy), int(conid), str(reason or ''))

    @rpcmethod
    async def resolve_execution_intent(self, intent_id: str, reason: str,
                                       stop_filled: Optional[float] = None) -> SuccessFail[dict]:
        """Operator resolution of an executor intent with no broker evidence;
        forwarded to strategy_service like adopt_legacy_holding. ``stop_filled``
        (the release of a stop the broker has not reported on this connection)
        is forwarded only when it was stated."""
        if stop_filled is None:
            return await self.trader.resolve_execution_intent(str(intent_id), str(reason))
        return await self.trader.resolve_execution_intent(str(intent_id), str(reason), stop_filled=stop_filled)

    # -- operator reconciliation tools -----------------------------------------
    # Every DEFERRED exit and every refused open needs a human path out. None
    # of these is ever invoked automatically; the settle/acknowledge calls
    # require a reason and leave a durable audit record.

    @rpcmethod
    async def list_order_reservations(self, account: Optional[str] = None,
                                      include_settled: bool = False) -> list[dict]:
        """The physical reservation ledger with, per row, the matching tracker
        observation (or None) and whether it currently blocks reductions."""
        return await self.trader.list_order_reservations(account, bool(include_settled))

    @rpcmethod
    async def settle_order_reservation(self, intent_id: str, client_id: int, order_id: int,
                                       reason: str) -> dict:
        """Explicit operator settlement of a reservation with no broker
        observation. Refused while a live observation matches the identity."""
        return await self.trader.settle_order_reservation(str(intent_id), int(client_id), int(order_id), str(reason))

    @rpcmethod
    def restore_marker_status(self) -> dict:
        """Whether a restore-time BROKER_RECONCILIATION_REQUIRED marker is
        refusing opens, and what it records."""
        return self.trader.restore_marker_status()

    @rpcmethod
    async def acknowledge_restore_marker(self, reason: str) -> dict:
        """Deliberate operator acknowledgment of the restore marker after
        reviewing a complete broker snapshot; re-enables opens."""
        return await self.trader.acknowledge_restore_marker(str(reason))

    @rpcmethod
    def get_status(self) -> dict:
        # Trader.status() caches connection diagnostics. Count the book now
        # without mutating that shared cache or transferring trade history.
        return dict(self.trader.status(), open_orders=self.trader.book.get_open_order_count(
            self.trader.ib_account, lambda trade: self.trader.ended_elsewhere(trade)))

    @rpcmethod
    async def ping_ib(self) -> dict:
        """Live IB round-trip — the honest socket-liveness probe. Unlike
        get_status()'s cached flags, this fails loudly on a half-open
        socket (see Trader.ping_ib)."""
        return await self.trader.ping_ib()

    @rpcmethod
    async def scanner_data(
        self,
        scan_code: str = 'TOP_PERC_GAIN',
        instrument: str = 'STK',
        location_code: str = 'STK.US.MAJOR',
        num_rows: int = 20,
        above_price: float = 0.0,
        above_volume: int = 0,
        market_cap_above: float = 0.0,
    ) -> list[dict]:
        return await self.trader.scanner_data(
            scan_code=scan_code,
            instrument=instrument,
            location_code=location_code,
            num_rows=num_rows,
            above_price=above_price,
            above_volume=above_volume,
            market_cap_above=market_cap_above,
        )

    @rpcmethod
    def diagnose_portfolio_feed(self) -> dict:
        """Dump raw IB portfolio/positions per managed account. Used to
        diagnose "status shows margin used but positions=0"."""
        return self.trader.diagnose_portfolio_feed()

    @rpcmethod
    async def scanner_locations(self) -> list[dict]:
        """Diagnostic: list every location code this account is
        authorised to scan. If your target (e.g. ``STK.AU.ASX``) isn't
        in the result, the string is wrong or the subscription is
        missing — error 162 would follow any scan against it."""
        return await self.trader.scanner_locations()

    @rpcmethod
    async def get_snapshots_batch(self, contracts: list, delayed: bool = False, quote_only: bool = False, why: bool = False) -> list[dict]:
        contracts = [_routed(self.trader, c) for c in (contracts or [])]
        return await self.trader.get_snapshots_batch(contracts, delayed, *((True,) if quote_only else ()), **({'why': True} if why else {}))

    @rpcmethod
    async def get_history_bars(self, contract: Contract, duration: str = '60 D', bar_size: str = '1 day') -> list[dict]:
        return await self.trader.get_history_bars(contract, duration, bar_size)

    @rpcmethod
    async def get_recent(self, contract: Contract, seconds: float, what: str = 'TRADES', bar_size: str = '', duration: str = '') -> dict:
        """The last ``seconds`` of an instrument as IB has them now, bars or ticks (``IBAIORx.get_recent``). A read: nothing is
        stored. Of a US stock the whole market, not its listing exchange alone."""
        return await self.trader.get_recent(whole_market_route(_routed(self.trader, contract)), seconds, what, bar_size, duration)

    @rpcmethod
    async def get_glance(self, contracts: list) -> list[dict]:
        """What `mmr glance` is made of, for up to twelve instruments at once (``IBAIORx.get_glance``). A read: nothing is stored."""
        if len(contracts or []) > 12:
            raise ValueError('at most twelve instruments at once')
        return await self.trader.get_glance([whole_market_route(_routed(self.trader, contract)) for contract in contracts or []])

    @rpcmethod
    async def get_news_headlines(self, conId: int, provider_codes: str = '',
                                  total_results: int = 5) -> list[dict]:
        return await self.trader.get_news_headlines(conId, provider_codes, total_results)

    @rpcmethod
    async def place_expressive_order(
        self,
        contract: Contract,
        action: str,
        quantity: float,
        execution_spec: dict,
        algo_name: str = 'proposal',
        approver_key: str = '',
        client_intent_id: str = '',
        proposal_id: Optional[int] = None,
    ) -> SuccessFail[list[Trade]]:
        """Place an order with full execution specification (brackets, trailing stops, etc.)."""
        # Position records carry exchange=''; IB rejects market-data and order
        # requests on that shape (321). Supply the routing venue at the boundary.
        contract = _routed(self.trader, contract)
        # This order's one wait for the position picture has not begun (the
        # owner's answer A of 2026-12-16).
        from trader.trading.trading_runtime import position_picture_wait_begins
        position_picture_wait_begins()
        allow_open = True
        # Why the trader may open nothing for a request the match authorises
        # (a proposal named by something that is not exactly an int); ''
        # for every other request.
        opening_withheld = ''
        if getattr(self.trader, 'require_proposal_approval', False):
            # Passing an execution-spec dict is not evidence of review. The
            # server reads the approved row and compares the exact wire intent.
            allow_open = False
            reason = 'an approved proposal ID is required'
            if proposal_id is not None:
                try:
                    from trader.data.proposal_store import ProposalStore
                    from trader.trading import proposal_authorization as authorization
                    # The store is BUILT in a worker thread, like the read
                    # that follows. Its constructor is a DDL transaction on
                    # the shared DuckDB file: made on this event loop, it
                    # stood still - and with it every fill, every RPC and
                    # every other order - for as long as another process
                    # held the file (BUG-93; owner decision 16a of
                    # 2026-12-13).
                    store = await asyncio.to_thread(lambda: ProposalStore(self.trader.duckdb_path))
                    proposal = await asyncio.to_thread(store.get, proposal_id)
                    # The decision itself is pure and lives in
                    # trader.trading.proposal_authorization: where the request
                    # and the row agree, whether the size is the approved one,
                    # and whether that authorises an opening. This handler
                    # reads the row, asks the broker for a price when the size
                    # depends on one, and judges the age.
                    compared = authorization.compare(
                        proposal, proposal_id, contract, action, quantity, execution_spec,
                        algo_name, client_intent_id)
                    if compared.could_not_verify is not None:
                        # The request agreed with the row in everything up to a
                        # condition that could not be evaluated - a contract
                        # that is not one, a quantity that is not a number.
                        # Written here as one `and` chain, the comparison
                        # raised at that condition; so does this, and the
                        # answer below is the one it always was.
                        raise compared.could_not_verify
                    base_value = None
                    if proposal is not None and authorization.budget_valuation_needed(compared):
                        # Amount is an account-base budget. sdk.approve sized
                        # the quantity as whole shares of amount at ITS last-
                        # trade snapshot; re-derive that figure at the same
                        # anchor (last first, no client limit pushing it up)
                        # and allow for the price moving between the two
                        # independent snapshots. Valuing at the marketable
                        # side with zero tolerance refused every amount-sized
                        # open on any positive spread and failed the proposal.
                        await self.trader._learn_the_price_of_a_pair(contract, action)
                        async with self.trader._priced_by_its_pair(contract, action, ahead=True):
                            base, evaluable = await self.trader._tier_notional(
                                contract, action, quantity, proposal.execution.order_type,
                                proposal.execution.limit_price, target_currency='BASE',
                                anchor='last', limit_pushes_up=False)
                        base_value = authorization.BaseValue(base, evaluable)
                    sized = authorization.sized_as_approved(compared, base_value)
                    # The match alone. The age of the proposal is judged below,
                    # after allow_open has been assigned from the match - as it
                    # was before the decision moved out of this handler.
                    #
                    # `and sized`: what is assigned, and forwarded as allow_open,
                    # is the size verdict ITSELF, as it was when the comparison
                    # was written here (`matches = float(proposal.quantity) ==
                    # quantity`). For a quantity the wire delivered as a numpy
                    # number that verdict is np.True_, not True, and the
                    # placement path hashes allow_open into the durable intent
                    # fingerprint: a bare True here would make the retry of an
                    # intent claimed before this change "another payload".
                    matches = authorization.proposal_authorizes(compared.agreement, sized, expired=False) and sized
                    allow_open = matches
                    reason = 'proposal is not APPROVED or does not match the exact submitted contract, quantity and execution'
                    if matches and proposal is not None:
                        # A proposal's prices and sizing describe the moment it
                        # was written; past proposal_ttl_hours it may not OPEN.
                        from trader.data.proposal_expiry import describe_ttl, is_expired
                        # Read by plain attribute access, inside this block:
                        # an age limit that cannot be read authorises nothing.
                        # With a fallback of None here, a trader object with
                        # no such attribute read as "proposals never expire",
                        # and an approved proposal of any age opened (BUG-350;
                        # the constructor always sets it, so no running trader
                        # is such an object). Now it lands in the arm below:
                        # the authority to open is withheld and a reduction is
                        # still forwarded. An explicit "off" - 0 hours, held
                        # as None - keeps its meaning.
                        ttl = self.trader.proposal_ttl
                        if not authorization.proposal_authorizes(
                                compared.agreement, sized,
                                expired=is_expired(proposal.created_at, dt.datetime.now(), ttl)):
                            allow_open = False
                            reason = (f'proposal #{proposal_id} is older than proposal_ttl_hours '
                                      f'({describe_ttl(ttl)}; created {proposal.created_at}) — '
                                      f're-propose with current prices')
                except Exception as ex:
                    # A verification that did not finish authorises nothing,
                    # wherever it stopped. allow_open is assigned from the
                    # match BEFORE the age is judged, so without this line an
                    # exception raised while judging the age (a time to live
                    # that is not a timedelta, a creation time that is not a
                    # datetime) left the opening authorised and only reworded
                    # the reason. A reduction is still forwarded below.
                    allow_open = False
                    reason = f'approved proposal could not be verified: {ex}'
                if type(proposal_id) is not int:
                    # The proposal that authorises an opening is named by
                    # exactly an int, and by nothing else: the store answers
                    # row 7 for 7.0, '7', ' 7 ' and True alike, and the
                    # idempotency key the match expects is derived from the id
                    # AS THE REQUEST SPELLS IT ('proposal:7.0',
                    # 'proposal:True'), so one approval authorised one opening
                    # per spelling of its number (BUG-123; owner decision 69
                    # of 2026-12-13). Not isinstance: True is an int to
                    # isinstance. Not int(): that is the conversion the store
                    # already made.
                    #
                    # The rule is about OPENINGS, and what this handler knows
                    # here is not whether the order is one: its own look at
                    # the position, below, is made before the order lock, and
                    # reads no reduction where the look under the lock finds
                    # one (the broker reports a position after the execution
                    # that made it; a position read fails). So the id is not
                    # judged on that look. A request the match would have
                    # authorised is handed to the trader exactly as it always
                    # was - the same call, the same allow_open, the same
                    # durable intent - and with it the sentence below: the
                    # trader refuses, under the lock, the part it READS as
                    # opening, and places every part that is an exit as it
                    # did. A request the match does not authorise is answered
                    # as it always was (a reduction this handler reads is
                    # forwarded; anything else is refused before the trader is
                    # asked), in this rule's words.
                    reason = f'the proposal id must be an integer, got {type(proposal_id).__name__}'
                    if allow_open:
                        opening_withheld = reason
            if not allow_open:
                logging.warning('proposal authorization refused opening remainder: %s', reason)
                plan = self.trader.split_for_order(contract, action, quantity)
                # The position picture (the owner's answer A of 2026-12-16):
                # this look refuses before the trader is asked, and is made
                # before the order lock. Where the trader knows the picture
                # it was made on is incomplete or behind, the order waits
                # here - at most Trader.POSITION_PICTURE_WAIT_S in total -
                # and the look is taken again. In no such state nothing is
                # awaited and nothing is read.
                # (A stand-in for the trader has no such question.)
                if (hasattr(self.trader, '_position_picture_behind')
                        and self.trader._position_picture_behind(contract) is True):
                    await self.trader._wait_for_the_position_picture(contract)
                    plan = self.trader.split_for_order(contract, action, quantity)
                if plan.reduce_qty <= 0:
                    # Refused before the trader is asked: no intent claimed,
                    # no exit cancelled, no order reserved (BUG-182).
                    return SuccessFail.never_sent(error=f'Opening authorization refused: {reason}')
            elif opening_withheld:
                logging.warning('proposal authorization refused opening remainder: %s', reason)
        # Owner decision 4 of 2026-12-13: "after an IB rejection on an operator
        # command the cancelled exits are put back no larger than the live
        # position ... executor and emergency closes only report". The door is
        # told by the order's OWNER name - the operator class ('', global,
        # proposal, manual) is the operator's `approve`; a strategy's name is
        # the executor's - and never by a word of any reply. Stated AROUND
        # the call, not in it: what is handed to the trader is what it was,
        # so no intent fingerprint changes; nothing is added to the wire; and
        # the emergency close below states nothing.
        from trader.trading.trading_runtime import put_back_on_rejection
        with put_back_on_rejection(algo_name):
            result = await self.trader.place_expressive_order(
                contract=contract,
                action=action,
                quantity=quantity,
                execution_spec=execution_spec,
                algo_name=algo_name,
                approver_key=approver_key,
                client_intent_id=client_intent_id,
                allow_open=allow_open,
                # Stated only for a request that carries it: every other request
                # reaches the trader with the arguments it always had.
                **({'opening_withheld': opening_withheld} if opening_withheld else {}),
            )
        return result

    @rpcmethod
    async def execution_snapshot(self, intent_id: str = '', order_ids: Optional[list[int]] = None) -> dict:
        return await self.trader.execution_snapshot(intent_id, order_ids)

    @rpcmethod
    async def resize_position(self, contract: Contract, target_quantity: float,
                              client_intent_id: str = '') -> SuccessFail:
        # Position records carry exchange=''; IB rejects market-data and order
        # requests on that shape (321). Supply the routing venue at the boundary.
        contract = _routed(self.trader, contract)
        from trader.trading.trading_runtime import position_picture_wait_begins
        position_picture_wait_begins()              # this order's one wait for the position picture has not begun
        return await self.trader.resize_position(contract, target_quantity, client_intent_id)

    @rpcmethod
    async def emergency_close_position(self, con_id: int, quantity: float,
                                       strategy_name: str, client_intent_id: str) -> SuccessFail:
        """Reduction-only recovery path independent of proposal storage."""
        if type(con_id) is not int or con_id <= 0 or not math.isfinite(quantity) or quantity <= 0:
            return SuccessFail.never_sent(error='emergency close requires exact conId and finite positive quantity')
        # The position picture (the owner's answer A of 2026-12-16): the read
        # below sizes this close and can refuse it, and is made before the
        # order lock. Where the trader knows that read is behind - right
        # after a fill of this service's own that the broker has not yet
        # reported as a position - the close waits here for it, at most
        # Trader.POSITION_PICTURE_WAIT_S, and is then read as before. In no
        # such state nothing is awaited.
        from trader.trading.trading_runtime import position_picture_wait_begins
        position_picture_wait_begins()
        # (A stand-in for the trader has no such question.)
        if (hasattr(self.trader, '_position_picture_behind')
                and self.trader._position_picture_behind(con_id) is True):
            await self.trader._wait_for_the_position_picture(con_id)
        positions = self.trader.get_positions()
        matching = [p for p in positions if p.contract.conId == con_id and p.account == self.trader.ib_account]
        held = sum(num(p.position) for p in matching)
        if not matching or not math.isfinite(held) or held == 0:
            return SuccessFail.never_sent(error='emergency close has no confirmed broker inventory')
        # A position record is not order-routable as IB reports it: a blank
        # exchange is rejected (error 321, and the executor would retry the
        # same shape forever), and a US stock's listing exchange in `exchange`
        # sends the close there directly instead of through SMART.
        contract = self.trader.routable_contract(matching[0].contract)
        return await self.trader.place_expressive_order(
            contract, 'SELL' if held > 0 else 'BUY', min(quantity, abs(held)),
            {'order_type': 'MARKET'}, algo_name=strategy_name, allow_open=False,
            client_intent_id=client_intent_id)

    @rpcmethod
    async def place_standalone_order(
        self,
        contract: Contract,
        action: str,
        quantity: float,
        order_type: str,
        aux_price: float = 0,
        limit_price: float = 0,
        trailing_percent: float = 0,
        tif: str = 'GTC',
        outside_rth: bool = True,
        order_ref: str = '',
        client_intent_id: str = '',
        oca_group: str = '',
    ) -> SuccessFail[Trade]:
        """Place a standalone protective order (stop, trailing stop, limit)."""
        # Position records carry exchange=''; IB rejects market-data and order
        # requests on that shape (321). Supply the routing venue at the boundary.
        contract = _routed(self.trader, contract)
        from trader.trading.trading_runtime import position_picture_wait_begins
        position_picture_wait_begins()              # this order's one wait for the position picture has not begun
        return await self.trader.place_standalone_order(
            contract=contract,
            action=action,
            quantity=quantity,
            order_type=order_type,
            aux_price=aux_price,
            limit_price=limit_price,
            trailing_percent=trailing_percent,
            tif=tif,
            outside_rth=outside_rth,
            order_ref=order_ref,
            client_intent_id=client_intent_id,
            **({'oca_group': oca_group} if oca_group else {}),
        )

    @rpcmethod
    async def check_order_margin(
        self,
        contract: Contract,
        order: Order,
    ) -> dict:
        """Simulate order to get margin impact without placing it."""
        # Position records carry exchange=''; IB rejects market-data and order
        # requests on that shape (321). Supply the routing venue at the boundary.
        contract = _routed(self.trader, contract)
        return await self.trader.check_order_margin(contract, order)

    @rpcmethod
    def get_risk_limits(self) -> dict:
        """Return current risk gate limits."""
        from dataclasses import asdict
        return asdict(self.trader.risk_gate.limits)

    @rpcmethod
    def set_risk_limits(self, **kwargs) -> dict:
        """Update risk gate limits. Only provided fields are changed."""
        from dataclasses import asdict
        from trader.trading.risk_gate import coerce_limit
        limits = self.trader.risk_gate.limits
        # Validate EVERYTHING before changing anything: a NaN used to convert
        # cleanly and switch the check off (every comparison with NaN is False).
        changes = {key: coerce_limit(key, value) for key, value in kwargs.items()}
        before = asdict(limits)
        for key, value in changes.items():
            setattr(limits, key, value)
        if changes:
            logging.warning(
                'risk limits changed at runtime (NOT persisted — trader.yaml wins on the '
                'next restart): %s', {k: (before[k], v) for k, v in changes.items()})
        return asdict(limits)

    @rpcmethod
    async def get_ib_account(self) -> str:
        return self.trader.ib_account

    @rpcmethod
    def get_trading_identity(self) -> dict:
        """``{account, paper_account, mode, boot_id}``: the account this
        trader is pinned to, whether it is a paper account, its own mode and
        its boot id. Read-only; the strategy executor asks it before each
        opening (Trader.trading_identity)."""
        return self.trader.trading_identity()

    @rpcmethod
    def debug_raw_account_values(self) -> list:
        """Every AccountValue row the service currently holds (all tags, all
        currencies, all accounts). Diagnostic — used to see whether IB is
        streaming per-currency cash into this connection."""
        return [
            {'account': v.account, 'tag': v.tag, 'currency': v.currency, 'value': v.value, 'modelCode': getattr(v, 'modelCode', '')}
            for v in self.trader.client.ib.accountValues()
        ]

    @rpcmethod
    async def reconcile_with_broker(self) -> dict:
        """Report-only broker-truth reconciliation (proposals + positions vs IB)."""
        return await self.trader.reconcile_with_broker()

    @rpcmethod
    def get_fx_rates(self) -> dict:
        """Return per-currency FX multipliers to the account's BASE currency.

        IB reports an ``ExchangeRate`` row per currency in ``accountValues()``;
        the multiplier converts an amount in that currency to base:
        ``base_amount = local_amount * rate``. The base currency itself maps to
        1.0. Used to normalise per-position marketValue (reported in the
        instrument's own currency) before summing against base-currency figures
        like NetLiquidation — otherwise a USD position in a CAD account is
        mis-weighted by the ~1.4x FX factor.
        """
        return self.trader.fx_rates_to_base()

    @rpcmethod
    async def get_opening_rate(self, currency: str, contract: Optional[Contract] = None, action: str = '') -> dict:
        """What one unit of ``currency`` is worth in the account's currency for an OPENING: the rate the account
        states, else IB's last price of the pair (``Trader.rate_for_an_opening``), which is told for an order on
        ``contract`` only while this service knows that it opens. A read; an exit never asks it."""
        return await self.trader.rate_for_an_opening(currency, contract, action)

    @rpcmethod
    def get_account_values(self) -> dict:
        """Return key account values (cash, net liquidation, buying power, etc.).

        Scoped to the configured ``ib_account``. When the login manages
        multiple accounts (e.g. an advisor/master + client sub-accounts),
        ``ib.accountValues()`` returns rows for *all* of them; without an
        account filter the per-tag dict would be clobbered last-wins and
        could surface a different account's balances (the master's
        aggregate, say) under our account's label. Pin to ``ib_account``
        so the numbers always match the account we actually trade.
        """
        vals = self.trader.client.ib.accountValues()
        keys = {
            'TotalCashValue', 'NetLiquidation', 'AvailableFunds',
            'BuyingPower', 'GrossPositionValue', 'MaintMarginReq',
            'InitMarginReq', 'ExcessLiquidity', 'Cushion',
            'FullInitMarginReq', 'FullMaintMarginReq',
            'DayTradesRemaining',
        }
        active_account = self.trader.ib_account
        if not active_account:
            managed = self.trader.client.ib.managedAccounts() or []
            active_account = managed[0] if managed else None
        result = {}
        for v in vals:
            if v.tag not in keys or v.currency == 'BASE':
                continue
            # Only accept rows for the configured account. If we couldn't
            # determine one (no ib_account, no managed accounts), fall back
            # to unfiltered behaviour rather than returning nothing.
            if active_account and v.account and v.account != active_account:
                continue
            result[v.tag] = {'value': v.value, 'currency': v.currency}
        return result

    @rpcmethod
    def get_account_cash_by_currency(self) -> dict:
        """Per-currency cash ledger for the configured account.

        trader_service already holds the ``reqAccountUpdates`` subscription,
        so ``accountValues()`` carries the per-currency ``CashBalance`` and
        ``ExchangeRate`` rows. A second ad-hoc IB client can't obtain these
        — ``reqAccountUpdates`` is single-subscriber per account and the
        service owns it — which is why this read lives on the service.

        Scoped to ``ib_account`` exactly like ``get_account_values`` so a
        multi-account (advisor/master) login never leaks another account's
        cash. Returns::

            {
              'account': 'U11111111',
              'base_currency': 'CAD',
              'currencies': {
                'AUD': {'cash': 3100.0, 'exchange_rate': 0.9, 'base_value': 2790.0},
                'CAD': {'cash': 3100.0, 'exchange_rate': 1.0, 'base_value': 3100.0},
                'USD': {'cash': 3100.0, 'exchange_rate': 1.36, 'base_value': 4216.0},
              },
              'total_base_value': 10106.0,
              'total_partial': False,
            }

        ``exchange_rate`` / ``base_value`` are ``None`` when IB didn't supply
        a rate for that currency. Such a currency is left out of
        ``total_base_value``, and ``total_partial`` is then True: the total is
        the currencies that could be valued, not the account's cash.

        Every rate is the one the trader itself believes
        (``Trader.fx_rates_to_base``, the order path's reader), so this view
        and the order path cannot disagree: a rate row that holds IBKR's "no
        value" marker, not-a-number, a zero or a negative is no rate, and the
        currency has the rate of its other tag form or none. Read here with a
        bare ``float()``, the marker was an exchange rate of 2,147,483,647
        and 5,000 USD a base value of 10,737,418,235,000 (BUG-401). The cash
        rows are read with ``ib_compat.account_money`` for the same reason: a
        row that carries no number gives no cash figure. A zero and a
        negative ARE cash figures (a debit balance).
        """
        active_account = self.trader.ib_account
        if not active_account:
            managed = self.trader.client.ib.managedAccounts() or []
            active_account = managed[0] if managed else None

        def _for_account(v) -> bool:
            return not (active_account and v.account and v.account != active_account)

        # Per-currency cash arrives via reqAccountUpdates as ``$LEDGER-*``
        # rows (ib_async's rendering of IB's ``$LEDGER:ALL`` summary): tag
        # ``$LEDGER-CashBalance`` / ``$LEDGER-ExchangeRate`` per currency,
        # plus a consolidated ``BASE`` row we skip. Some non-ledger IB
        # account types instead expose plain ``CashBalance`` / ``ExchangeRate``
        # tags, so we accept both — the ledger form takes precedence.
        ledger_cash: dict = {}
        plain_cash: dict = {}
        base_currency = None
        for v in self.trader.client.ib.accountValues():
            if not _for_account(v):
                continue
            if v.tag == 'NetLiquidation' and v.currency and v.currency != 'BASE':
                # The account's own NetLiquidation row is denominated in the
                # account base currency — use it to label the base column.
                base_currency = v.currency
                continue
            cur = v.currency
            if not cur or cur == 'BASE':
                continue
            if v.tag not in ('$LEDGER-CashBalance', 'CashBalance'):
                continue
            n = account_money(v.value)
            if n is None:
                continue
            if v.tag == '$LEDGER-CashBalance':
                ledger_cash[cur] = n
            else:
                plain_cash[cur] = n

        # Ledger form wins where present; plain tags fill any gaps.
        cash = {**plain_cash, **ledger_cash}
        # The rates are the trader's own, never a second reading of the rows.
        fx = {**self.trader.fx_rates_to_base()}
        # Base currency's rate is 1.0 by definition — backfill if IB omitted it.
        if base_currency and base_currency not in fx:
            fx[base_currency] = 1.0

        currencies: dict = {}
        total_base = 0.0
        have_total = False
        total_partial = False
        for cur in sorted(cash):
            amt = cash[cur]
            rate = fx.get(cur)
            base_value = (amt * rate) if rate is not None else None
            if base_value is not None:
                total_base += base_value
                have_total = True
            else:
                total_partial = True
            currencies[cur] = {
                'cash': amt,
                'exchange_rate': rate,
                'base_value': base_value,
            }

        # Fallback: an account holding only its base currency (or one where
        # IB reports just the consolidated TotalCashValue and no per-currency
        # CashBalance rows) would otherwise come back with no currencies at
        # all — misleading when there's clearly cash. Surface the base-
        # currency TotalCashValue so the view always reflects real cash.
        consolidated = False
        if not currencies:
            for v in self.trader.client.ib.accountValues():
                if not _for_account(v):
                    continue
                if v.tag == 'TotalCashValue' and v.currency and v.currency != 'BASE':
                    amt = account_money(v.value)
                    if amt is None:
                        continue
                    currencies[v.currency] = {
                        'cash': amt,
                        'exchange_rate': 1.0 if v.currency == base_currency else fx.get(v.currency),
                        'base_value': amt if v.currency == base_currency else None,
                    }
                    total_base = amt
                    have_total = True
                    consolidated = True
                    break

        return {
            'account': active_account,
            'base_currency': base_currency,
            'currencies': currencies,
            'total_base_value': total_base if have_total else None,
            'total_partial': total_partial,
            'consolidated': consolidated,
        }
