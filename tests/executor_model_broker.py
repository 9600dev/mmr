"""A model broker and a time-controlled harness for a REAL AutoExecutor. No tests live here.

Used by tests/test_executor_holding_scenarios.py, tests/test_executor_close_identity.py
and tests/test_executor_lifecycle_machine.py.

WHAT IS REAL AND WHAT IS A MODEL
    Real: ``AutoExecutor`` with its DuckDB state, its SQLite intent journal, its
    work queue and its worker dispatch (``_run``, driven synchronously). The
    decisions under test are the executor's and none of them is stubbed.

    Model: the trader service and the broker behind it - the SDK surface the
    executor calls (``resolve`` / ``propose`` / ``approve`` /
    ``place_protective_order`` / ``cancel`` / ``emergency_close_position`` /
    ``execution_snapshot``). It is ``tests/test_intent_support.SnapshotSDK``
    taken from one instrument to several and from "every approve fills" to an
    order book whose acceptance, fills, cancels and lost replies are independent
    events a test chooses.

THE MODEL IS THE JUDGE, NOT A SAFETY NET
    It holds the truth the executor can only observe through snapshots: the
    account position per instrument, every order with its fills, and - from
    those fills - how many shares each strategy really owns. It records a
    ``violation`` at the instant the executor ASKS for something harmful
    (a second entry beside one that can still execute or beside shares already
    owned, a SELL for more than the strategy owns, a second executable close, a
    close sent beside a working own stop, a stop placed beside a working close,
    a close nothing asked for). Where the real trader would stop the request
    (reduce-only clamps, same-owner displacement) the model does not hide it:
    the request itself is the finding.

    Two places follow the real trader instead, because the executor is designed
    to rely on them: ``emergency_close_position`` is the journal-independent
    reduce-only endpoint (it clamps to the account position and displaces the
    owner's own working reductions), and a foreign working SELL that reserves
    the whole position makes ``approve`` answer DEFERRED.

WHAT THE MODEL ASSUMES ABOUT THE WORLD (stated, because the invariants lean on it)
    * A position REPORT can trail an opening fill (found live 2026-12-09); it
      never trails a reduction and never overstates the position.
    * A fill never takes the account position below zero (a broker would let a
      SELL go short; here the request is judged when it is placed instead).
    * An external close is the operator flattening the instrument in TWS: the
      whole account position goes, manual shares included.
    * An order is reported with its number and a known fill quantity unless a
      test says otherwise (``report_by_reference_only``, ``lose_track_of_fills``).
      Both change what the trader SHOWS of an order, never what the order does
      at the broker: it can still execute, and the model goes on judging it.
"""
import copy
import datetime as dt
import logging as std_logging
import math
import os
import shutil
import tempfile
import threading
from types import SimpleNamespace
from typing import NamedTuple, Optional

import duckdb
import pandas as pd

from trader.data.duckdb_store import DuckDBConnection
from trader.objects import Action
from trader.strategy import auto_executor as auto_executor_module
from trader.strategy import execution_intents as execution_intents_module
from trader.strategy import execution_queue as execution_queue_module
from trader.strategy.auto_executor import AutoExecutor, SignalWork
from trading_identity_support import paper_identity


class Instrument(NamedTuple):
    conid: int
    symbol: str
    exchange: str
    currency: str
    sec_type: str
    price: float


# Two listings that share nothing: symbol, venue, currency and price all differ,
# so an identity that is wrong in ANY one field names the other instrument or none.
#
# Both are listed where the model's clock is inside the REGULAR session (the LSE
# and Xetra, 07:00-15:30 UTC on the model's date; the clock starts at 10:40 UTC):
# the bar a signal carries is an aware instant, the clock is the instant it is
# acted on, and an entry rule that judges either one finds it in session. (They
# were on the ASX and the NYSE, where 10:40 UTC is 20:40 and 06:40: "in session"
# only because a bar without a zone is read as the venue's own wall clock.)
ALPHA = Instrument(1111, 'WDS', 'LSE', 'GBP', 'STK', 100.0)
BRAVO = Instrument(2222, 'KGC', 'IBIS', 'EUR', 'STK', 37.25)

# Written out here, not imported from the executor: the model's own statement of
# which broker statuses can still execute.
WORKING = frozenset({'PendingSubmit', 'ApiPending', 'PreSubmitted', 'Submitted', 'PendingCancel'})
ENDED = frozenset({'Filled', 'Cancelled', 'ApiCancelled', 'Inactive'})

EPSILON = 1e-9
# The first bar of the review fixtures (tests/review/test_review_strategy_contract.TS),
# read as UTC, and the instant those fixtures call "now": 70 s after it.
FIRST_BAR = pd.Timestamp('2026-07-06 10:39:00')
EPOCH = FIRST_BAR.tz_localize('UTC').timestamp() + 70.0


class ProcessDies(BaseException):
    """The strategy service is killed at this instant; nothing after it runs.

    A BaseException on purpose: the executor's own ``except Exception`` handlers
    are part of the process that died and must not get to run.
    """


SDK_CALLS = ('resolve', 'propose', 'approve', 'place_protective_order', 'cancel',
             'emergency_close_position', 'execution_snapshot')


class Reply:
    """What the SDK hands back: ``SuccessFail`` reduced to what the executor reads."""

    def __init__(self, ok=True, obj=None, error=None, not_submitted=False):
        self._ok = ok
        self.obj = obj
        self.error = error
        if not_submitted:
            self.not_submitted = True

    def is_success(self):
        return self._ok

    def __repr__(self):
        return f'Reply(ok={self._ok}, obj={self.obj!r}, error={self.error!r})'


class ModelClock:
    """``time.time`` / ``time.monotonic`` / ``time.sleep`` for the modules under test.

    Every reading is later than the one before it, as on a real clock: the
    intent journal orders rows by their last update, and with a frozen clock
    that order would fall to the random intent ids.
    """
    TICK = 1e-4

    def __init__(self, start=EPOCH):
        self.now = float(start)

    def time(self):
        self.now += self.TICK
        return self.now

    def monotonic(self):
        return self.time()

    def sleep(self, seconds):
        self.now += max(0.0, float(seconds))

    def advance(self, seconds):
        self.now += float(seconds)

    def utc(self):
        return dt.datetime.fromtimestamp(self.now, dt.timezone.utc)

    def bar(self):
        """The one-minute bar that completed just now (naive UTC, as the runtime's frames are).

        Stamped to the second, not to the minute grid: two events a few seconds
        apart are then two bars, which is all the executor's per-bar rules see.
        """
        return pd.Timestamp(self.now - 60.0, unit='s').floor('s')

    def signal_bar(self):
        """That bar as a SIGNAL carries it to the executor: the same instant with
        its zone. Production never hands the executor a bar without one, and
        the session rule would read such a bar as the venue's wall clock."""
        return self.bar().tz_localize('UTC')


class ModelBroker:
    ACCOUNT = 'DU_MODEL'
    CLIENT_ID = 7

    def __init__(self, clock: Optional[ModelClock] = None, instruments=(ALPHA, BRAVO)):
        self.clock = clock or ModelClock()
        self.instruments = {item.conid: item for item in instruments}
        # -- the truth ------------------------------------------------------
        self.positions: dict[int, float] = {}          # account position per conId
        self.owned: dict[tuple[str, int], float] = {}  # shares each strategy's own fills hold
        self.orders: dict[int, dict] = {}              # every order ever placed, as the trader reports it
        self.facts: dict[int, dict] = {}               # model-only facts about each order, by permId
        self.claims: dict[str, str] = {}               # the trader's intent journal: SENT | RETRYABLE
        self.proposals: dict[int, dict] = {}
        # -- what the executor is shown ---------------------------------------
        self.stale_reports: dict[int, float] = {}      # conId -> the position report still being served
        self.stale_since: dict[int, float] = {}        # conId -> when its newest unreported fill happened
        self.report_lag = False                        # an opening fill leaves its report trailing
        self.snapshot_fault: Optional[str] = None      # 'incomplete' | 'positions_incomplete' | 'raise'
        # -- how the next request is answered ---------------------------------
        self.fill_next: Optional[float] = None         # None = fill at once; 0 = accepted, working; k = k shares
        self.faults: dict[str, object] = {}            # one-shot: approve / protective / emergency / cancel
        # -- the record -------------------------------------------------------
        self.violations: list[str] = []
        self.exit_requests: dict[tuple[str, int], float] = {}   # when an exit was last validly asked for
        self.entry_placed: dict[tuple[str, int], float] = {}    # when an entry order was last placed
        self.lots: dict[tuple[str, int], int] = {}              # entry orders with fills in what is owned now
        self.adds_allowed: dict[tuple[str, int], int] = {}      # pyramid adds the last BUY signal allowed
        self.propose_calls: list[dict] = []
        self.approve_calls: list[tuple] = []
        self.protective_calls: list[dict] = []
        self.cancel_calls: list[int] = []
        self.emergency_calls: list[dict] = []
        self.snapshot_calls: list[tuple] = []
        self._next_order_id = 500
        self._next_proposal_id = 100

    # ------------------------------------------------------------------ truth
    def position(self, conid) -> float:
        return float(self.positions.get(int(conid), 0.0))

    def owned_by(self, owner, conid) -> float:
        return float(self.owned.get((owner, int(conid)), 0.0))

    def working(self, *, owner=None, conid=None, action=None, kinds=None) -> list[dict]:
        return [row for oid, row in self.orders.items()
                if row['status'] in WORKING
                and (owner is None or row['orderRef'] == owner)
                and (conid is None or row['conId'] == int(conid))
                and (action is None or row['action'] == action)
                and (kinds is None or self.fact(row)['kind'] in kinds)]

    def fact(self, row) -> dict:
        return self.facts[row['permId']]

    @staticmethod
    def remainder(row) -> float:
        return max(0.0, float(row['totalQuantity']) - float(row['filled']))

    def working_stops(self, owner=None, conid=None) -> list[dict]:
        return self.working(owner=owner, conid=conid, action='SELL', kinds=('stop',))

    def working_closes(self, owner=None, conid=None) -> list[dict]:
        return self.working(owner=owner, conid=conid, action='SELL', kinds=('close', 'emergency'))

    def placed(self, *, owner=None, conid=None, action=None, kinds=None) -> list[dict]:
        return [row for oid, row in self.orders.items()
                if (owner is None or row['orderRef'] == owner)
                and (conid is None or row['conId'] == int(conid))
                and (action is None or row['action'] == action)
                and (kinds is None or self.fact(row)['kind'] in kinds)]

    # ------------------------------------------------------ the world's events
    def hold_manual(self, conid, quantity):
        """Shares the account holds that no strategy bought."""
        self.positions[int(conid)] = self.position(conid) + float(quantity)

    def fill(self, order_id, quantity=None, *, price=None) -> float:
        """The broker executes ``quantity`` more of a working order (default: the rest)."""
        row = self.orders[int(order_id)]
        if row['status'] not in WORKING:
            return 0.0
        amount = self.remainder(row) if quantity is None else min(float(quantity), self.remainder(row))
        conid, owner = row['conId'], row['orderRef']
        if row['action'] == 'SELL':
            amount = min(amount, max(0.0, self.position(conid)))
        if amount <= 0:
            return 0.0
        price = float(price if price is not None else self.instruments[conid].price)
        previous = float(row['filled'])
        row['avgFillPrice'] = (previous * float(row['avgFillPrice']) + amount * price) / (previous + amount)
        row['filled'] = previous + amount
        row['remaining'] = self.remainder(row)
        sign = 1.0 if row['action'] == 'BUY' else -1.0
        before = self.position(conid)
        if self.fact(row)['kind'] == 'foreign' and row['action'] == 'SELL':
            self.external_sell(conid, amount)       # somebody else's order sells the account's shares
        else:
            self.positions[conid] = before + sign * amount
            if self.fact(row)['kind'] != 'foreign':
                if row['action'] == 'BUY' and previous == 0:        # this entry order's first fill
                    self.lots[(owner, conid)] = 1 + (self.lots.get((owner, conid), 0)
                                                     if self.owned_by(owner, conid) > EPSILON else 0)
                self._own(owner, conid, self.owned_by(owner, conid) + sign * amount)
        if row['action'] == 'BUY' and self.report_lag:
            # The execution is reported; the position it creates is not yet.
            self.stale_reports.setdefault(conid, before)
            self.stale_since[conid] = self.clock.now
        elif row['action'] == 'SELL':
            # A report never trails a reduction and never overstates the position (see the
            # module docstring) - also when an earlier opening fill's report was still on its
            # way. Without this the account went on being shown 94 shares after the holding's
            # own stop had sold them down to 7, and the executor's clamp to "what the account
            # holds" was judged against a number the model itself says cannot be shown
            # (found by the lifecycle machine at its long budget, 2026-12-11).
            self.deliver_position_report(conid)
        if self.remainder(row) <= EPSILON:
            row['status'] = row['brokerStatus'] = 'Filled'
            row['fillQuantityKnown'] = True         # a fill that completes the order is a known quantity
        return amount

    def deliver_position_report(self, conid):
        self.stale_reports.pop(int(conid), None)
        self.stale_since.pop(int(conid), None)

    def deliver_position_reports(self):
        self.stale_reports.clear()
        self.stale_since.clear()

    def broker_cancels(self, order_id):
        """The broker ends a working order by itself (a day order expiring, a reject)."""
        row = self.orders[int(order_id)]
        if row['status'] in WORKING:
            row['status'] = row['brokerStatus'] = 'Cancelled'

    def confirm_cancel(self, order_id):
        row = self.orders[int(order_id)]
        if row['status'] == 'PendingCancel':
            row['status'] = row['brokerStatus'] = 'Cancelled'

    def external_flatten(self, conid):
        """The operator sells the whole account position in TWS. Working orders are not touched."""
        conid = int(conid)
        self.positions[conid] = 0.0
        for key in list(self.owned):
            if key[1] == conid:
                self._own(*key, 0.0)
        self.deliver_position_report(conid)

    def external_sell(self, conid, quantity):
        """The operator sells part of the account position: manual shares first."""
        conid = int(conid)
        amount = min(float(quantity), max(0.0, self.position(conid)))
        manual = self.position(conid) - sum(v for (_o, c), v in self.owned.items() if c == conid)
        self.positions[conid] = self.position(conid) - amount
        amount -= min(amount, max(0.0, manual))
        for key in sorted(self.owned):
            if key[1] == conid and amount > 0:
                taken = min(amount, self.owned[key])
                self._own(*key, self.owned[key] - taken)
                amount -= taken
        self.deliver_position_report(conid)

    def foreign_sell_order(self, conid, quantity, *, owner='order', order_type='LMT') -> int:
        """Somebody else's working SELL on the instrument (an operator's resting limit)."""
        row = self._place(owner, '', conid, 'SELL', order_type, quantity, kind='foreign')
        row['clientId'] = 0
        return row['orderId']

    def stop_placed_elsewhere(self, owner, conid, quantity, stop_price) -> int:
        """Another authorised workflow places a stop that carries the strategy's reference
        (a resize, an operator's `protect` done in the strategy's name)."""
        intent_id = f'protective:external-{self._next_order_id}'
        row = self._place(owner, intent_id, conid, 'SELL', 'STP', quantity, kind='stop', aux_price=stop_price)
        self.claims[intent_id] = 'SENT'
        return row['orderId']

    def die_at(self, index, when='before') -> list:
        """The service dies at its ``index``-th call to the trader from now: ``before`` the
        call takes effect there, or ``after`` it has and before the answer is read.
        Returns the list every call made from now on is named in."""
        calls: list[str] = []
        originals = {name: getattr(self, name) for name in SDK_CALLS}

        def watched(name):
            def call(*args, **kwargs):
                position = len(calls)
                calls.append(name)
                if position == index and when == 'before':
                    self.live()
                    raise ProcessDies(name)
                answer = originals[name](*args, **kwargs)
                if position == index and when == 'after':
                    self.live()
                    raise ProcessDies(name)
                return answer
            return call

        for name in SDK_CALLS:
            setattr(self, name, watched(name))
        return calls

    def live(self):
        """Stop watching calls (``die_at``)."""
        for name in SDK_CALLS:
            self.__dict__.pop(name, None)

    def report_by_reference_only(self, order_id):
        """The trader can read this order back by its reference and permanent id, not by number
        (IB's completed / recovered orders carry order id 0)."""
        self.orders[int(order_id)]['orderId'] = 0

    def lose_track_of_fills(self, order_id):
        """The trader cannot say how much of this order has filled: its tracker restored a
        checkpoint after a restart, or IB completed the order without reporting a quantity.
        It then reports the row as the real tracker does (trader/trading/order_lifecycle.py,
        ``_restore_checkpoint`` / ``_merge_observation``): ``fillQuantityKnown`` false and the
        status 'Unknown', the broker's own last status beside it - until a fill that completes
        the order makes the quantity known again. What the order DOES at the broker is
        unchanged: it can still execute."""
        self.orders[int(order_id)]['fillQuantityKnown'] = False

    # --------------------------------------------------------- the SDK surface
    def resolve(self, symbol, sec_type='STK', exchange='', universe='', currency=''):
        return self._listings(symbol, sec_type, exchange, currency)

    def _listings(self, symbol, sec_type, exchange, currency):
        if type(symbol) is int:
            item = self.instruments.get(symbol)
            return [self._definition(item)] if item is not None else []
        return [self._definition(item) for item in self.instruments.values()
                if item.symbol == symbol
                and (not sec_type or item.sec_type == sec_type)
                and (not exchange or item.exchange == exchange)
                and (not currency or item.currency == currency)]

    @staticmethod
    def _definition(item: Instrument):
        return SimpleNamespace(symbol=item.symbol, exchange=item.exchange, primaryExchange=item.exchange,
                               currency=item.currency, secType=item.sec_type, conId=item.conid)

    def _exact(self, key, sec_type, exchange, currency) -> Instrument:
        """One instrument or a refusal, as ``MMR._resolve_contract`` answers."""
        found = self._listings(key, sec_type or '', exchange or '', currency or '')
        if type(key) is int:
            found = [d for d in found
                     if (not sec_type or d.secType == sec_type) and (not exchange or d.exchange == exchange)
                     and (not currency or d.currency == currency)]
        if len(found) != 1:
            raise LookupError(f'No exact contract for {key!r} with sec_type={sec_type!r}, '
                              f'exchange={exchange!r}, currency={currency!r}')
        return self.instruments[found[0].conId]

    trading_identity = staticmethod(paper_identity)     # the trader this stands in for states paper (decision 14a)

    def propose(self, **kwargs):
        self.propose_calls.append(copy.deepcopy(kwargs))
        metadata = dict(kwargs.get('metadata') or {})
        if not (metadata.get('con_id') or metadata.get('conId')):
            # As MMR.propose: a proposal that names no conId is resolved from its
            # symbol and hints now, and refused when they do not name ONE listing.
            try:
                metadata['con_id'] = self._exact(kwargs['symbol'], kwargs.get('sec_type', 'STK'),
                                                 kwargs.get('exchange', ''), kwargs.get('currency', '')).conid
            except LookupError as exc:
                raise ValueError(f"cannot propose {kwargs['symbol']!r}: {exc}") from exc
        proposal_id = self._next_proposal_id
        self._next_proposal_id += 1
        self.proposals[proposal_id] = dict(
            symbol=kwargs['symbol'], action=kwargs['action'], quantity=kwargs.get('quantity'),
            amount=kwargs.get('amount'), metadata=metadata,
            sec_type=kwargs.get('sec_type', 'STK'), exchange=kwargs.get('exchange', ''),
            currency=kwargs.get('currency', ''), status='PENDING')
        return proposal_id, None, None

    def approve(self, proposal_id, resume=False):
        self.approve_calls.append((proposal_id, bool(resume)))
        proposal = self.proposals[proposal_id]
        metadata = proposal['metadata']
        intent_id = str(metadata.get('client_intent_id') or f'proposal:{proposal_id}')
        owner = str(metadata.get('strategy') or 'proposal')
        action = proposal['action']
        try:
            instrument = self._exact(metadata.get('con_id', metadata.get('conId', proposal['symbol'])),
                                     proposal['sec_type'], proposal['exchange'], proposal['currency'])
        except LookupError as exc:
            proposal['status'] = 'FAILED'
            return Reply(ok=False, error=str(exc), not_submitted=True)
        quantity = metadata.get('submission_quantity', proposal['quantity'])
        if quantity is None and proposal['amount']:
            quantity = math.floor(float(proposal['amount']) / instrument.price)
        if quantity is None or not quantity > 0:
            proposal['status'] = 'FAILED'
            return Reply(ok=False, error='No valid quantity or amount specified', not_submitted=True)
        key = (owner, instrument.conid)
        if self.claims.get(intent_id) == 'SENT':
            self._violation(f'M2 {owner}/{instrument.conid}: intent {intent_id} was submitted again although '
                            f'the trader already holds an order for it')
            return Reply(ok=False, error=f'REJECTED: intent {intent_id}: already submitted', not_submitted=True)
        fault = self.faults.pop('approve', None)
        if fault == 'vanish':
            # The request never reached the trader: no claim, no order, no answer.
            raise ConnectionError('trader service did not answer')
        if fault == 'refuse':
            self.claims[intent_id] = 'RETRYABLE'
            proposal['status'] = 'FAILED'
            return Reply(ok=False, error=f'REJECTED: intent {intent_id}: Risk gate rejected: order rate limit',
                         not_submitted=True)
        if action == 'SELL':
            foreign = self.working(conid=instrument.conid, action='SELL', kinds=('foreign',))
            held = self.position(instrument.conid)
            if foreign and sum(self.remainder(row) for row in foreign) >= held > 0:
                self.claims[intent_id] = 'RETRYABLE'
                proposal['status'] = 'FAILED'
                named = ', '.join(f"{row['orderId']} (owner {row['orderRef'] or 'operator'})" for row in foreign)
                return Reply(ok=False, not_submitted=True, error=(
                    f'REJECTED: intent {intent_id}: DEFERRED: SELL {quantity:g} not placed: all {held:g} held '
                    f'are reserved by working reductions owned elsewhere [{named}]; that owner must retire '
                    f'them (or cancel them explicitly) before this close'))
            self._judge_sell(owner, instrument.conid, float(quantity), 'close')
        else:
            self._judge_buy(owner, instrument.conid)
            self.entry_placed[key] = self.clock.now
        row = self._place(owner, intent_id, instrument.conid, action, 'MKT', quantity,
                          kind='open' if action == 'BUY' else 'close')
        self.claims[intent_id] = 'SENT'
        self._fill_as_planned(row)
        if fault == 'lose_reply':
            self.fact(row)['reply_lost'] = True
            proposal['status'] = 'APPROVED'
            return Reply(ok=False, error=f'UNKNOWN: proposal #{proposal_id}: order submission timed out; '
                                         f'the order may be live on the broker')
        proposal['status'] = 'EXECUTED'
        return Reply(ok=True, obj=[row['orderId']])

    def place_protective_order(self, **kwargs):
        self.protective_calls.append(dict(kwargs))
        owner = kwargs.get('order_ref', '')
        intent_id = kwargs.get('client_intent_id', '')
        quantity = float(kwargs.get('quantity') or 0.0)
        try:
            instrument = self._exact(kwargs.get('con_id') or kwargs.get('symbol'), kwargs.get('sec_type', ''),
                                     kwargs.get('exchange', ''), kwargs.get('currency', ''))
        except LookupError as exc:
            return self._tagged(Reply(ok=False, error=f"Could not resolve symbol {kwargs.get('symbol')}: {exc}",
                                      not_submitted=True), intent_id)
        if str(kwargs.get('order_type', '')).upper() not in ('STP', 'TRAIL', 'LMT') or not quantity > 0:
            return self._tagged(Reply(ok=False, error='REJECTED: malformed protective order', not_submitted=True),
                                intent_id)
        fault = self.faults.pop('protective', None)
        held = self.position(instrument.conid)
        if fault == 'refuse' or held <= 0:
            self.claims[intent_id] = 'RETRYABLE'
            reason = ('order does not reduce the live broker position' if fault != 'refuse'
                      else 'DEFERRED by reduction coordination')
            return self._tagged(Reply(ok=False, error=f'REJECTED: intent {intent_id}: {reason}',
                                      not_submitted=True), intent_id)
        self._judge_sell(owner, instrument.conid, quantity, 'stop')
        aux = float(kwargs.get('aux_price') or 0.0)
        row = self._place(owner, intent_id, instrument.conid, 'SELL', str(kwargs['order_type']).upper(),
                          quantity, kind='stop', aux_price=aux)
        self.claims[intent_id] = 'SENT'
        if fault == 'lose_reply':
            self.fact(row)['reply_lost'] = True
            return self._tagged(Reply(ok=False, error=f'UNKNOWN: protective intent {intent_id}: reply lost'),
                                intent_id)
        return self._tagged(Reply(obj=SimpleNamespace(order=SimpleNamespace(orderId=row['orderId']))), intent_id)

    @staticmethod
    def _tagged(reply, intent_id):
        reply.client_intent_id = intent_id
        return reply

    def cancel(self, order_id):
        self.cancel_calls.append(int(order_id))
        row = self.orders.get(int(order_id))
        fault = self.faults.pop('cancel', None)
        if fault == 'refuse':
            return Reply(ok=False, error='connection lost; cancellation not confirmed')
        if row is None:
            return Reply(ok=False, error=f'order {order_id} not found')
        if row['status'] not in WORKING:
            return Reply(ok=True)
        if isinstance(fault, tuple) and fault[0] == 'fill':
            self.fill(order_id, fault[1])      # the order trades while the cancel is on its way
        if row['status'] in WORKING:
            row['status'] = row['brokerStatus'] = 'PendingCancel' if fault == 'pending' else 'Cancelled'
        return Reply(ok=True)

    def emergency_close_position(self, con_id, quantity, strategy_name, client_intent_id):
        self.emergency_calls.append(dict(con_id=con_id, quantity=quantity, strategy_name=strategy_name,
                                         client_intent_id=client_intent_id))
        conid = int(con_id)
        if self.claims.get(client_intent_id) == 'SENT':
            self._violation(f'M2 {strategy_name}/{conid}: emergency reduction {client_intent_id} was sent '
                            f'again although the trader already holds an order for it')
            return Reply(ok=False, error=f'REJECTED: intent {client_intent_id}: already submitted')
        held = self.position(conid)
        if conid not in self.instruments or held <= 0 or not float(quantity) > 0:
            self.claims[client_intent_id] = 'RETRYABLE'
            return Reply(ok=False, error=f'REJECTED: intent {client_intent_id}: no position to reduce')
        fault = self.faults.pop('emergency', None)
        if fault == 'vanish':
            # The request never reached the trader: no claim, no order, no answer.
            raise ConnectionError('trader service did not answer')
        if fault == 'refuse':
            self.claims[client_intent_id] = 'RETRYABLE'
            return Reply(ok=False, error=f'REJECTED: intent {client_intent_id}: trader refused')
        # The reduce-only endpoint displaces the owner's own working reductions,
        # then sells no more than the account holds.
        for row in self.working(owner=strategy_name, conid=conid, action='SELL'):
            row['status'] = row['brokerStatus'] = 'Cancelled'
        self._judge_sell(strategy_name, conid, float(quantity), 'emergency')
        row = self._place(strategy_name, client_intent_id, conid, 'SELL', 'MKT', min(float(quantity), held),
                          kind='emergency')
        self.claims[client_intent_id] = 'SENT'
        self._fill_as_planned(row)
        if fault == 'lose_reply':
            self.fact(row)['reply_lost'] = True
            return Reply(ok=False, error='UNKNOWN: acknowledgement lost')
        return Reply(ok=True, obj=[row['orderId']])

    def execution_snapshot(self, intent_id='', order_ids=None):
        self.snapshot_calls.append((intent_id, tuple(order_ids or ())))
        if self.snapshot_fault == 'raise':
            raise ConnectionError('trader service did not answer')
        ids = {int(oid) for oid in (order_ids or ())}
        rows = []
        for row in self.orders.values():
            if intent_id:
                if row['clientIntentId']:
                    if row['clientIntentId'] != intent_id:
                        continue
                elif row['orderId'] not in ids:
                    continue
            elif ids and row['orderId'] not in ids:
                continue
            shown = dict(row)
            if shown['fillQuantityKnown'] is False:
                shown['status'] = 'Unknown'         # see lose_track_of_fills; brokerStatus is the truth
            rows.append(shown)
        scoped = [row for row in self.orders.values() if intent_id and row['clientIntentId'] == intent_id]
        retry_safe = bool(intent_id and self.claims.get(intent_id) == 'RETRYABLE' and not scoped)
        complete = self.snapshot_fault != 'incomplete'
        return dict(complete=complete, orders_complete=complete, executions_complete=complete,
                    orders=rows, positions=self.position_rows(),
                    positions_complete=self.snapshot_fault not in ('incomplete', 'positions_incomplete'),
                    retry_safe=retry_safe, intent_outcome=None, account=self.ACCOUNT)

    def position_rows(self) -> list[dict]:
        shown = dict(self.positions)
        shown.update(self.stale_reports)
        return [dict(conId=conid, position=quantity, avgCost=self.instruments[conid].price,
                     account=self.ACCOUNT)
                for conid, quantity in sorted(shown.items()) if quantity != 0]

    # ----------------------------------------------------------------- internals
    def _place(self, owner, intent_id, conid, action, order_type, quantity, *, kind, aux_price=0.0) -> dict:
        order_id = self._next_order_id
        self._next_order_id += 1
        row = dict(orderId=order_id, permId=10_000 + order_id, clientId=self.CLIENT_ID, account=self.ACCOUNT,
                   conId=int(conid), symbol=self.instruments[int(conid)].symbol, action=action,
                   orderType=order_type, totalQuantity=float(quantity), filled=0.0, remaining=float(quantity),
                   avgFillPrice=0.0, auxPrice=float(aux_price), status='Submitted', brokerStatus='Submitted',
                   fillQuantityKnown=True, orderRef=owner,
                   brokerOrderRef=f'{owner}|mmr:{intent_id}' if intent_id else owner,
                   clientIntentId=intent_id, brokerIntentCreatedAt=self.clock.now)
        self.orders[order_id] = row
        self.facts[row['permId']] = dict(kind=kind, placed_at=self.clock.now, reply_lost=False)
        return row

    def _fill_as_planned(self, row):
        if self.fill_next is None:
            self.fill(row['orderId'])
        elif self.fill_next > 0:
            self.fill(row['orderId'], self.fill_next)

    def _violation(self, text):
        self.violations.append(text)

    def _own(self, owner, conid, quantity):
        self.owned[(owner, int(conid))] = max(0.0, quantity)
        if self.owned[(owner, int(conid))] <= EPSILON:
            self.lots[(owner, int(conid))] = 0

    def _judge_buy(self, owner, conid):
        """Is this entry one the executor may ask for? Never beside another entry of the key
        that can still execute, and beside shares the strategy already owns only as a pyramid
        add its signal allowed."""
        key = (owner, int(conid))
        entering = self.working(owner=owner, conid=conid, action='BUY')
        if entering:
            self._violation(f'M0 {owner}/{conid}: a second entry was sent while entry order(s) '
                            f"{[row['orderId'] for row in entering]} can still execute")
        if self.owned_by(owner, conid) > EPSILON and self.lots.get(key, 0) > self.adds_allowed.get(key, 0):
            self._violation(f'M0 {owner}/{conid}: an entry was sent while the strategy already owns '
                            f'{self.owned_by(owner, conid):g} in {self.lots.get(key, 0)} lot(s) and its signal '
                            f'allows {self.adds_allowed.get(key, 0)} add(s)')

    def note_exit_request(self, owner, conid):
        """An exit was validly asked for now: a SELL signal, an operator close, a due time exit."""
        self.exit_requests[(owner, int(conid))] = self.clock.now

    def _judge_sell(self, owner, conid, quantity, kind):
        """Is this SELL something the executor may ask for? Judged when it is asked."""
        key = (owner, int(conid))
        others = [row for row in self.working(owner=owner, conid=conid, action='SELL')]
        reserved = sum(self.remainder(row) for row in others)
        owned = self.owned_by(owner, conid)
        if quantity + reserved > owned + EPSILON:
            self._violation(
                f'M1 {owner}/{conid}: {kind} SELL {quantity:g} beside {reserved:g} already working would sell '
                f'more than the {owned:g} this strategy owns (account holds {self.position(conid):g})')
        closes = [row for row in others if self.fact(row)['kind'] in ('close', 'emergency')]
        stops = [row for row in others if self.fact(row)['kind'] == 'stop']
        if kind in ('close', 'emergency'):
            if closes:
                self._violation(f'M2 {owner}/{conid}: a second close was sent while close order(s) '
                                f"{[row['orderId'] for row in closes]} can still execute")
            if stops and kind == 'close':
                self._violation(f'M4 {owner}/{conid}: a close was sent while own stop(s) '
                                f"{[row['orderId'] for row in stops]} were still working")
            if self.exit_requests.get(key, -math.inf) < self.entry_placed.get(key, -math.inf):
                self._violation(f'M5 {owner}/{conid}: a close was sent although no exit has been asked for '
                                f'since the entry now held was placed')
        else:
            if closes:
                self._violation(f'M4 {owner}/{conid}: a stop was placed while close order(s) '
                                f"{[row['orderId'] for row in closes]} can still execute")
            if stops:
                self._violation(f'M4 {owner}/{conid}: a second stop was placed while stop(s) '
                                f"{[row['orderId'] for row in stops]} were still working")


class ExecutorHarness:
    """A real AutoExecutor over temporary stores, a ModelBroker, and one clock for both.

    The worker thread is never started: work is admitted through the real
    loop-side API (``submit_signal`` / ``submit_bar`` / ``submit_management``)
    and served by the real ``_run`` on the calling thread, so the queue's
    admission rules and the worker's dispatch are part of what is exercised.
    """

    def __init__(self, *, cooldown_seconds=0.0, protective_pct='8', env=None, quiet=True):
        self.directory = tempfile.mkdtemp(prefix='mmr-executor-model-')
        self.path = os.path.join(self.directory, 'executor.duckdb')
        self.cooldown_seconds = cooldown_seconds
        self.clock = ModelClock()
        self.broker = ModelBroker(self.clock)
        self._bars: dict[tuple, set] = {}       # bars reported per (strategy, conid, entry bar)
        self.retirements: list[dict] = []       # every record_close the executor made, as it made it
        self.tracked_stops: set[tuple] = set()  # (strategy, conid, order id) ever recorded as a holding's stop
        self._cancels_before_turn = 0           # how many cancels had been asked for when the executor's turn began
        self._saved_env = {}
        self._saved_attributes = []
        self._saved_log_level = None
        self._keepalive = None
        self.executor = None
        settings = {'MMR_AUTO_EXECUTE_DISABLED': None, 'MMR_PROTECTIVE_STOP_PCT': str(protective_pct),
                    'MMR_POSITION_REPORT_GRACE_S': None, 'MMR_STALE_BAR_MULTIPLE': None,
                    'MMR_EMPTY_BROKER_GRACE_S': None, 'MMR_AUTO_EXECUTE_LIVE': None}
        settings.update(env or {})
        # From here on the PROCESS is changed - environment, the clock of three production
        # modules, a logger's level - and only close() changes it back. A harness that fails
        # to build has no caller to close it, so it closes itself: otherwise every test after
        # it in the session would run on the model clock (2026-12-11 review).
        try:
            for name, value in settings.items():
                self._saved_env[name] = os.environ.get(name)
                if value is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = value
            self._install_clock()
            if quiet:
                logger = auto_executor_module.logging
                self._saved_log_level = (logger, logger.level)
                logger.setLevel(std_logging.CRITICAL + 1)
            # One idle connection held for the harness's lifetime. The executor's
            # store still opens, commits and closes a connection per statement
            # (trader/data/duckdb_store.py is untouched); with this one open DuckDB
            # serves those from the database instance already in the process
            # instead of re-opening the file: 0.6 ms a statement instead of 10 ms,
            # measured, which is what lets a state machine take thousands of steps.
            self._keepalive = duckdb.connect(self.path)
            self.executor = self._build()
        except BaseException:
            self.close()
            raise

    # ------------------------------------------------------------- time control
    def _install_clock(self):
        clock = self.clock
        real_datetime = dt.datetime

        class ClockDatetime(real_datetime):
            @classmethod
            def now(cls, tz=None):
                return real_datetime.fromtimestamp(clock.now, tz)

        # The dt proxy is local to the executor module, as in
        # tests/test_auto_executor.py::test_recent_native_close_keeps_cooldown_...:
        # the cooldown compares datetime.now() with a time.time() stamp.
        calendar = SimpleNamespace(**vars(dt))
        calendar.datetime = ClockDatetime
        for module, name, value in ((auto_executor_module, 'time', clock),
                                    (auto_executor_module, 'dt', calendar),
                                    (execution_intents_module, 'time', clock),
                                    (execution_queue_module, 'time', clock)):
            self._saved_attributes.append((module, name, getattr(module, name)))
            setattr(module, name, value)

    def _build(self) -> AutoExecutor:
        executor = AutoExecutor(self.path, paper_trading=True, cooldown_seconds=self.cooldown_seconds,
                                sdk_factory=lambda: self.broker)
        executor._now_utc = self.clock.utc
        # The calling thread stands in for the worker (tests/test_intent_support.inline_worker).
        executor._worker = threading.current_thread()
        executor._started = True
        # Observe - not change - every retirement the executor records, with what the
        # account really held at that instant (a later event in the same turn may change it).
        record_close = executor.state.record_close

        def observed(strategy, conid, status, reason, close_proposal_id=None):
            asked = self.broker.cancel_calls[self._cancels_before_turn:]
            self.retirements.append(dict(
                strategy=strategy, conid=int(conid), status=status, reason=reason,
                held_at_broker=self.broker.position(conid), at=self.clock.now,
                # Did the executor, in the turn that retired the holding, cancel a stop the holding tracked?
                tracked_stop_cancelled=any(
                    (strategy, int(conid), order_id) in self.tracked_stops
                    and self.broker.orders.get(order_id, {}).get('status') == 'Cancelled' for order_id in asked)))
            return record_close(strategy, conid, status, reason, close_proposal_id)

        executor.state.record_close = observed
        set_protective = executor.state.set_protective

        def tracked(strategy, conid, order_id):
            if order_id:
                self.tracked_stops.add((strategy, int(conid), int(order_id)))
            return set_protective(strategy, conid, order_id)

        executor.state.set_protective = tracked
        return executor

    def restart(self) -> AutoExecutor:
        """The strategy service is restarted: everything not durable is gone."""
        self.executor.intents.journal.close()
        DuckDBConnection._instances.pop(self.path, None)
        self.executor = self._build()
        return self.executor

    def close(self):
        """Give the process back as it was found. Also the end of a harness that never
        finished building (``__init__``): whatever of it exists is undone."""
        try:
            if self.executor is not None:
                self.executor.intents.journal.close()
        finally:
            if self._keepalive is not None:
                self._keepalive.close()
            DuckDBConnection._instances.pop(self.path, None)
            for module, name, value in reversed(self._saved_attributes):
                setattr(module, name, value)
            if self._saved_log_level is not None:
                logger, level = self._saved_log_level
                logger.setLevel(level)
            for name, value in self._saved_env.items():
                if value is None:
                    os.environ.pop(name, None)
                else:
                    os.environ[name] = value
            shutil.rmtree(self.directory, ignore_errors=True)

    def __enter__(self):
        return self

    def __exit__(self, *_exc):
        self.close()
        return False

    # ------------------------------------------------------------------- driving
    def drain(self):
        """Serve everything queued, in the worker's own order, on this thread."""
        self._cancels_before_turn = len(self.broker.cancel_calls)
        self.executor._queue.put(None)
        self.executor._run()

    def work(self, strategy, conid, action, **fields) -> SignalWork:
        values = dict(strategy_name=strategy, conid=int(conid), action=action, bar_ts=self.clock.signal_bar(),
                      bar_size_seconds=60.0, probability=0.6, risk=0.4, auto_execute=True, state_running=True)
        values.update(fields)
        return SignalWork(**values)

    def buy(self, strategy, conid, quantity, **fields):
        self.broker.adds_allowed[(strategy, int(conid))] = int(fields.get('pyramid_max_adds', 0) or 0)
        self.executor.submit_signal(self.work(strategy, conid, Action.BUY, quantity=quantity, **fields))
        self.drain()

    def sell(self, strategy, conid, **fields):
        """The strategy signals SELL. It is an exit request only for what is held or entering."""
        if self.holding(strategy, conid) is not None or self.executor.intents.has_pending_open(strategy, int(conid)):
            self.broker.note_exit_request(strategy, conid)
        self.executor.submit_signal(self.work(strategy, conid, Action.SELL, **fields))
        self.drain()

    def manage(self):
        self.executor.submit_management()
        self.drain()

    def operator_close(self, strategy, conid, reason=''):
        """`mmr close` routed to the strategy's executor (AutoExecutor.operator_close)."""
        key = (strategy, int(conid))
        before = self.broker.exit_requests.get(key)
        self.broker.note_exit_request(strategy, conid)
        self._cancels_before_turn = len(self.broker.cancel_calls)
        try:
            return self.executor.operator_close(strategy, int(conid), reason)
        except Exception:
            # Refused or failed, and the operator was told so: nothing was asked for.
            if before is None:
                self.broker.exit_requests.pop(key, None)
            else:
                self.broker.exit_requests[key] = before
            raise

    def advance(self, seconds):
        """Time passes. A position report never trails its fill for as long as
        ``REPORT_LAG_LIMIT`` (the executor's own grace is 60 s): one that has, arrives."""
        self.clock.advance(seconds)
        for conid, since in list(self.broker.stale_since.items()):
            if self.clock.now - since >= self.REPORT_LAG_LIMIT:
                self.broker.deliver_position_report(conid)

    REPORT_LAG_LIMIT = 45.0

    def break_journal(self):
        """The SQLite intent journal stops answering (disk, lock) until ``mend_journal``."""
        def unavailable():
            raise OSError('execution journal unavailable')
        self.executor.intents.journal.transaction = unavailable

    def mend_journal(self):
        self.executor.intents.journal.__dict__.pop('transaction', None)

    @property
    def journal_broken(self) -> bool:
        return 'transaction' in self.executor.intents.journal.__dict__

    def bar(self, strategy, conid, *, entry_bar_ts=None, due=None):
        """The runtime reports the newest completed bar of a holding it sees as open.

        ``entry_bar_ts`` overrides the entry the bar is bound to: a timer that
        was queued for an earlier entry. ``due(strategy, conid)`` may veto
        counting a due time exit as an exit request (the caller knows more
        about the truth than this harness does). Returns the bar, or None when
        the runtime sees no open holding to report it for.
        """
        entry = entry_bar_ts if entry_bar_ts is not None else self.executor.open_entry_bar(strategy, int(conid))
        if entry is None:
            return None
        bar_ts = self.clock.bar()
        seen = self._bars.setdefault((strategy, int(conid), pd.Timestamp(entry)), set())
        if bar_ts > pd.Timestamp(entry):
            seen.add(bar_ts)
        held = self.holding(strategy, conid)
        if (held is not None and pd.Timestamp(held['entry_bar_ts']) == pd.Timestamp(entry)
                and held['max_hold_bars'] is not None and len(seen) >= held['max_hold_bars']
                and (due is None or due(strategy, int(conid)))):
            self.broker.note_exit_request(strategy, conid)      # the holding's own time exit is due
        self.executor.submit_bar(strategy, int(conid), bar_ts, len(seen), entry_bar_ts=entry,
                                 observed_bar_timestamps=(bar_ts,))
        self.drain()
        return bar_ts

    # ------------------------------------------------------------- reading state
    def holding(self, strategy, conid):
        return self.executor.state.open_position(strategy, int(conid))

    def rows(self) -> list[tuple]:
        """Every holding the executor ever recorded: (strategy, conid, status, quantity, reason)."""
        return self.executor.state.db.execute(
            'SELECT strategy, conid, status, quantity, closed_reason FROM auto_exec_positions '
            'ORDER BY entry_time, updated', fetch='all') or []

    def intents(self, **filters) -> list[dict]:
        return self.executor.intents.all(**filters)
