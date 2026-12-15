"""Shared fakes for the scenarios in which the durable state of a service is
OLDER than, or FOREIGN to, the broker account it is connected to. No tests
live here.

Two families, both built on the suite's existing harnesses so that the code
under test is always the real one:

* ``AccountBroker`` - the suite's ``SnapshotSDK`` (acceptance, fills and
  cancellation are separate facts) widened from one instrument and one
  strategy to an ACCOUNT: several instruments on different venues and
  currencies, several strategies' order references, its own order-id ranges,
  the account name the real ``execution_snapshot`` RPC carries, the trader's
  restore-marker refusal of opens, and a ledger of every execution and of
  everything the executor sent. Two instances stand for two IB accounts.
* ``durable_trader`` - the review harness's coordinated ``Trader`` wired as
  production wires it (``OrderLifecycleTracker(EventStore(duckdb_path))``,
  ``trading_runtime.py`` ``connect()``), so a second instance on the same
  directory hydrates what the first one journaled: a restart. The review
  fixture itself gives the tracker a temporary journal, which is why no
  existing test ever restarted on a tracker row.

What the fakes decide is only what a broker decides (an order is accepted,
fills, is cancelled, is unknown in this account). Every rule about what the
services do with their own journals is the production code's.
"""
from __future__ import annotations

import collections
import datetime as dt
import itertools
import os
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
from hypothesis import HealthCheck, Phase, settings

from quote_support import live_now
from review.test_review_order_contract import _coordinated_trader
from review.test_review_strategy_contract import FakeResult, TS, make_work  # noqa: F401
from test_intent_support import SnapshotSDK
from trader.data.db_backup import RESTORE_MARKER
from trader.data.event_store import EventStore
from trader.strategy.auto_executor import AutoExecutor
from trader.trading.order_lifecycle import OrderLifecycleTracker
from trading_identity_support import paper_identity

# ---------------------------------------------------------------------------
# Instruments. Deliberately not a unit fixture: two venues, two currencies,
# two price levels, so nothing that confuses one instrument, currency or cost
# with another can pass by coincidence.
# ---------------------------------------------------------------------------

# Both are listed where the scenario clock is inside the REGULAR session (the
# LSE and Xetra: 07:00-15:30 UTC on the fixture date, bars from 10:39 UTC).
# They were on the ASX and NASDAQ, where that instant is 20:39 and 06:39 - "in
# session" only while the bar had no zone and was read as each venue's own
# wall clock.
WDS = SimpleNamespace(symbol='WDS', exchange='LSE', primaryExchange='LSE',
                      currency='GBP', secType='STK', conId=1111)
AMD = SimpleNamespace(symbol='AMD', exchange='IBIS', primaryExchange='IBIS',
                      currency='EUR', secType='STK', conId=4391)
INSTRUMENTS = {WDS.conId: WDS, AMD.conId: AMD}
PRICES = {WDS.conId: 100.0, AMD.conId: 37.25}

PAPER, LIVE = 'DU1234567', 'U7654321'
WORKING = ('PendingSubmit', 'ApiPending', 'PreSubmitted', 'Submitted', 'PendingCancel')


class AccountBroker(SnapshotSDK):
    """One IB account as the executor's SDK sees it.

    ``executions`` is the broker's own record of what filled, by strategy
    order reference - the ground truth the invariants are judged against,
    because it is the one thing a restore or a change of account cannot
    rewind. ``sent`` is everything the executor asked this account to do,
    each with what the account held (``held_before``) and what the strategy
    owned here by that record (``own_before``) when the request arrived.
    """

    def __init__(self, account: str = PAPER, *, first_proposal_id: int = 100,
                 first_protective_id: int = 900, marker_dir=None, proposal_path=None):
        super().__init__()
        self.account = account
        # The SDK's proposal store lives in the trading database beside the
        # executor's tables. With ``proposal_path`` set - ``start_executor``
        # sets it to the executor's database, the deployed layout - proposals
        # are REAL rows there (numbered by its sequence, claimed by its
        # compare-and-swap) and an approval executes whatever row carries the
        # number, as MMR.approve does. So a restore rewinds them too.
        self.proposal_path = proposal_path
        self.instruments = dict(INSTRUMENTS)
        self.prices = dict(PRICES)
        self.next_id = first_proposal_id
        self.next_protective_id = first_protective_id
        # Order ids are the gateway's, not the proposal's: one counter per
        # account, so a rewound proposal sequence does not reissue them.
        self._order_ids = itertools.count(first_proposal_id * 10)
        self.filled_stops: dict[int, dict] = {}
        self.executions: list[dict] = []
        self.sent: list[dict] = []
        # Where the trader's restore marker would be. The real trader refuses
        # every OPEN while it exists (pinned by test_restored_database_blocks_
        # opens_and_preserves_reductions); reductions pass.
        self.marker_dir = Path(marker_dir) if marker_dir is not None else None

    # -- what the executor asks -------------------------------------------

    def resolve(self, symbol, **kwargs):
        return [inst for inst in self.instruments.values() if symbol in (inst.conId, inst.symbol)]

    def proposal_store(self):
        if self.proposal_path is None:
            return None
        from trader.data.proposal_store import ProposalStore
        return ProposalStore(str(self.proposal_path))

    trading_identity = staticmethod(paper_identity)     # the trader this stands in for states paper (decision 14a)

    def propose(self, **kwargs):
        metadata = dict(kwargs.get('metadata') or {})
        store = self.proposal_store()
        if store is None:
            pid = self.next_id
            self.next_id += 1
        else:
            from trader.trading.proposal import TradeProposal
            pid = store.add(TradeProposal(
                symbol=kwargs['symbol'], action=kwargs['action'], quantity=kwargs.get('quantity'),
                amount=kwargs.get('amount'), reasoning=kwargs.get('reasoning', ''),
                source=kwargs.get('source', 'manual'), metadata=metadata,
                sec_type=kwargs.get('sec_type', 'STK'), exchange=kwargs.get('exchange', ''),
                currency=kwargs.get('currency', '')))
        self.propose_calls.append(kwargs)
        self.proposals[pid] = SimpleNamespace(
            quantity=kwargs.get('quantity'), metadata=metadata, action=kwargs['action'],
            conid=int(metadata['con_id']), strategy=str(metadata.get('strategy') or 'proposal'))
        return pid, None, None

    def opens_refused(self) -> bool:
        return self.marker_dir is not None and (self.marker_dir / RESTORE_MARKER).exists()

    def _claim(self, pid, resume):
        """MMR.approve's first half against the real store: read the row that
        carries this NUMBER, refuse one that is not PENDING, claim it by
        compare-and-swap. Returns (proposal, refusal)."""
        store = self.proposal_store()
        if store is None:
            return self.proposals[pid], None
        row = store.get(pid)
        if row is None:
            return None, FakeResult(ok=False, error=f'Proposal #{pid} not found')
        resuming = row.status == 'APPROVED' and resume
        if row.status != 'PENDING' and not resuming:
            return None, FakeResult(ok=False, error=f'Proposal #{pid} is {row.status}, not PENDING')
        if not resuming and not store.try_transition(pid, 'PENDING', 'APPROVED'):
            return None, FakeResult(ok=False, error=f'Proposal #{pid} was already claimed by another approver')
        metadata = dict(row.metadata or {})
        metadata.setdefault('client_intent_id', f'proposal:{pid}')
        return SimpleNamespace(quantity=row.quantity, metadata=metadata, action=row.action,
                               conid=int(metadata['con_id']),
                               strategy=str(metadata.get('strategy') or 'proposal')), None

    def _finish(self, pid, status, order_ids=None):
        store = self.proposal_store()
        if store is not None:
            store.try_transition(pid, 'APPROVED', status, order_ids=order_ids or [])

    def approve(self, pid, resume=False):
        self.approve_calls.append(pid)
        proposal, refusal = self._claim(pid, resume)
        if refusal is not None:
            return refusal
        if proposal.action == 'BUY' and self.opens_refused():
            self._finish(pid, 'FAILED')
            refusal = FakeResult(ok=False, error=(
                'Risk gate: broker reconciliation is required after database restore; '
                'new exposure is disabled'))
            refusal.not_submitted = True      # sdk.approve: SuccessFail.never_sent
            return refusal
        quantity = proposal.quantity or self.fill_qty
        fill = quantity if self.fill_next is None else self.fill_next
        order_id = next(self._order_ids)
        signed = fill if proposal.action == 'BUY' else -fill
        own_before = self.own(proposal.strategy, proposal.conid)
        self.broker[proposal.conid] = self.broker.get(proposal.conid, 0.0) + signed
        self.accepted.append(dict(
            orderId=order_id, orderRef=proposal.strategy, conId=proposal.conid,
            status='Filled' if fill == quantity else 'Submitted', action=proposal.action,
            orderType='MKT', totalQuantity=quantity, filled=fill,
            avgFillPrice=self.prices[proposal.conid],
            clientIntentId=proposal.metadata['client_intent_id']))
        self.sent.append(dict(kind='order', action=proposal.action, conid=proposal.conid,
                              strategy=proposal.strategy, quantity=quantity, order_id=order_id,
                              held_before=self.broker[proposal.conid] - signed, own_before=own_before))
        if fill:
            self.executions.append(dict(strategy=proposal.strategy, conid=proposal.conid,
                                        action=proposal.action, quantity=fill, order_id=order_id,
                                        intent_id=proposal.metadata['client_intent_id']))
        if self.timeout_after_submit:
            return FakeResult(ok=False, error='order submission timed out; UNKNOWN; may be live')
        self._finish(pid, 'EXECUTED', [order_id])
        return FakeResult(ok=True, obj=[order_id])

    def place_protective_order(self, **kwargs):
        result = super().place_protective_order(**kwargs)
        self.sent.append(dict(kind='stop', action=kwargs['action'], conid=int(kwargs['con_id']),
                              strategy=kwargs['order_ref'], quantity=kwargs['quantity'],
                              order_id=result.obj.order.orderId, stop_price=kwargs['aux_price'],
                              held_before=self.broker.get(int(kwargs['con_id']), 0.0),
                              own_before=self.own(kwargs['order_ref'], int(kwargs['con_id']))))
        return result

    def knows(self, order_id) -> bool:
        return (order_id in self.active_stops or order_id in self.cancelled_stops
                or order_id in self.filled_stops
                or any(row['orderId'] == order_id for row in self.accepted))

    def cancel(self, order_id):
        known = self.knows(order_id)
        self.sent.append(dict(kind='cancel', order_id=order_id, known=known))
        if not known:
            # TraderServiceApi.cancel_order answers SuccessFail.fail() for an
            # id that is not in this account's book (executioner.py
            # cancel_order_id returns None). The base fake answers success.
            self.cancel_calls.append(order_id)
            return FakeResult(ok=False, error='order does not exist in this account')
        if order_id in self.filled_stops:
            self.cancel_calls.append(order_id)
            return FakeResult(ok=True)        # too late: it already filled; the rows say so
        return super().cancel(order_id)

    # -- what the broker reports ------------------------------------------

    def positions(self):
        return pd.DataFrame([dict(conId=conid, position=quantity, avgCost=self.prices[conid])
                             for conid, quantity in self.broker.items() if quantity != 0])

    def _stop_row(self, order_id, stop, status, filled):
        return dict(orderId=order_id, orderRef=stop['order_ref'], conId=int(stop['con_id']),
                    status=status, action='SELL', orderType='STP',
                    totalQuantity=stop['quantity'], filled=filled,
                    avgFillPrice=stop['aux_price'] if filled else 0.0,
                    clientIntentId=stop.get('client_intent_id', ''))

    def trades(self):
        if not self.report_orders:
            return pd.DataFrame()
        rows = list(self.accepted)
        rows += [self._stop_row(oid, stop, 'Submitted', 0.0) for oid, stop in self.active_stops.items()]
        rows += [self._stop_row(oid, stop, 'Cancelled', stop.get('filled_before_cancel', 0.0))
                 for oid, stop in self.cancelled_stops.items()]
        rows += [self._stop_row(oid, stop, 'Filled', stop['quantity']) for oid, stop in self.filled_stops.items()]
        return pd.DataFrame(rows)

    def execution_snapshot(self, intent_id='', order_ids=None):
        snapshot = super().execution_snapshot(intent_id=intent_id, order_ids=order_ids)
        # trading_runtime.Trader.execution_snapshot states the account it read.
        snapshot.update(account=self.account, account_confirmed=True)
        return snapshot

    def working_order_trigger(self, order_id):
        """MMR.working_order_trigger: the trigger of a WORKING order in the
        trader's book (the execution snapshot's rows carry none), else None."""
        stop = self.active_stops.get(int(order_id))
        return None if stop is None else float(stop['aux_price'])

    # -- things that happen at the broker with no order of the executor's ---

    def manual_trade(self, conid: int, quantity: float) -> None:
        """The operator (or another system) buys (+) or sells (-) by hand."""
        self.broker[conid] = self.broker.get(conid, 0.0) + quantity

    def fill_stop(self, order_id: int) -> None:
        """A working protective stop triggers and fills completely."""
        stop = self.active_stops.pop(order_id)
        self.filled_stops[order_id] = stop
        conid, quantity = int(stop['con_id']), stop['quantity']
        self.broker[conid] = self.broker.get(conid, 0.0) - quantity
        self.executions.append(dict(strategy=stop['order_ref'], conid=conid, action='SELL',
                                    quantity=quantity, order_id=order_id,
                                    intent_id=stop.get('client_intent_id', '')))

    def partly_fill_stop_then_cancel(self, order_id: int, filled: float) -> None:
        """A working protective stop sells ``filled`` of its size and the rest
        of it is cancelled at the broker: reported Cancelled with that fill."""
        stop = self.active_stops.pop(order_id)
        stop['filled_before_cancel'] = float(filled)
        self.cancelled_stops[order_id] = stop
        conid = int(stop['con_id'])
        self.broker[conid] = self.broker.get(conid, 0.0) - filled
        self.executions.append(dict(strategy=stop['order_ref'], conid=conid, action='SELL',
                                    quantity=float(filled), order_id=order_id,
                                    intent_id=stop.get('client_intent_id', '')))

    # -- ground truth --------------------------------------------------------

    def own(self, strategy: str, conid: int) -> float:
        """Shares the strategy holds IN THIS ACCOUNT by the broker's executions:
        what its own orders bought, less what its own orders sold."""
        return sum(row['quantity'] if row['action'] == 'BUY' else -row['quantity']
                   for row in self.executions
                   if row['strategy'] == strategy and row['conid'] == conid)

    def working_stop_quantity(self, strategy: str, conid: int) -> float:
        return sum(stop['quantity'] for stop in self.active_stops.values()
                   if stop['order_ref'] == strategy and int(stop['con_id']) == conid)


class Clock:
    """The executor's wall clock (``AutoExecutor._now_utc``) and the bar it is
    on, moved together so an open is always decided on a fresh bar inside the
    regular session of both venues above. ``bar`` is the bare UTC digits (how
    a bar time is stored); ``make_work`` hands the executor that instant WITH
    its zone, and ``now`` is the same instant plus 70 s - one reading for the
    bar and for the clock (review.test_review_strategy_contract, "ONE ZONE")."""

    def __init__(self, bar=TS):
        self.bar = bar

    def now(self) -> dt.datetime:
        return (self.bar.tz_localize('UTC') + pd.Timedelta(seconds=70)).to_pydatetime()

    def next_bar(self, minutes: int = 1):
        self.bar = self.bar + pd.Timedelta(minutes=minutes)
        return self.bar


def executor_environment(monkeypatch, clock: Clock, protective_pct: str = '8') -> None:
    """The environment every executor scenario runs in. The cancel confirmation
    is polled by COUNT (auto_executor.CANCEL_CONFIRM_POLLS); the pause between
    polls only waits for a broker that is not there."""
    monkeypatch.delenv('MMR_AUTO_EXECUTE_DISABLED', raising=False)
    monkeypatch.delenv('MMR_AUTO_EXECUTE_LIVE', raising=False)
    monkeypatch.setenv('MMR_PROTECTIVE_STOP_PCT', protective_pct)
    monkeypatch.setattr(AutoExecutor, '_now_utc', lambda self: clock.now())
    monkeypatch.setattr(AutoExecutor, 'CANCEL_CONFIRM_POLL_S', 0.0)


def start_executor(path, broker, *, paper_trading: bool = True) -> AutoExecutor:
    """A strategy_service start on ``path``: a NEW AutoExecutor, whatever was
    there before, with the SDK's proposal store in the same database (the real
    ``ProposalStore``; see ``AccountBroker``). cooldown 0: the scenarios are
    about state, not pacing."""
    if isinstance(broker, AccountBroker):
        broker.proposal_path = Path(path)
    return AutoExecutor(str(path), paper_trading=paper_trading, cooldown_seconds=0.0,
                        sdk_factory=lambda: broker)


def stop_executor(executor: AutoExecutor) -> None:
    executor.stop()
    executor.intents.journal.close()


def signal(strategy: str, conid: int, action, bar, **kwargs):
    return make_work(strategy_name=strategy, conid=conid, action=action, bar_ts=bar, **kwargs)


# ---------------------------------------------------------------------------
# The trader side.
# ---------------------------------------------------------------------------

def durable_trader(directory, held=100, *, first_order_id: int = 1, account: str | None = None,
                   database: str | None = None):
    """The coordinated review Trader with the tracker journaled beside the
    trading database, as ``Trader.connect()`` wires it. ``first_order_id`` is
    the gateway's next order id for this session; ``database`` names the
    trading database file when the scenario shares it with other stores."""
    server = _coordinated_trader(directory, held=held)
    previous = server.order_tracker
    previous.close(timeout=1)
    if previous._journal is not None:
        previous._journal.close()
    if previous._temporary is not None:
        previous._temporary.cleanup()
    if account is not None:
        server.ib_account = account
    if database is not None:
        server.duckdb_path = str(Path(directory) / database)
    server.event_store = EventStore(server.duckdb_path)
    server.order_tracker = OrderLifecycleTracker(server.event_store)
    ids = iter(range(first_order_id, first_order_id + 500))
    server.client.ib.client.getReqId = lambda: next(ids)
    # status() reads these; the review fixture does not set them.
    server._ib_upstream_connected = True
    server._ib_upstream_error = ''
    server.data = None
    return server


def stop_trader(server) -> None:
    """Stop a trader as a process exit does: everything journaled is flushed,
    nothing is told to the broker."""
    tracker = server.order_tracker
    tracker.flush(2.0)
    tracker.close(timeout=2)
    if tracker._journal is not None:
        tracker._journal.close()
    journal = getattr(server, '_server_order_journal', None)
    if journal is not None:
        journal.journal.close()


# ---------------------------------------------------------------------------
# Both services on one trading database.
# ---------------------------------------------------------------------------

def native_stack(directory, monkeypatch, *, held, first_order_id: int = 1,
                 owner: str = 'native_owner', database: str = 'mmr.duckdb'):
    """trader_service and strategy_service on ONE trading database, as deployed.

    The real SDK propose / approve / protect / cancel against the real
    ``TraderServiceApi`` and coordinated ``Trader`` (journals, tracker beside
    the database, order book, risk gate, ``require_proposal_approval``), the
    real ``ProposalStore`` and a real ``AutoExecutor`` - all on
    ``directory/database`` and its one SQLite sidecar, which is what a backup
    snapshots and what a restart finds. Only the IB transport is the review
    fake. Built like the ``native_submit_owner`` / ``native_protection_owner``
    fixtures of tests/test_auto_executor.py, but as a function, so a scenario
    can build it AGAIN on the same directory: a restart of both services
    against a broker whose working orders the scenario then states.
    """
    import asyncio

    from review.test_review_order_contract import _stock
    from trader.data.proposal_store import ProposalStore
    from trader.messaging.trader_service_api import TraderServiceApi
    from trader.sdk import MMR
    from trader.trading.book import BookSubject
    from trader.trading.position_sizing import PortfolioState, PositionSizingConfig
    from trader.trading.risk_gate import RiskGate, RiskLimits

    sizing = PositionSizingConfig(base_position_usd=1000, min_position_usd=1, max_position_usd=10000,
                                  min_confidence_scale=0, volatility_adjustment=False)
    monkeypatch.setattr(PositionSizingConfig, 'load', staticmethod(lambda path=None: sizing))
    server = durable_trader(directory, held, first_order_id=first_order_id, database=database)
    server.risk_gate = RiskGate(RiskLimits(), server.event_store)
    server.require_proposal_approval = True
    book = BookSubject()
    server.book = book
    place = server.client.subscribe_place_order.side_effect

    async def place_and_update_book(contract, order):
        result = await place(contract, order)
        for trade in server.placed:
            if trade.order.orderId == order.orderId:
                book.add_update_trade(trade)
                break
        return result

    server.client.subscribe_place_order.side_effect = place_and_update_book
    api = TraderServiceApi(server)
    proposals = ProposalStore(server.duckdb_path)
    contract = _stock()
    ctx = SimpleNamespace(server=server, api=api, proposals=proposals, contract=contract, owner=owner,
                          path=server.duckdb_path, rpc_calls=[], cancel_calls=[], protection_calls=[])

    def place_expressive_order(**kwargs):
        ctx.rpc_calls.append(dict(kwargs))
        return asyncio.run(api.place_expressive_order(**kwargs))

    def place_standalone_order(**kwargs):
        ctx.protection_calls.append(dict(kwargs))
        return asyncio.run(api.place_standalone_order(**kwargs))

    def cancel_order(order_id):
        ctx.cancel_calls.append(order_id)
        return api.cancel_order(order_id)        # MMR.cancel returns the RPC result directly

    rpc = SimpleNamespace(
        get_trading_identity=paper_identity,            # the trader states paper (decision 14a)
        place_expressive_order=place_expressive_order,
        place_standalone_order=place_standalone_order,
        cancel_order=cancel_order,
        execution_snapshot=lambda **kwargs: asyncio.run(api.execution_snapshot(**kwargs)),
        get_trades=lambda: api.get_trades(),
        get_snapshot=lambda contract, generic: live_now(server.client.ib.tickers()[0]),
        get_fx_rates=lambda: {'USD': 1.0},
        get_account_values=lambda: {},
        resolve_contract=lambda wanted: [contract] if wanted.symbol == contract.symbol else [])
    sdk = MMR.__new__(MMR)
    sdk._prop_store = proposals
    sdk._client = SimpleNamespace(is_setup=True, rpc=lambda **kwargs: rpc)
    sdk._contract_map = {}
    # The catalogue and the optional quote are external inputs; every exact
    # contract check, the proposal metadata and the approval are the SDK's own.
    sdk.resolve = lambda symbol, **kwargs: (
        [contract] if symbol in (contract.conId, contract.symbol) else [])
    sdk.snapshot = lambda *args, **kwargs: None
    sdk._get_portfolio_state = lambda: PortfolioState()
    executor = AutoExecutor(server.duckdb_path, paper_trading=True,
                            event_store=EventStore(server.duckdb_path),
                            cooldown_seconds=0, sdk_factory=lambda: sdk)

    def work(**kwargs):
        values = dict(strategy_name=owner, conid=contract.conId, quantity=4)
        values.update(kwargs)
        return make_work(**values)

    def fill(trade, quantity=None, *, status='Filled'):
        """The broker fills an order this stack really placed."""
        assert any(existing is trade for existing in server.placed)
        cumulative = float(trade.order.totalQuantity if quantity is None else quantity)
        prior = float(trade.orderStatus.filled or 0)
        server.inventory += (cumulative - prior) * (1 if trade.order.action == 'BUY' else -1)
        trade.order.filledQuantity = cumulative
        trade.orderStatus.filled = cumulative
        trade.orderStatus.remaining = float(trade.order.totalQuantity) - cumulative
        trade.orderStatus.avgFillPrice = 10
        trade.orderStatus.status = status
        server.order_tracker.on_trade(trade)
        assert server.order_tracker.flush(timeout=2)

    def still_working(trade):
        """The broker of THIS session still has an order an earlier session
        placed: it is in the open-order answer, the session's subscription
        delivered it to the tracker, and the order book has it."""
        import copy

        from ib_async import OrderStatus, Trade
        live = Trade(trade.contract, copy.copy(trade.order), OrderStatus(
            orderId=trade.order.orderId, status='Submitted', filled=0,
            remaining=trade.order.totalQuantity))
        server.placed.append(live)
        server.order_tracker.on_trade(live)
        book.add_update_trade(live)
        return live

    def stop():
        executor.stop()
        executor.intents.journal.close()
        stop_trader(server)

    ctx.sdk, ctx.rpc, ctx.executor, ctx.book = sdk, rpc, executor, book
    ctx.work, ctx.fill, ctx.still_working, ctx.stop = work, fill, still_working, stop
    return ctx


# ---------------------------------------------------------------------------
# State-machine budgets.
# ---------------------------------------------------------------------------

def machine_settings(examples: int, steps: int, *, nightly_examples: int, nightly_steps: int,
                     find_only: bool = False):
    """Hypothesis settings for the restart machines.

    The ordinary run is small and DERANDOMIZED: the same sequences on every
    run, so a red machine is a change in the code, never a new seed. (The
    sequences are seeded from the SOURCE TEXT of the machine class a test
    runs - its code and its docstring; comments and blank lines do not count.
    Editing that class draws new sequences; editing a class it inherits from
    does not, unless its rules change.)

    The ordinary run also never SHRINKS. A machine that holds today and fails
    tomorrow has to say which invariant broke, and on which sequence, inside
    the suite's per-test timeout (60 s in the documented full-suite command).
    Minimising one failing six-step example took one to five minutes (71 to
    309 s, measured under three wrong implementations of the executor), so
    the regression would have been reported as a timeout. The first
    counterexample is printed as it was found; at this step count it is short
    enough to read.

    Set ``MMR_MACHINE_PROFILE=nightly`` for the large budget with fresh seeds
    and shrinking. ``find_only`` stops at the first counterexample without
    shrinking it in EVERY profile: for a machine that is expected to fail (a
    strict xfail), where minimising the known counterexample would only spend
    the run's time.
    """
    nightly = os.environ.get('MMR_MACHINE_PROFILE', '').strip().lower() == 'nightly'
    options = dict(
        max_examples=nightly_examples if nightly else examples,
        stateful_step_count=nightly_steps if nightly else steps,
        deadline=None, database=None, derandomize=not nightly,
        suppress_health_check=list(HealthCheck))
    if find_only or not nightly:
        options['phases'] = [Phase.generate]
    return settings(**options)


def machine_case(machine, run_settings, *, must_reach: dict):
    """``machine.TestCase`` under ``run_settings``, as a test that ALSO fails
    when its whole run never reached what it exists to examine.

    A state machine asserts its invariants over the sequences it happens to
    generate. Whether those sequences ever enter the region an invariant is
    about is decided by the world, the rules and the budget - and when they do
    not, nothing notices: the machine goes on passing, having examined
    nothing. (That is how "no order exceeds what the account holds" passed
    with the executor's clamp removed: every account held more than a lot, so
    no order was ever sized by an account's position.)

    ``must_reach`` maps the name of a counter to what it counts. The machine
    adds to ``type(self).reached`` in its ``teardown``; after the last example
    every named counter must be above zero.
    """
    base = machine.TestCase

    class MachineCase(base):
        settings = run_settings

        def runTest(self):
            machine.reached = collections.Counter()
            super().runTest()
            never = [what for name, what in must_reach.items() if not machine.reached[name]]
            assert not never, (
                f'{machine.__name__} passed without examining what it is for. In '
                f'{self.settings.max_examples} example(s) of {self.settings.stateful_step_count} step(s) '
                f'it never sent: {"; ".join(never)}. Reached: {dict(machine.reached)}. Either the world, '
                f'the rules or the budget no longer enter the region - restore that - or the code under '
                f'test no longer sends such orders at all, and then what this test states is moot: '
                f'retire it and say why. It must not go on passing.')

    # Whatever Hypothesis marks its own runTest with (its pytest plugin reads
    # the marks to report the run's statistics) holds for this one too.
    vars(MachineCase.runTest).update(vars(base.runTest))
    MachineCase.__name__ = MachineCase.__qualname__ = f'{machine.__name__}.TestCase'
    return MachineCase
