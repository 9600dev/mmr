"""Invariants of record: the daily turnover cap, over days, restarts and both order paths.

``max_daily_open_notional`` (account) and ``max_daily_open_notional_per_strategy``
(owner) are the only limits that are not per-order: they bound the OPENING
notional of a trading day, so an open / close / open / close churn cannot run
for ever with every single order passing every other check. Three things make
that true, and until now each could be changed with every test green:

  * the WINDOW — "today" is since local midnight. Counting the last hour is a
    cap that forgets; counting all history is a cap that never resets;
  * the WRITER — the budget is whatever the placement chokepoint recorded for
    each submission before the broker saw it. An order it could not value must
    say so, because the cap then refuses to open on a total it cannot trust;
  * PERSISTENCE — the budget is read back from the event store, so a restart
    (supervise() restarts a crashed service by itself) does not hand it back.

The state machine drives real orders through both order paths of the review
harness (real Trader, RiskGate, chokepoint writer, lifecycle tracker, DuckDB
EventStore) under an injected clock, and keeps a ledger of what was admitted.
Its claims:

    for ALL sequences of opens (two owners; a stock in another currency, a
    second stock in a third, an option x100; long and short), closes, clock
    advances, midnights and restarts:
      - an open is admitted exactly when the day's admitted notional plus its
        own stays within the owner's cap and the account's cap — and at the
        edge: the largest order that still fits is admitted, one share more is
        not;
      - so the notional admitted within one day never exceeds either cap;
      - nothing opened on an earlier day counts;
      - a close is never refused and consumes nothing: what the gate reads as
        the day's total, and as each owner's share, is exactly what was
        admitted;
      - once an admitted open could not be valued, no further open that day.

The account is CAD. No order is worth its own face value in base currency.

Two properties do NOT hold today and are marked xfail(strict), both BUG-25:
the audit trail charges a short-opening sell limit at its limit, not at what it
can trade at; and a submission valued later from its fill is counted without
its multiplier and without its currency.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import shutil
import tempfile
from unittest import mock

import pytest
from hypothesis import settings, strategies as st
from hypothesis.stateful import RuleBasedStateMachine, invariant, precondition, rule
from ib_async import Stock

from gate_harness import (PATHS, GateClock, audit, audit_call, bhp, gate_trader, kite, place, placed,
                          shut_down, use_real_event_store)
from trader.data.event_store import EventType, TradingEvent
from trader.trading import executioner as executioner_module
from trader.trading import risk_gate as risk_gate_module
from trader.trading.risk_gate import RiskLimits

ACCOUNT_CAP = 20_000.0          # CAD per day, whole account
OWNER_CAP = 12_000.0            # CAD per day, one owner
OWNERS = ('orb_googl', 'momentum')
MORNING = dt.datetime(2026, 3, 4, 9, 30, 0)


def nostream() -> Stock:
    """A stock nobody is streaming: a snapshot prices it, the cache does not."""
    return Stock('NOSTREAM', 'SMART', 'USD', conId=103, primaryExchange='NYSE')


# Opening orders whose value is the same for the gate and for the audit trail:
# a BUY limit (worth at most its limit) and a short-opening SELL limit at or
# above the bid (worth at least its limit). name -> (contract, action, base
# quantity, limit, multiplier, currency).
OPENS = {
    'stock-buy-at-the-ask': (audit, 'BUY', 250, 10.02, 1.0, 'USD'),
    'stock-buy-above-the-ask': (audit, 'BUY', 100, 10.50, 1.0, 'USD'),
    'stock-short-at-the-bid': (audit, 'SELL', 100, 9.98, 1.0, 'USD'),
    'stock-short-above-the-bid': (audit, 'SELL', 300, 10.40, 1.0, 'USD'),
    'yen-stock-buy': (kite, 'BUY', 200, 1503.0, 1.0, 'JPY'),
    'option-buy': (audit_call, 'BUY', 3, 5.10, 100.0, 'USD'),
}


def _limits() -> RiskLimits:
    """Only the turnover caps can bind: every other limit is out of the way."""
    return RiskLimits(max_position_size_pct=1.0, max_daily_loss=1e12, max_open_orders=10 ** 6,
                      max_signals_per_hour=10 ** 6, max_daily_open_notional=ACCOUNT_CAP,
                      max_daily_open_notional_per_strategy=OWNER_CAP)


def _a_trader(db_path, first_order_id=1, limits=None, durable_dir=None):
    """A flat trader over the DuckDB event store at ``db_path``. With
    ``durable_dir`` it is the production branch (durable intents, order ids
    reserved before the audit row) and the event store is the trader's own
    database file."""
    trader, books = gate_trader(net_liquidation=1e9, limits=limits or _limits(), durable_dir=durable_dir)
    if durable_dir is None:
        store = use_real_event_store(trader, db_path, first_order_id=first_order_id)
    else:
        store = use_real_event_store(trader, trader.duckdb_path, first_order_id=None)
    books.quote(kite(), bid=1500.0, ask=1503.0, last=1501.0)
    books.quote(audit_call(), bid=4.90, ask=5.10, last=5.00)
    books.quote(bhp(), bid=44.10, ask=44.16, last=44.12)
    books.quote_without_stream(nostream(), bid=19.90, ask=20.10, last=20.00)
    books.hold(bhp(), 10_000)                     # something to close
    return trader, books, store


def _near(a, b) -> bool:
    return abs(a - b) < 1e-6


def _opening_rows(store, since):
    rows = store.query_since(since, EventType.ORDER_SUBMITTED)
    return [row for row in rows if not (row.metadata or {}).get('exit_class')]


class TurnoverCapOverDays(RuleBasedStateMachine):
    def __init__(self):
        super().__init__()
        self.directory = tempfile.mkdtemp(prefix='mmr-turnover-machine-')
        self.db_path = f'{self.directory}/events.duckdb'
        self.clock = GateClock(MORNING)
        namespace = self.clock.namespace()
        self.patches = [mock.patch.object(risk_gate_module, 'dt', namespace),
                        mock.patch.object(executioner_module, 'dt', namespace)]
        for patch in self.patches:
            patch.start()
        self.trader, self.books, self.store = _a_trader(self.db_path)
        self.orders_sent = 0
        # The ledger: what was admitted on the clock's current day.
        self.day = MORNING.date()
        self.admitted = {owner: 0.0 for owner in OWNERS}
        self.admitted_orders = 0
        self.unvalued = 0
        self.busiest_day = 0.0
        self.days_taken_to_the_edge = 0

    def teardown(self):
        shut_down(self.trader)
        for patch in self.patches:
            patch.stop()
        shutil.rmtree(self.directory, ignore_errors=True)

    # -- the ledger -------------------------------------------------------
    def _today(self):
        """A new day starts with an empty ledger."""
        if self.clock.now().date() != self.day:
            self.day = self.clock.now().date()
            self.admitted = {owner: 0.0 for owner in OWNERS}
            self.admitted_orders = 0
            self.unvalued = 0

    def _fits(self, owner, value):
        """None when the order sits on a cap to within float summation order."""
        mine = self.admitted[owner] + value
        everyone = sum(self.admitted.values()) + value
        if _near(mine, OWNER_CAP) or _near(everyone, ACCOUNT_CAP):
            return None
        return mine <= OWNER_CAP and everyone <= ACCOUNT_CAP

    def _send(self, path, contract, action, quantity, limit, owner):
        before = len(placed(self.trader))
        result = asyncio.run(place(self.trader, path, contract, action, quantity, limit=limit,
                                   algo_name=owner))
        reached_the_broker = len(placed(self.trader)) - before
        assert reached_the_broker == (1 if result.is_success() else 0)
        self.orders_sent += reached_the_broker
        return result

    # -- what can happen ------------------------------------------------------
    @rule(path=st.sampled_from(PATHS), owner=st.sampled_from(OWNERS),
          kind=st.sampled_from(sorted(OPENS)), lots=st.integers(1, 3))
    def open(self, path, owner, kind, lots):
        self._today()
        contract, action, base_quantity, limit, multiplier, currency = OPENS[kind]
        quantity = base_quantity * lots
        value = self.books.base(quantity * limit * multiplier, currency)
        fits = self._fits(owner, value)
        result = self._send(path, contract(), action, quantity, limit, owner)
        if self.unvalued:
            assert not result.is_success(), 'an open was admitted on a total that could not be trusted'
            assert 'could not be valued' in result.error
        elif fits is not None:
            assert result.is_success() is fits, (
                f'{kind} x{lots} for {owner} worth {value:,.2f}: admitted={result.is_success()} with '
                f'{self.admitted} already admitted today ({result.error!r})')
            if not fits:
                assert 'turnover cap' in result.error
        if result.is_success():
            self.admitted[owner] += value
            self.admitted_orders += 1

    @precondition(lambda self: not self.unvalued)
    @rule(path=st.sampled_from(PATHS), owner=st.sampled_from(OWNERS))
    def open_all_that_is_left_and_then_one_share_more(self, path, owner):
        """Takes the day to the edge: as many shares as still fit under this
        owner's cap AND the account's (whichever is nearer), then one share
        more. The first is admitted, the second is not — whatever the other
        owner did, whatever the clock did since, whichever path each took.

        This is where a cap that forgets the order being judged, an account
        cap that counts one owner only, or a day that is really "the last
        hour" shows: the rules above reach a cap by chance, this one stands on
        it."""
        self._today()
        per_share = self.books.base(10.02, 'USD')             # BUY AUDIT at the ask, in CAD
        left = min(OWNER_CAP - self.admitted[owner], ACCOUNT_CAP - sum(self.admitted.values()))
        shares = int(left // per_share)
        if shares >= 1:
            value = shares * per_share
            fits = self._fits(owner, value)
            result = self._send(path, audit(), 'BUY', shares, 10.02, owner)
            if fits is not None:
                assert fits and result.is_success(), (
                    f'{shares} shares worth {value:,.2f} fit under both caps with {self.admitted} admitted '
                    f'today and were refused ({result.error!r})')
            if result.is_success():
                self.admitted[owner] += value
                self.admitted_orders += 1
        fits = self._fits(owner, per_share)
        one_more = self._send(path, audit(), 'BUY', 1, 10.02, owner)
        if fits is not None:
            assert not fits and not one_more.is_success(), (
                f'one more share ({per_share:,.2f}) was admitted over a cap with {self.admitted} admitted today')
            assert 'turnover cap' in one_more.error
        if one_more.is_success():
            self.admitted[owner] += per_share
            self.admitted_orders += 1
        self.days_taken_to_the_edge += 1

    # One unvalued open per day, and only on a day that has done some business:
    # every open after it is refused until midnight, so a machine that poisons
    # its days early spends its opens proving that one sentence again.
    @precondition(lambda self: not self.unvalued and self.admitted_orders >= 1)
    @rule(path=st.sampled_from(PATHS), owner=st.sampled_from(OWNERS), lots=st.integers(1, 3))
    def open_something_the_audit_trail_cannot_value(self, path, owner, lots):
        """A market order in an instrument with a quote on request and nothing
        streaming: the gate values it from a snapshot, the writer (which never
        awaits one) has no price."""
        self._today()
        quantity = 10 * lots
        value = self.books.base(quantity * 20.10, 'USD')          # the gate judges a BUY at the ask
        fits = self._fits(owner, value)
        result = self._send(path, nostream(), 'BUY', quantity, None, owner)
        if self.unvalued:
            assert not result.is_success() and 'could not be valued' in result.error
        elif fits is not None:
            assert result.is_success() is fits
        if result.is_success():
            self.unvalued += 1
            self.admitted_orders += 1

    @rule(path=st.sampled_from(PATHS), owner=st.sampled_from(OWNERS), quantity=st.sampled_from([10, 25]))
    def close(self, path, owner, quantity):
        """Part of the long in BHP. Never refused, whatever the day's total."""
        self._today()
        result = self._send(path, bhp(), 'SELL', quantity, 44.16, owner)
        assert result.is_success(), f'a close was refused: {result.error!r}'

    @rule(minutes=st.sampled_from([1, 7, 61, 300]))
    def time_passes(self, minutes):
        self.clock.advance(minutes=minutes)

    @rule(seconds_before=st.sampled_from([0.000001, 1, 59]))
    def it_is_almost_midnight(self, seconds_before):
        self._today()
        midnight = dt.datetime.combine(self.day + dt.timedelta(days=1), dt.time.min)
        self.clock.set(midnight - dt.timedelta(seconds=seconds_before))

    @rule(seconds_after=st.sampled_from([0, 0.000001, 3_600]))
    def midnight_passes(self, seconds_after):
        self._today()
        midnight = dt.datetime.combine(self.day + dt.timedelta(days=1), dt.time.min)
        self.clock.set(midnight + dt.timedelta(seconds=seconds_after))

    @rule()
    def the_service_restarts(self):
        """A new process over the same files: the ledger must come back with it."""
        shut_down(self.trader)
        self.trader, self.books, self.store = _a_trader(self.db_path, first_order_id=self.orders_sent + 1)

    # -- what must always be true -----------------------------------------------
    @invariant()
    def the_audit_trail_holds_exactly_what_was_admitted_today_and_it_is_within_the_caps(self):
        self._today()
        rows = _opening_rows(self.store, dt.datetime.combine(self.day, dt.time.min))
        valued = [row for row in rows if row.metadata.get('notional_evaluable')]
        assert len(rows) == self.admitted_orders
        assert len(rows) - len(valued) == self.unvalued
        for owner in OWNERS:
            charged = sum(row.metadata['notional'] for row in valued if row.strategy_name == owner)
            assert _near(charged, self.admitted[owner]), (owner, charged, self.admitted[owner])
            assert charged <= OWNER_CAP + 1e-6
        total = sum(row.metadata['notional'] for row in valued)
        assert total <= ACCOUNT_CAP + 1e-6
        assert {row.metadata.get('notional_currency') for row in rows} <= {'BASE'}
        self.busiest_day = max(self.busiest_day, total)

    @invariant()
    def the_gate_reads_the_day_as_exactly_what_was_admitted(self):
        """The invariant above reads the audit trail. This one asks the GATE
        what it makes of it — the total and each owner's share it will judge
        the next open against — and that must be the ledger: every admitted
        open, nothing from a close, nothing from yesterday, and as many
        unvalued submissions as were admitted. A close that consumed budget
        would show here at once, long before it added up to a refusal (a close
        in this machine is worth 400 to 1,000 CAD against caps of 12,000 and
        20,000)."""
        self._today()
        spent, by_owner, unvaluable, legacy = self.trader.risk_gate._daily_open_notional()
        assert _near(spent, sum(self.admitted.values())), (spent, self.admitted)
        for owner in OWNERS:
            assert _near(by_owner.get(owner, 0.0), self.admitted[owner]), (owner, by_owner, self.admitted)
        assert set(by_owner) <= set(OWNERS)
        assert (unvaluable, legacy) == (self.unvalued, 0)


# Fewer, longer runs: a cap binds after several opens, a midnight and a restart
# only mean something after that, and each of the eight rules has to come up.
TurnoverCapOverDays.TestCase.settings = settings(max_examples=15, stateful_step_count=20, deadline=None)
TestTurnoverCapOverDays = TurnoverCapOverDays.TestCase


def test_the_machine_can_stand_on_each_cap_and_on_the_day_boundary():
    """The machine's rules, scripted once: its claims are only worth something
    if the edge of each cap is a place it actually reaches."""
    per_share = 10.02 * 1.42
    machine = TurnoverCapOverDays()

    def invariants():
        machine.the_audit_trail_holds_exactly_what_was_admitted_today_and_it_is_within_the_caps()
        machine.the_gate_reads_the_day_as_exactly_what_was_admitted()

    try:
        # one owner alone: its own cap is the nearer one, and it ends within a share of it
        machine.open_all_that_is_left_and_then_one_share_more('expressive', 'orb_googl')
        assert OWNER_CAP - per_share < machine.admitted['orb_googl'] <= OWNER_CAP
        invariants()
        # a close in between is admitted and changes nothing the gate reads
        machine.close('direct', 'orb_googl', 25)
        invariants()
        # the other owner is stopped by what is left of the ACCOUNT's cap, well inside its own
        machine.open_all_that_is_left_and_then_one_share_more('direct', 'momentum')
        assert ACCOUNT_CAP - per_share < sum(machine.admitted.values()) <= ACCOUNT_CAP
        assert machine.admitted['momentum'] < OWNER_CAP - per_share
        invariants()
        # hours later, and after a restart, the day is still full for both
        machine.time_passes(300)
        machine.the_service_restarts()
        for owner in OWNERS:
            machine.open_all_that_is_left_and_then_one_share_more('expressive', owner)
        assert ACCOUNT_CAP - per_share < sum(machine.admitted.values()) <= ACCOUNT_CAP
        invariants()
        # at midnight it is empty again
        machine.midnight_passes(0)
        machine.open_all_that_is_left_and_then_one_share_more('direct', 'momentum')
        assert OWNER_CAP - per_share < machine.admitted['momentum'] <= OWNER_CAP
        assert machine.admitted['orb_googl'] == 0.0
        invariants()
        assert machine.days_taken_to_the_edge == 5
    finally:
        machine.teardown()


# ---------------------------------------------------------------------------
# The same claims as pinned scenarios (the machine's regressions of record)
# ---------------------------------------------------------------------------

@pytest.fixture
def clock(monkeypatch):
    return GateClock(MORNING).install(monkeypatch)


async def _buy(trader, path, lots=1, owner='orb_googl'):
    """BUY 250 x lots AUDIT at 10.02 USD = 3,557.10 CAD per lot."""
    return await place(trader, path, audit(), 'BUY', 250 * lots, limit=10.02, algo_name=owner)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_the_owners_cap_then_the_accounts_cap_bind_and_midnight_resets_both(tmp_path, clock, path):
    trader, _, _ = _a_trader(str(tmp_path / 'events.duckdb'))
    # 3 lots = 10,671.30 for one owner; a fourth lot would be 14,228.40 > 12,000
    assert (await _buy(trader, path, lots=3)).is_success()
    over_the_owner = await _buy(trader, path, lots=1)
    assert not over_the_owner.is_success() and 'daily turnover cap for orb_googl' in over_the_owner.error
    # the other owner: 2 lots = 7,114.20 (account 17,785.50); a third lot would make 21,342.60 > 20,000
    assert (await _buy(trader, path, lots=2, owner='momentum')).is_success()
    over_the_account = await _buy(trader, path, lots=1, owner='momentum')
    assert not over_the_account.is_success() and 'daily account turnover cap' in over_the_account.error

    clock.set(dt.datetime(2026, 3, 4, 23, 59, 59, 999999))
    assert not (await _buy(trader, path, lots=1)).is_success(), 'the last instant of the day is still the day'
    clock.set(dt.datetime(2026, 3, 5, 0, 0, 0))
    assert (await _buy(trader, path, lots=3)).is_success(), 'at midnight the day is new'
    shut_down(trader)
    assert len(placed(trader)) == 3


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_an_open_from_this_morning_still_counts_tonight(tmp_path, clock, path):
    """Nine hours later the same owner still has only what is left of today."""
    trader, _, _ = _a_trader(str(tmp_path / 'events.duckdb'))
    assert (await _buy(trader, path, lots=3)).is_success()
    for later in (dt.timedelta(minutes=2), dt.timedelta(hours=1, minutes=1), dt.timedelta(hours=9)):
        clock.set(MORNING + later)
        refused = await _buy(trader, path, lots=1)
        assert not refused.is_success() and 'daily turnover cap' in refused.error, later
    shut_down(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_the_days_budget_survives_a_restart(tmp_path, clock, path):
    """An in-memory counter would hand a crash loop a fresh budget each time."""
    db_path = str(tmp_path / 'events.duckdb')
    first, _, _ = _a_trader(db_path)
    assert (await _buy(first, path, lots=3)).is_success()
    shut_down(first)

    second, _, store = _a_trader(db_path, first_order_id=2)
    refused = await _buy(second, path, lots=1)
    assert not refused.is_success() and 'daily turnover cap for orb_googl: $10,671 opened today' in refused.error
    assert (await _buy(second, path, lots=1, owner='momentum')).is_success()
    shut_down(second)
    assert [row.metadata['notional'] for row in sorted(
        _opening_rows(store, dt.datetime(2026, 3, 4)), key=lambda row: row.order_id)] == [
        pytest.approx(10_671.30), pytest.approx(3_557.10)]


@pytest.mark.asyncio
async def test_both_order_paths_draw_on_one_budget(tmp_path, clock):
    trader, _, _ = _a_trader(str(tmp_path / 'events.duckdb'))
    assert (await _buy(trader, 'expressive', lots=2)).is_success()
    assert (await _buy(trader, 'direct', lots=1)).is_success()
    for path in PATHS:
        assert not (await _buy(trader, path, lots=1)).is_success()
    shut_down(trader)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_an_open_the_audit_trail_could_not_value_stops_every_later_open_that_day(
        tmp_path, clock, path):
    trader, _, store = _a_trader(str(tmp_path / 'events.duckdb'))
    unvalued = await place(trader, path, nostream(), 'BUY', 10, algo_name='orb_googl')
    assert unvalued.is_success(), unvalued.error
    row, = _opening_rows(store, dt.datetime(2026, 3, 4))
    assert row.metadata['notional_evaluable'] is False, 'an order with no price to hand must say so'

    for owner in OWNERS:
        refused = await _buy(trader, path, owner=owner)
        assert not refused.is_success() and 'could not be valued' in refused.error
    # a close is still an exit, and tomorrow is still tomorrow
    assert (await place(trader, path, bhp(), 'SELL', 25, limit=44.16, algo_name='orb_googl')).is_success()
    clock.set(dt.datetime(2026, 3, 5, 0, 0, 1))
    assert (await _buy(trader, path)).is_success()
    shut_down(trader)


# ---------------------------------------------------------------------------
# BUG-25
# ---------------------------------------------------------------------------

@pytest.mark.xfail(strict=True, reason=(
    'BUG-25: the ORDER_SUBMITTED record is valued from the order\'s own limit first, so a '
    'short-opening SELL limit below the market is charged at its limit (568 CAD) although it '
    'trades at the bid (5,668.64 CAD) — the day\'s total under-counts and the cap admits several. '
    'On the direct path this also needs BUG-01 fixed: there the GATE values the order at its 1.00 '
    'limit too, so with the record alone corrected the first two are still admitted'))
@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_what_the_day_is_charged_for_an_open_is_never_less_than_what_it_can_trade_at(
        tmp_path, clock, path):
    """SELL 400 AUDIT with a limit of 1.00 while the bid is 9.98 is a short of
    400 x 9.98 USD = 5,668.64 CAD the moment it is sent. Under a 7,000 CAD cap
    one such order fits and a second does not — whatever limit was typed."""
    limits = RiskLimits(max_position_size_pct=1.0, max_signals_per_hour=10 ** 6,
                        max_daily_open_notional=7_000.0)
    trader, _, store = _a_trader(str(tmp_path / 'events.duckdb'), limits=limits)
    outcomes = [await place(trader, path, audit(), 'SELL', 400, limit=1.00, algo_name='orb_googl')
                for _ in range(4)]
    shut_down(trader)
    charged = [row.metadata['notional'] for row in _opening_rows(store, dt.datetime(2026, 3, 4))]
    assert [outcome.is_success() for outcome in outcomes] == [True, False, False, False]
    assert charged == [pytest.approx(400 * 9.98 * 1.42)]


@pytest.mark.xfail(strict=True, reason=(
    'BUG-25: a submission the writer could not value is later valued by the gate as fill price x '
    'quantity, with no contract multiplier and no FX conversion — 10 option contracts filled at '
    '5.00 USD count as 50 where the base-currency figure is 7,100 CAD — and the next open is admitted'))
@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_every_term_of_the_days_total_is_base_currency_with_its_multiplier(tmp_path, clock, path):
    """Ten option contracts bought at the market with nothing streaming are
    recorded as "could not value". They fill at 5.00 USD: 10 x 5.00 x 100 x
    1.42 = 7,100 CAD of opening notional. Under an 8,000 CAD cap a further
    1,422.84 CAD does not fit — or, if the fill cannot be converted, the day's
    total is unknown and the open is refused for that. Either way it is not
    admitted."""
    limits = RiskLimits(max_position_size_pct=1.0, max_signals_per_hour=10 ** 6,
                        max_daily_open_notional=8_000.0)
    # The production branch: the order id is reserved before the audit row is
    # written, so the row carries it and a fill can be matched to it.
    trader, books, store = _a_trader(None, limits=limits, durable_dir=tmp_path)
    books.quote_without_stream(audit_call(), bid=4.90, ask=5.10, last=5.00)
    bought = await place(trader, path, audit_call(), 'BUY', 10, algo_name='orb_googl')
    assert bought.is_success(), bought.error
    order_id = trader.placed[-1].order.orderId
    row, = _opening_rows(store, dt.datetime(2026, 3, 4))
    assert (row.order_id, row.metadata['notional_evaluable']) == (order_id, False)
    # the fill, as the lifecycle tracker records one
    store.append(TradingEvent(EventType.ORDER_FILLED, clock.now(), 'orb_googl', conid=200, symbol='AUDIT',
                              action='BUY', quantity=10.0, price=5.00, order_id=order_id,
                              metadata={'price_evaluable': True}))
    clock.advance(minutes=5)
    further = await place(trader, path, audit(), 'BUY', 100, limit=10.02, algo_name='orb_googl')
    shut_down(trader)
    assert not further.is_success()
