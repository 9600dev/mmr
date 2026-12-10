"""Invariant of record: what a symbol resolves to while the catalogue changes under it.

A Hypothesis RuleBasedStateMachine drives the REAL resolution stack - the SDK,
the service's ``resolve_symbol`` / ``resolve_contract`` and two real
``UniverseAccessor`` objects on one temporary DuckDB file (trader_service's
own, which lives for the whole run and remembers its answers, and "another
process": an `mmr universe ...` command) - through arbitrary interleavings of

    add a row / remove a row / replace a row / delete a universe
        ... through the service's accessor, or through the other one
    a trader restart (the wipe of the `portfolio` universe)
    resolve a ticker without hints / with an exchange or a currency / a conId
        ... by the running service, or by a fresh process

and compares every answer with a model written out below. IB is a script that
lists two BHP listings (Sydney and the New York ADR), two STM listings in ONE
currency (Paris and Milan) and one AMD.

Three statements.

1. TODAY's answers, pinned by name. A ticker is answered by the catalogue rows
   the running service sees - which are the rows it REMEMBERS once a question
   has been answered, until it writes a universe itself - and IB is consulted
   only when that is empty (or when no row satisfies the hints). One conId is
   the answer; several are a refusal naming them; none is a refusal. A fresh
   process always answers from the store. The writers do what they say.
   This is the behaviour at a46ee8a, including its two defects, written down
   so that it cannot change unnoticed in EITHER direction.

2. ``xfail(strict)``, BUG-96 / owner decision 19: a hit served from the
   service's memory is a row the store still holds - i.e. the running service
   and a fresh process give the same answer. Today a listing another process
   replaced or removed keeps being answered until the service writes or
   restarts.

3. ``xfail(strict)``, BUG-71 / owner decision 19: an unhinted ticker never
   resolves to a listing IB would call ambiguous without saying so. Today the
   single local row is the answer although IB lists another.

The model is not imported from the implementation. The counterexamples of 2
and 3 are also pinned as plain deterministic tests at the end of the file.
"""
from __future__ import annotations

import os
import re
import shutil
import tempfile

import pytest
from hypothesis import HealthCheck, Phase, settings, strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, rule
from ib_async import Contract

from catalogue_harness import (
    AMD, BHP_ADR, BHP_ASX, LIBRARY, STM_MILAN, STM_PARIS, Service, definition, listings, sdk_for,
)
from trader.data.data_access import SecurityDefinition
from trader.data.duckdb_store import DuckDBConnection
from trader.data.universe import Universe, UniverseAccessor
from trader.trading.trading_runtime import Trader

# ---------------------------------------------------------------------------
# The world
# ---------------------------------------------------------------------------

IB_LISTS = (BHP_ASX, BHP_ADR, STM_PARIS, STM_MILAN, AMD)           # two, two (one currency), one
IB = listings(*IB_LISTS)

# What a writer can store. The Sydney listing has TWO stored forms (the home-listing row a
# download writes and the SMART row the trader writes for a holding): one conId, two rows.
ROWS = [definition(**BHP_ASX), definition(**dict(BHP_ASX, exchange='SMART')), definition(**BHP_ADR),
        definition(**STM_PARIS), definition(**STM_MILAN), definition(**AMD)]
UNIVERSES = ['portfolio', 'downloads', 'watch']                    # today's precedence, in this order
TICKERS = ['BHP', 'STM', 'AMD', 'NOPE']
CON_IDS = [4036812, 4721, 1001, 1002, 4391, 31337]
EXCHANGES = ['', 'ASX', 'NYSE', 'SBF', 'NASDAQ']
CURRENCIES = ['', 'AUD', 'USD', 'EUR']
VIA = ['the service', 'another process']


def ib_rows(**question):
    return [SecurityDefinition.from_contract_details(d) for d in IB(Contract(secType='STK', **question)
                                                                    if 'symbol' in question else Contract(**question))]


def listed_at_ib(ticker):
    return frozenset(row['con_id'] for row in IB_LISTS if row['symbol'] == ticker)


def brief(rows_by_key):
    """A catalogue (or the service's memory) in a form a failure message can carry."""
    return {key: [(row.conId, row.exchange) for row in rows] for key, rows in rows_by_key.items()}


def ask(sdk, service, symbol, exchange='', currency=''):
    """One resolution through the real SDK: ('ONE' | 'AMBIGUOUS' | 'REFUSED', the conIds named,
    whether IB was consulted)."""
    before = len(service.ib_requests)
    try:
        contract = sdk._resolve_contract(symbol, exchange=exchange, currency=currency)
        kind, named = 'ONE', frozenset({contract.conId})
    except ValueError as refusal:
        named = frozenset(int(n) for n in re.findall(r'\d+', str(refusal).partition('conIds')[2].partition(';')[0]))
        kind = 'AMBIGUOUS' if named else 'REFUSED'
    return kind, named, len(service.ib_requests) > before


# ---------------------------------------------------------------------------
# The machine
# ---------------------------------------------------------------------------

def catalogue_machine(name, *, tickers, exchanges, currencies, con_ids, rows=ROWS, vias=VIA, restarts=True,
                      statement=None, warm=None):
    """Build a machine over the given questions, rows and writers. ``statement(machine, question,
    outcome)`` is an extra claim checked after every resolution by the running service."""

    class Machine(RuleBasedStateMachine):
        def __init__(self):
            super().__init__()
            self._dir = tempfile.mkdtemp(prefix='mmr_invariant_catalogue_')
            self.db = os.path.join(self._dir, 'catalogue.duckdb')
            self.accessors = {'the service': UniverseAccessor(self.db, LIBRARY),
                              'another process': UniverseAccessor(self.db, LIBRARY)}
            self.service = Service(self.accessors['the service'], ib=IB)
            self.sdk = sdk_for(self.service)
            # ---- the model ----
            self.store = {}                  # universe -> rows: what is on disk
            self.remembered = {}             # (symbol, exchange) -> rows the service answered with

        def teardown(self):
            DuckDBConnection._instances.pop(self.db, None)
            shutil.rmtree(self._dir, ignore_errors=True)

        # ---- the model: TODAY's rule, written out ----

        def on_disk(self, symbol, exchange):
            return tuple(row for universe in UNIVERSES if universe in self.store for row in self.store[universe]
                         if (row.conId == symbol if type(symbol) is int else row.symbol == symbol)
                         and (not exchange or exchange in (row.exchange, row.primaryExchange)))

        def service_sees(self, symbol, exchange):
            """The running service: an answer, once given, is repeated from memory; an empty
            answer is not remembered."""
            key = (symbol, exchange)
            if key not in self.remembered:
                rows = self.on_disk(symbol, exchange)
                if not rows:
                    return rows
                self.remembered[key] = rows
            return self.remembered[key]

        def todays_answer(self, catalogue, symbol, exchange, currency):
            def satisfies(row):
                return ((type(symbol) is not int or row.conId == symbol)
                        and (not exchange or exchange in (row.exchange, row.primaryExchange))
                        and (not currency or row.currency == currency))

            consulted_ib = False
            rows = catalogue(symbol, exchange)
            candidates = list(dict.fromkeys(rows[:1] if type(symbol) is int else rows))
            if not candidates:
                consulted_ib = True
                candidates = (ib_rows(conId=symbol) if type(symbol) is int
                              else ib_rows(symbol=symbol, exchange=exchange, currency=currency))
            matching = [row for row in candidates if satisfies(row)]
            if candidates and not matching and type(symbol) is str and (exchange or currency):
                consulted_ib = True
                matching = [row for row in ib_rows(symbol=symbol, exchange=exchange, currency=currency)
                            if satisfies(row)]
            named = frozenset(row.conId for row in matching)
            kind = 'ONE' if len(named) == 1 else ('AMBIGUOUS' if named else 'REFUSED')
            return kind, (named if kind != 'REFUSED' else frozenset()), consulted_ib

        # ---- writers ----

        def wrote(self, universe, via):
            if via == 'the service':
                self.remembered.clear()      # its own write makes the service forget
            on_disk = UniverseAccessor(self.db, LIBRARY).get(universe).security_definitions
            assert on_disk == self.store.get(universe, []), (
                f'{universe} holds {brief({universe: on_disk})}, the writer was asked for {brief(self.store)}')

        @rule(universe=st.sampled_from(UNIVERSES), row=st.sampled_from(rows), via=st.sampled_from(vias))
        def add_a_row(self, universe, row, via):
            self.accessors[via].insert(universe, row)
            self.store.setdefault(universe, []).append(row)
            self.wrote(universe, via)

        @rule(universe=st.sampled_from(UNIVERSES), position=st.integers(0, 3), via=st.sampled_from(vias))
        def remove_a_row(self, universe, position, via):
            rows = self.store.get(universe)
            if not rows:
                return
            kept = list(rows)
            del kept[position % len(kept)]
            self.accessors[via].update(Universe(universe, list(kept)))
            self.store[universe] = kept
            self.wrote(universe, via)

        @rule(universe=st.sampled_from(UNIVERSES), position=st.integers(0, 3), row=st.sampled_from(rows),
              via=st.sampled_from(vias))
        def replace_a_row(self, universe, position, row, via):
            rows = list(self.store.get(universe) or [None])
            rows[position % len(rows)] = row
            self.accessors[via].update(Universe(universe, list(rows)))
            self.store[universe] = rows
            self.wrote(universe, via)

        @rule(universe=st.sampled_from(UNIVERSES), via=st.sampled_from(vias))
        def delete_a_universe(self, universe, via):
            self.accessors[via].delete(universe)
            self.store.pop(universe, None)
            self.wrote(universe, via)

        if restarts:
            @rule()
            def the_trader_restarts(self):
                """Trader.connect()'s wipe: `portfolio` is emptied through the service's accessor."""
                Trader.clear_portfolio_universe(self.service.trader)
                self.store['portfolio'] = []
                self.wrote('portfolio', 'the service')

        # ---- readers ----

        def resolve(self, symbol, exchange, currency):
            outcome = ask(self.sdk, self.service, symbol, exchange, currency)
            expected = self.todays_answer(self.service_sees, symbol, exchange, currency)
            assert outcome == expected, (
                f'{symbol!r} (exchange {exchange!r}, currency {currency!r}): the running service answered '
                f'{outcome}; today\'s rule gives {expected}; on disk {brief(self.store)}; '
                f'remembered {brief(self.remembered)}')
            if statement is not None:
                statement(self, (symbol, exchange, currency), outcome)

        @rule(ticker=st.sampled_from(tickers))
        def resolve_a_ticker_without_hints(self, ticker):
            self.resolve(ticker, '', '')

        @rule(ticker=st.sampled_from(tickers), exchange=st.sampled_from(exchanges),
              currency=st.sampled_from(currencies))
        def resolve_a_ticker_with_hints(self, ticker, exchange, currency):
            self.resolve(ticker, exchange, currency)

        @rule(con_id=st.sampled_from(con_ids))
        def resolve_a_conid(self, con_id):
            self.resolve(con_id, '', '')

        @rule(symbol=st.sampled_from(tickers + con_ids), exchange=st.sampled_from(exchanges),
              currency=st.sampled_from(currencies))
        def a_fresh_process_resolves(self, symbol, exchange, currency):
            """A process started now has nothing remembered: it answers from the store."""
            if type(symbol) is int:
                exchange = currency = ''
            fresh = Service(UniverseAccessor(self.db, LIBRARY), ib=IB)
            outcome = ask(sdk_for(fresh), fresh, symbol, exchange, currency)
            expected = self.todays_answer(self.on_disk, symbol, exchange, currency)
            assert outcome == expected, (
                f'{symbol!r} (exchange {exchange!r}, currency {currency!r}): a fresh process answered '
                f'{outcome}; today\'s rule gives {expected}; on disk {brief(self.store)}')

        if warm is not None:
            @initialize()
            def start_with_an_answer_already_given(self):
                warm(self)

    Machine.__name__ = Machine.__qualname__ = name
    if statement is None:
        # Sized to stay well inside the suite's 60 s per-test limit on a busy machine (each step
        # is a handful of DuckDB opens); 400 examples of 30 steps were run once when this was
        # written and found nothing.
        Machine.TestCase.settings = settings(max_examples=20, stateful_step_count=20, deadline=None,
                                             suppress_health_check=[HealthCheck.too_slow])
    else:
        # A statement today's code violates: the same examples on every run, and no shrinking -
        # the smallest counterexample is pinned as a plain test at the end of this file.
        Machine.TestCase.settings = settings(max_examples=30, stateful_step_count=25, deadline=None,
                                             derandomize=True, phases=[Phase.generate],
                                             suppress_health_check=[HealthCheck.too_slow])
    return Machine


# ---------------------------------------------------------------------------
# 1. TODAY's answers
# ---------------------------------------------------------------------------

CatalogueToday = catalogue_machine(
    'CatalogueToday', tickers=TICKERS, exchanges=EXCHANGES, currencies=CURRENCIES, con_ids=CON_IDS)
TestCatalogueAnswersToday = CatalogueToday.TestCase


# ---------------------------------------------------------------------------
# 2. A hit served from memory is a row the store still holds (BUG-96)
# ---------------------------------------------------------------------------

def the_running_service_and_a_fresh_process_agree(machine, question, outcome):
    symbol, exchange, currency = question
    fresh = Service(UniverseAccessor(machine.db, LIBRARY), ib=IB)
    fresh_outcome = ask(sdk_for(fresh), fresh, symbol, exchange, currency)
    assert outcome[:2] == fresh_outcome[:2], (
        f'{symbol!r}: the running service says {outcome[:2]}, a process started now says {fresh_outcome[:2]} '
        f'- the service answered from memory with rows the store no longer holds; on disk '
        f'{brief(machine.store)}')


def _a_watchlist_row_already_resolved(machine):
    machine.accessors['another process'].insert('watch', definition(**BHP_ADR))
    machine.store['watch'] = [definition(**BHP_ADR)]
    machine.resolve('BHP', '', '')


# Only another process writes here (the service never has a reason to forget), and every row it
# can write is a BHP listing: whatever it does, the running service must answer as a fresh one.
CatalogueFreshness = catalogue_machine(
    'CatalogueFreshness', tickers=['BHP'], exchanges=['', 'ASX'], currencies=[''], con_ids=[4721, 4036812],
    rows=ROWS[:3], vias=['another process'], restarts=False,
    statement=the_running_service_and_a_fresh_process_agree, warm=_a_watchlist_row_already_resolved)
TestAHitServedFromMemoryIsARowTheStoreStillHolds = pytest.mark.xfail(strict=True, reason=(
    'BUG-96: the resolver cache serves a hit for the life of the process; a listing another process removed '
    'or replaced keeps being answered until the service writes a universe or restarts (owner decision 19)'))(
    CatalogueFreshness.TestCase)


# ---------------------------------------------------------------------------
# 3. An unhinted ticker is never one of several listings, silently (BUG-71)
# ---------------------------------------------------------------------------

def an_unhinted_ticker_is_the_only_listing_ib_knows(machine, question, outcome):
    symbol, exchange, currency = question
    kind, named, _ = outcome
    if type(symbol) is str and not exchange and not currency and kind == 'ONE':
        assert listed_at_ib(symbol) == named, (
            f'{symbol!r} resolved to conId {sorted(named)} with no hint; IB lists {sorted(listed_at_ib(symbol))} '
            f'and nothing said so; on disk {brief(machine.store)}')


# The catalogue can only ever hold ONE of the two listings IB has for BHP and for STM (and
# AMD, which has one): the shape in which the single local row is traded unannounced.
CatalogueUnhinted = catalogue_machine(
    'CatalogueUnhinted', tickers=['BHP', 'STM', 'AMD'], exchanges=[''], currencies=[''], con_ids=[4391],
    rows=[ROWS[0], ROWS[3], ROWS[5]], restarts=False, statement=an_unhinted_ticker_is_the_only_listing_ib_knows)
TestAnUnhintedTickerIsNeverOneOfSeveralListings = pytest.mark.xfail(strict=True, reason=(
    'BUG-71: a bare ticker resolves to whichever single listing the local catalogue holds although IB lists '
    'another, and nothing says so (owner decision 19)'))(CatalogueUnhinted.TestCase)


# ---------------------------------------------------------------------------
# The counterexamples, pinned
# ---------------------------------------------------------------------------

@pytest.fixture
def two_processes(tmp_path):
    db = str(tmp_path / 'catalogue.duckdb')
    service = Service(UniverseAccessor(db, LIBRARY), ib=IB)
    return db, service, sdk_for(service), UniverseAccessor(db, LIBRARY)


def _fresh(db, symbol):
    fresh = Service(UniverseAccessor(db, LIBRARY), ib=IB)
    return ask(sdk_for(fresh), fresh, symbol)[:2]


@pytest.mark.xfail(strict=True, reason='BUG-96: a listing another process replaced or removed keeps being '
                                       'answered by the running service (owner decision 19)')
@pytest.mark.parametrize('edit', ['re-pointed to the Sydney listing', 'universe deleted', 'row removed'])
def test_pinned_the_running_service_follows_a_listing_another_process_changed(two_processes, edit):
    """The operator corrects a wrong watchlist row with `mmr universe ...` (another process).
    The running service, which has already resolved the ticker, answers as a fresh process
    does. Today it keeps answering with the ADR (conId 4721)."""
    db, service, sdk, other = two_processes
    other.update(Universe('watch', [definition(**BHP_ADR)]))
    assert ask(sdk, service, 'BHP')[:2] == ('ONE', frozenset({4721}))
    if edit == 're-pointed to the Sydney listing':
        other.update(Universe('watch', [definition(**BHP_ASX)]))
    elif edit == 'universe deleted':
        other.delete('watch')
    else:
        other.update(Universe('watch', []))
    assert ask(sdk, service, 'BHP')[:2] == _fresh(db, 'BHP')


def test_pinned_the_services_own_write_is_seen_at_once(two_processes):
    """The half that holds: a write through the service's own accessor (a new position, the
    wipe at start) makes it forget, whatever another process had done before."""
    db, service, sdk, other = two_processes
    other.update(Universe('watch', [definition(**BHP_ADR)]))
    assert ask(sdk, service, 'BHP')[:2] == ('ONE', frozenset({4721}))
    other.update(Universe('watch', [definition(**BHP_ASX)]))
    Trader.clear_portfolio_universe(service.trader)                # the service writes a universe
    assert ask(sdk, service, 'BHP')[:2] == _fresh(db, 'BHP') == ('ONE', frozenset({4036812}))


def test_pinned_a_listing_another_process_adds_after_a_miss_is_seen(two_processes):
    """And an empty answer is never remembered: a row another process adds is found."""
    db, service, sdk, other = two_processes
    assert ask(sdk, service, 'AMD') == ('ONE', frozenset({4391}), True)       # nothing local: IB
    other.insert('watch', definition(**AMD))
    assert ask(sdk, service, 'AMD') == ('ONE', frozenset({4391}), False)      # now the catalogue


@pytest.mark.xfail(strict=True, reason='BUG-71: the single local listing answers an unhinted ticker although IB '
                                       'lists another (owner decision 19)')
@pytest.mark.parametrize('local', [BHP_ASX, BHP_ADR, STM_PARIS], ids=['BHP.ASX', 'BHP.ADR', 'STM.PARIS'])
def test_pinned_one_local_row_of_a_ticker_with_two_listings_is_not_resolved_silently(two_processes, local):
    db, service, sdk, other = two_processes
    other.insert('watch', definition(**local))
    kind, named, _ = ask(sdk, service, local['symbol'])
    assert kind != 'ONE' or named == listed_at_ib(local['symbol']), (
        f"{local['symbol']} resolved to {sorted(named)}; IB lists {sorted(listed_at_ib(local['symbol']))}")
