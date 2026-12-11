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
    the question a running stack repeats: one the service has answered before,
        asked again - on its own, or straight after a writer changed the
        listings it was answered from

IB is a script that lists two BHP listings (Sydney and the New York ADR), two
STM listings in ONE currency (Paris and Milan) and one AMD.

Three statements, each checked by its OWN machine. A machine checks its
statement and the writers' bookkeeping (a universe holds what the writer was
asked for) - nothing else, so that the day a defect is fixed its statement
passes and its ``xfail(strict)`` expires.

1. TODAY's answers, pinned by name (``TestCatalogueAnswersToday``). Every
   answer is compared with a model written out below: a ticker is answered by
   the catalogue rows the running service sees - which are the rows it
   REMEMBERS once a question has been answered, until it writes a universe
   itself - and IB is consulted only when that is empty (or when no row
   satisfies the hints). One conId is the answer; several are a refusal naming
   them; none is a refusal. A fresh process always answers from the store.
   This is the behaviour at a46ee8a, including its two defects, written down
   so that it cannot change unnoticed in EITHER direction. Every run starts
   where a running stack is - a catalogue another process filled and questions
   the service has answered from it - and passes through the three things the
   service's memory does (its own write makes it forget; an empty answer is
   not remembered; an answer IS remembered, and repeated after another process
   changed its listings). The state this statement is about - memory and store
   disagree - is three steps deep, and a random walk from an empty catalogue
   almost never arrives there: in twenty runs of the first form of this
   machine not one answer in 2,304 would have differed had the service
   remembered nothing.

2. ``xfail(strict)``, BUG-96 / owner decision 19: a hit served from the
   service's memory is a row the store still holds - i.e. the running service
   and a fresh process give the same answer. Today a listing another process
   replaced or removed keeps being answered until the service writes or
   restarts.

3. ``xfail(strict)``, BUG-71 / owner decision 19: an unhinted ticker never
   resolves to a listing IB would call ambiguous without saying so. Today the
   single local row is the answer although IB lists another.

The model is not imported from the implementation. The counterexamples of 2
and 3 are also pinned as plain deterministic tests at the end of the file,
beside the two halves of the service's memory that do hold; those state what
they claim against a process started at that moment, never against a constant
that is only true while the other defect is there.
"""
from __future__ import annotations

import os
import re
import shutil
import tempfile

import pytest
from hypothesis import HealthCheck, Phase, settings, strategies as st
from hypothesis.stateful import RuleBasedStateMachine, initialize, precondition, rule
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
EDITS = ['another listing of it is added', 'its rows are removed', 'its row is re-pointed', 'its universe is deleted']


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


def a_fresh_process_asks(db, symbol, exchange='', currency=''):
    """The same question put to a process started at this moment: nothing remembered."""
    fresh = Service(UniverseAccessor(db, LIBRARY), ib=IB)
    return ask(sdk_for(fresh), fresh, symbol, exchange, currency)


# ---------------------------------------------------------------------------
# The machine
# ---------------------------------------------------------------------------

def catalogue_machine(name, *, tickers, exchanges, currencies, con_ids, rows=ROWS, vias=VIA, restarts=True,
                      statement=None, start=None):
    """Build a machine over the given questions, rows and writers.

    With ``statement`` the machine checks THAT claim - ``statement(machine, question, outcome)``
    after every resolution by the running service - and nothing about today's answers.
    Without one it is the TODAY machine: every answer is compared with the model written out
    in it. ``start(machine, data)`` runs once, before any rule.
    """

    class Machine(RuleBasedStateMachine):
        def __init__(self):
            super().__init__()
            self._dir = tempfile.mkdtemp(prefix='mmr_invariant_catalogue_')
            self.db = os.path.join(self._dir, 'catalogue.duckdb')
            self.accessors = {'the service': UniverseAccessor(self.db, LIBRARY),
                              'another process': UniverseAccessor(self.db, LIBRARY)}
            self.service = Service(self.accessors['the service'], ib=IB)
            self.sdk = sdk_for(self.service)
            # ---- bookkeeping: what the writers were asked for, what the service was asked ----
            self.store = {}                  # universe -> rows: what is on disk
            self.asked = []                  # every question put to the running service, in order
            # ---- the model of TODAY's memory (the TODAY machine only) ----
            self.remembered = {}             # (symbol, exchange) -> rows the service answered with

        def teardown(self):
            DuckDBConnection._instances.pop(os.path.realpath(self.db), None)   # the registry's own key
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
                found = self.on_disk(symbol, exchange)
                if not found:
                    return found
                self.remembered[key] = found
            return self.remembered[key]

        def todays_answer(self, catalogue, symbol, exchange, currency):
            def satisfies(row):
                return ((type(symbol) is not int or row.conId == symbol)
                        and (not exchange or exchange in (row.exchange, row.primaryExchange))
                        and (not currency or row.currency == currency))

            consulted_ib = False
            found = catalogue(symbol, exchange)
            candidates = list(dict.fromkeys(found[:1] if type(symbol) is int else found))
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
            """Bookkeeping, checked in every machine: the universe holds what the writer was
            asked for (read back from the store: ``get`` remembers nothing)."""
            if via == 'the service':
                self.remembered.clear()      # its own write makes the service forget
            on_disk = self.accessors['another process'].get(universe).security_definitions
            assert on_disk == self.store.get(universe, []), (
                f'{universe} holds {brief({universe: on_disk})}, the writer was asked for {brief(self.store)}')

        def add(self, universe, row, via):
            self.accessors[via].insert(universe, row)
            self.store.setdefault(universe, []).append(row)
            self.wrote(universe, via)

        def rewrite(self, universe, kept, via):
            self.accessors[via].update(Universe(universe, list(kept)))
            self.store[universe] = list(kept)
            self.wrote(universe, via)

        def delete(self, universe, via):
            self.accessors[via].delete(universe)
            self.store.pop(universe, None)
            self.wrote(universe, via)

        @rule(universe=st.sampled_from(UNIVERSES), row=st.sampled_from(rows), via=st.sampled_from(vias))
        def add_a_row(self, universe, row, via):
            self.add(universe, row, via)

        @rule(universe=st.sampled_from(UNIVERSES), position=st.integers(0, 3), via=st.sampled_from(vias))
        def remove_a_row(self, universe, position, via):
            held = self.store.get(universe)
            if not held:
                return
            kept = list(held)
            del kept[position % len(kept)]
            self.rewrite(universe, kept, via)

        @rule(universe=st.sampled_from(UNIVERSES), position=st.integers(0, 3), row=st.sampled_from(rows),
              via=st.sampled_from(vias))
        def replace_a_row(self, universe, position, row, via):
            held = list(self.store.get(universe) or [None])
            held[position % len(held)] = row
            self.rewrite(universe, held, via)

        @rule(universe=st.sampled_from(UNIVERSES), via=st.sampled_from(vias))
        def delete_a_universe(self, universe, via):
            self.delete(universe, via)

        if restarts:
            @rule()
            def the_trader_restarts(self):
                """Trader.connect()'s wipe: `portfolio` is emptied through the service's accessor."""
                Trader.clear_portfolio_universe(self.service.trader)
                self.store['portfolio'] = []
                self.wrote('portfolio', 'the service')

        # ---- readers ----

        def resolve(self, symbol, exchange, currency):
            """One question to the running service, judged by this machine's ONE statement."""
            outcome = ask(self.sdk, self.service, symbol, exchange, currency)
            self.asked.append((symbol, exchange, currency))
            if statement is not None:
                statement(self, (symbol, exchange, currency), outcome)
                return
            expected = self.todays_answer(self.service_sees, symbol, exchange, currency)
            assert outcome == expected, (
                f'{symbol!r} (exchange {exchange!r}, currency {currency!r}): the running service answered '
                f'{outcome}; today\'s rule gives {expected}; on disk {brief(self.store)}; '
                f'remembered {brief(self.remembered)}')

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

        # ---- the questions a running stack repeats ----

        def a_question_asked_before(self, data):
            return data.draw(st.sampled_from(list(dict.fromkeys(self.asked))), label='a question asked before')

        @precondition(lambda self: bool(self.asked))
        @rule(data=st.data())
        def the_service_is_asked_again(self, data):
            self.resolve(*self.a_question_asked_before(data))

        def its_listings_change_and_it_is_asked_again(self, data, via, question=None):
            """A writer changes the stored listings of the instrument a question was about (one
            the service was asked before, unless given), and the running service is asked that
            question again. Returns the question."""
            symbol, exchange, currency = question = question or self.a_question_asked_before(data)
            about = [row for row in rows if (row.conId == symbol if type(symbol) is int else row.symbol == symbol)]
            about = about or rows                                  # a symbol nobody can store: any row
            holders = [universe for universe in UNIVERSES
                       if any(row in about for row in self.store.get(universe, []))]
            # nothing of it is stored: the one change there can be is that a listing appears
            edit = data.draw(st.sampled_from(EDITS if holders else EDITS[:1]), label='edit')
            if edit == 'another listing of it is added':
                stored = {row.conId for universe in holders for row in self.store[universe] if row in about}
                new = [row for row in about if row.conId not in stored] or about   # one not held yet, if any
                self.add(data.draw(st.sampled_from(UNIVERSES), label='universe'),
                         data.draw(st.sampled_from(new), label='row'), via)
            elif edit == 'its rows are removed':
                for universe in holders:                           # from every universe that holds one
                    self.rewrite(universe, [row for row in self.store[universe] if row not in about], via)
            else:
                universe = data.draw(st.sampled_from(holders), label='universe')
                held = self.store[universe]
                if edit == 'its row is re-pointed':
                    at = next(index for index, row in enumerate(held) if row in about)
                    other = data.draw(st.sampled_from(rows), label='row')
                    self.rewrite(universe, held[:at] + [other] + held[at + 1:], via)
                else:
                    self.delete(universe, via)
            self.resolve(symbol, exchange, currency)
            return question

        def memory_and_store_disagree(self, symbol, exchange, currency):
            """The TODAY model's own reading: would a process started now name other instruments
            for this question than the running service, which remembers, does?"""
            remembered = self.remembered.get((symbol, exchange))
            return remembered is not None and (
                self.todays_answer(lambda *key: remembered, symbol, exchange, currency)[:2]
                != self.todays_answer(self.on_disk, symbol, exchange, currency)[:2])

        @precondition(lambda self: bool(self.asked))
        @rule(data=st.data(), via=st.sampled_from(vias))
        def the_listings_of_a_question_change_and_it_is_asked_again(self, data, via):
            self.its_listings_change_and_it_is_asked_again(data, via)

        if statement is None:
            @rule(symbol=st.sampled_from(tickers + con_ids), exchange=st.sampled_from(exchanges),
                  currency=st.sampled_from(currencies))
            def a_fresh_process_resolves(self, symbol, exchange, currency):
                """A process started now has nothing remembered: it answers from the store."""
                if type(symbol) is int:
                    exchange = currency = ''
                outcome = a_fresh_process_asks(self.db, symbol, exchange, currency)
                expected = self.todays_answer(self.on_disk, symbol, exchange, currency)
                assert outcome == expected, (
                    f'{symbol!r} (exchange {exchange!r}, currency {currency!r}): a fresh process answered '
                    f'{outcome}; today\'s rule gives {expected}; on disk {brief(self.store)}')

        if start is not None:
            @initialize(data=st.data())
            def where_a_running_stack_is(self, data):
                start(self, data)

    Machine.__name__ = Machine.__qualname__ = name
    if statement is None:
        # Sized to stay well inside the suite's 60 s per-test limit on a busy machine (each step
        # is a handful of DuckDB opens). No shrinking: a step costs tens of milliseconds, a
        # shrink runs for minutes - past that limit - and the failure message carries the
        # question, both answers, the store and the memory. The seed is the run's own, so
        # different runs walk different interleavings.
        Machine.TestCase.settings = settings(max_examples=20, stateful_step_count=10, deadline=None,
                                             phases=[Phase.explicit, Phase.reuse, Phase.generate],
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

def _a_catalogue_in_use(machine, data):
    """Where a running stack is. Another process has stored listings (yesterday's `universe
    add`, the downloads) and the service answers questions about them; on the way every run
    passes through the three things the service's memory does TODAY:

      its own write makes it forget       - the service changes the listings of a ticker it has
                                            answered, and is asked again;
      an empty answer is not remembered   - another process stores a listing of a ticker the
                                            catalogue did not hold, and it is asked again;
      an answer IS remembered             - another process changes the listings of a question
                                            and it is asked again, up to three times, until the
                                            service remembers one answer and the store holds
                                            another.
    """
    stored = data.draw(st.lists(st.tuples(st.sampled_from(UNIVERSES), st.sampled_from(ROWS)),
                                min_size=2, max_size=5), label='stored by another process')
    by_universe = {}
    for universe, row in stored:
        by_universe.setdefault(universe, []).append(row)
    for universe, held in by_universe.items():
        machine.rewrite(universe, held, 'another process')

    def tickers_held():
        return list(dict.fromkeys(row.symbol for universe in UNIVERSES for row in machine.store.get(universe, [])))

    first = tickers_held()[0]
    machine.resolve(first, '', '')
    machine.its_listings_change_and_it_is_asked_again(data, 'the service', (first, '', ''))
    for ticker in tickers_held():
        machine.resolve(ticker, '', '')
    absent = [ticker for ticker in TICKERS if ticker not in tickers_held() and listed_at_ib(ticker)]
    if absent:
        ticker = data.draw(st.sampled_from(absent), label='a ticker the catalogue does not hold')
        machine.resolve(ticker, '', '')
        machine.its_listings_change_and_it_is_asked_again(data, 'another process', (ticker, '', ''))
    for _ in range(3):
        question = machine.its_listings_change_and_it_is_asked_again(data, 'another process')
        if machine.memory_and_store_disagree(*question):
            break


CatalogueToday = catalogue_machine(
    'CatalogueToday', tickers=TICKERS, exchanges=EXCHANGES, currencies=CURRENCIES, con_ids=CON_IDS,
    start=_a_catalogue_in_use)
TestCatalogueAnswersToday = CatalogueToday.TestCase


# ---------------------------------------------------------------------------
# 2. A hit served from memory is a row the store still holds (BUG-96)
# ---------------------------------------------------------------------------

def the_running_service_and_a_fresh_process_agree(machine, question, outcome):
    symbol, exchange, currency = question
    fresh_outcome = a_fresh_process_asks(machine.db, symbol, exchange, currency)
    assert outcome[:2] == fresh_outcome[:2], (
        f'{symbol!r}: the running service says {outcome[:2]}, a process started now says {fresh_outcome[:2]} '
        f'- the service answered from memory with rows the store no longer holds; on disk '
        f'{brief(machine.store)}')


def _a_watchlist_row_already_resolved(machine, data):
    machine.add('watch', definition(**BHP_ADR), 'another process')
    machine.resolve('BHP', '', '')


# Only another process writes here (the service never has a reason to forget), and every row it
# can write is a BHP listing: whatever it does, the running service must answer as a fresh one.
CatalogueFreshness = catalogue_machine(
    'CatalogueFreshness', tickers=['BHP'], exchanges=['', 'ASX'], currencies=[''], con_ids=[4721, 4036812],
    rows=ROWS[:3], vias=['another process'], restarts=False,
    statement=the_running_service_and_a_fresh_process_agree, start=_a_watchlist_row_already_resolved)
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


@pytest.mark.xfail(strict=True, reason='BUG-96: a listing another process replaced or removed keeps being '
                                       'answered by the running service (owner decision 19)')
@pytest.mark.parametrize('edit', ['re-pointed to the Sydney listing', 'universe deleted', 'row removed'])
def test_pinned_the_running_service_follows_a_listing_another_process_changed(two_processes, edit):
    """The operator corrects a wrong watchlist row with `mmr universe ...` (another process).
    The running service, which has already answered the ticker, answers as a process started
    now does. Today it keeps answering with the row it remembers (the ADR, conId 4721)."""
    db, service, sdk, other = two_processes
    other.update(Universe('watch', [definition(**BHP_ADR)]))
    ask(sdk, service, 'BHP')                                       # the running service has answered it once
    if edit == 're-pointed to the Sydney listing':
        other.update(Universe('watch', [definition(**BHP_ASX)]))
    elif edit == 'universe deleted':
        other.delete('watch')
    else:
        other.update(Universe('watch', []))
    assert ask(sdk, service, 'BHP')[:2] == a_fresh_process_asks(db, 'BHP')[:2]


def test_pinned_the_services_own_write_is_seen_at_once(two_processes):
    """The half that holds: a write through the service's own accessor (a new position, the
    wipe at start) makes it forget, whatever another process had done before - from then on it
    answers as a process started now does."""
    db, service, sdk, other = two_processes
    other.update(Universe('watch', [definition(**BHP_ADR)]))
    ask(sdk, service, 'BHP')                                       # answered once, and remembered
    other.update(Universe('watch', [definition(**BHP_ASX)]))
    Trader.clear_portfolio_universe(service.trader)                # the service writes a universe
    assert ask(sdk, service, 'BHP') == a_fresh_process_asks(db, 'BHP')


def test_pinned_a_listing_another_process_adds_after_a_miss_is_seen(two_processes):
    """And an empty answer is never remembered: once another process has stored the row, the
    running service answers exactly as a process started now does - the same instrument, found
    in the same place (IB is consulted by both or by neither)."""
    db, service, sdk, other = two_processes
    assert ask(sdk, service, 'AMD')[2] is True                     # nothing local: the question went to IB
    other.insert('watch', definition(**AMD))
    assert ask(sdk, service, 'AMD') == a_fresh_process_asks(db, 'AMD')


@pytest.mark.xfail(strict=True, reason='BUG-71: the single local listing answers an unhinted ticker although IB '
                                       'lists another (owner decision 19)')
@pytest.mark.parametrize('local', [BHP_ASX, BHP_ADR, STM_PARIS], ids=['BHP.ASX', 'BHP.ADR', 'STM.PARIS'])
def test_pinned_one_local_row_of_a_ticker_with_two_listings_is_not_resolved_silently(two_processes, local):
    db, service, sdk, other = two_processes
    other.insert('watch', definition(**local))
    kind, named, _ = ask(sdk, service, local['symbol'])
    assert kind != 'ONE' or named == listed_at_ib(local['symbol']), (
        f"{local['symbol']} resolved to {sorted(named)}; IB lists {sorted(listed_at_ib(local['symbol']))}")
