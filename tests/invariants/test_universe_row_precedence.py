"""Invariant of record: which stored row answers an int conId - TODAY's precedence, written out.

One instrument can be stored more than once: in `portfolio` (written by the
trader from IB's details for a holding) and in `downloads` or a watchlist
(written by a CLI command, possibly months earlier, possibly with another
route). An int conId is answered with the FIRST row, and "first" is decided by
universe NAMES:

    NASDAQ, NYSE, ASX, LSE   (in that order, when they exist)
    portfolio
    every other universe, by name (code-point order: digits, capitals, lower case)
    a universe whose name starts with '_' never answers

then by stored order inside the universe. That row supplies the symbol,
security type, route, currency and multiplier of the contract `approve`,
`close` and `resize` send for the conId, the hints every executor proposal
carries and the venue whose session an opening order is judged against.

One thing ranks before all of it: rows of different security types come back
stock first, then option, then future, then the rest - so that a bare ticker
means the stock - and that holds for an int conId too, should one be stored
under two types.

At bb94882 nothing pinned this order: removing "portfolio first", removing the
four named universes, reversing the whole list or moving `portfolio` last each
passed every test. The table below is the rule written LITERALLY - it is not
imported from the implementation - and is checked for every pair of universe
names of a pool, and for generated catalogues of two to four universes whose
rows for one conId differ in route, listing venue and currency, written in any
order.

What SHOULD happen when stored rows of one conId disagree is owner decision
19. The statement the assessment asks for - such rows are reported, never
silently ordered - is ``xfail(strict)`` until that decision.
"""
from __future__ import annotations

import itertools
import os
import shutil
import tempfile

import pytest
from hypothesis import given, settings, strategies as st

from catalogue_harness import LIBRARY, Service, definition, sdk_for
from trader.data.duckdb_store import DuckDBConnection
from trader.data.universe import Universe, UniverseAccessor

CON_ID = 4036812

# ---------------------------------------------------------------------------
# The rule, literally
# ---------------------------------------------------------------------------

NAMED_FIRST = ('NASDAQ', 'NYSE', 'ASX', 'LSE')


def todays_order(names):
    """The universes that can answer, in the order they are asked."""
    visible = sorted(name for name in names if not name.startswith('_'))
    named = [name for name in NAMED_FIRST if name in visible]
    portfolio = [name for name in visible if name == 'portfolio']
    rest = [name for name in visible if name not in NAMED_FIRST and name != 'portfolio']
    return named + portfolio + rest


# Names that exercise every clause: the four named universes, `portfolio`, ordinary names in
# each code-point class, look-alikes that are NOT special (case matters), and hidden names.
POOL = ['NASDAQ', 'NYSE', 'ASX', 'LSE', 'portfolio', 'downloads', 'Zeta', '0_first',
        'nasdaq', 'Portfolio', '_hidden', '_portfolio']

# Rows for the one conId that differ where rows written by different writers differ: the route
# (exchange), the listing venue (primaryExchange), and - an outright conflict - the currency.
VARIANTS = [('SMART', 'ASX', 'AUD'), ('ASX', 'ASX', 'AUD'), ('ASX', '', 'AUD'), ('CHIXAU', 'ASX', 'AUD'),
            ('SMART', 'ASX', 'USD'), ('NYSE', 'NYSE', 'USD'), ('SMART', '', 'AUD'), ('LSE', 'LSE', 'GBP')]


def row(variant, con_id=CON_ID, symbol='BHP'):
    exchange, primary, currency = variant
    return definition(con_id, symbol, exchange, primary, currency, valid='ASX,SMART')


class Catalogue:
    """A temp DuckDB file holding the given universes, written in the given order."""

    def __init__(self, universes, write_order=None):
        self._dir = tempfile.mkdtemp(prefix='mmr_invariant_precedence_')
        self.path = os.path.join(self._dir, 'catalogue.duckdb')
        writer = UniverseAccessor(self.path, LIBRARY)
        for name in (write_order or list(universes)):
            writer.update(Universe(name, list(universes[name])))

    def accessor(self) -> UniverseAccessor:
        """A NEW process: no remembered answers."""
        return UniverseAccessor(self.path, LIBRARY)

    def close(self):
        DuckDBConnection._instances.pop(os.path.realpath(self.path), None)     # the registry's own key
        shutil.rmtree(self._dir, ignore_errors=True)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


# ---------------------------------------------------------------------------
# The whole table for two universes
# ---------------------------------------------------------------------------

def test_for_every_pair_of_universes_the_row_that_answers_is_the_one_todays_order_puts_first():
    """Every unordered pair of the pool, each universe holding its own row for the conId. A
    precedence is a total order, so the pairs are the whole of it: the table of who answers is
    compared with the literal rule in one piece, so a difference shows as a list of pairs."""
    variant_of = {name: VARIANTS[index % len(VARIANTS)] for index, name in enumerate(POOL)}
    with Catalogue({}) as catalogue:
        writer = catalogue.accessor()
        expected, observed = {}, {}
        for first, second in itertools.combinations(POOL, 2):
            pair = (first, second)
            # distinct rows, so the winner is identifiable
            rows = {first: row(variant_of[first]), second: row(VARIANTS[(VARIANTS.index(variant_of[first]) + 1)
                                                                   % len(VARIANTS)])}
            writer.update(Universe(second, [rows[second]]))        # written second-first: order of
            writer.update(Universe(first, [rows[first]]))          # writing must not matter
            order = todays_order(pair)
            expected[pair] = (order, rows[order[0]] if order else None)
            reader = catalogue.accessor()
            answer = reader.resolve_symbol(CON_ID, first_only=True)
            observed[pair] = (reader.list_universes(), answer[0] if answer else None)
            writer.delete(first)
            writer.delete(second)
        wrong = {pair: (observed[pair], expected[pair]) for pair in expected if observed[pair] != expected[pair]}
        assert not wrong, f'{len(wrong)} of {len(expected)} pairs answer differently from the written rule: {wrong}'


def test_the_written_order_for_the_whole_pool():
    """All twelve names at once, as a list an operator can read."""
    with Catalogue({name: [] for name in POOL}, write_order=sorted(POOL, reverse=True)) as catalogue:
        assert catalogue.accessor().list_universes() == [
            'NASDAQ', 'NYSE', 'ASX', 'LSE', 'portfolio',
            '0_first', 'Portfolio', 'Zeta', 'downloads', 'nasdaq']
        assert todays_order(POOL) == catalogue.accessor().list_universes()


# ---------------------------------------------------------------------------
# Generated catalogues: two to four universes sharing the conId
# ---------------------------------------------------------------------------

OTHER = definition(4391, 'AMD', 'SMART', 'NASDAQ', 'USD', valid='SMART,NASDAQ')


@st.composite
def catalogues(draw):
    names = draw(st.lists(st.one_of(st.sampled_from(POOL),
                                    st.text(alphabet='abcXYZ019_', min_size=1, max_size=6)),
                          min_size=2, max_size=4, unique=True))
    variants = draw(st.lists(st.sampled_from(VARIANTS), min_size=len(names), max_size=len(names), unique=True))
    universes = {}
    for name, variant in zip(names, variants):
        before = draw(st.integers(min_value=0, max_value=2))       # other instruments stored ahead of it
        after = draw(st.integers(min_value=0, max_value=1))
        universes[name] = [OTHER] * before + [row(variant)] + [OTHER] * after
    return universes, draw(st.permutations(names))


@settings(max_examples=30, deadline=None)
@given(catalogues())
def test_the_row_answering_a_conid_follows_the_written_order_whatever_the_rows_and_the_order_written(case):
    """For ALL such catalogues: the answer to the conId is the row of the first universe in the
    written order; every row comes back in that order when all are asked for; a hidden universe
    never answers; a fresh process and a warm one agree; and the contract the SDK builds for
    the conId takes its currency from that row."""
    universes, write_order = case
    with Catalogue(universes, write_order) as catalogue:
        order = todays_order(universes)
        shared = {name: next(r for r in universes[name] if r.conId == CON_ID) for name in universes}
        accessor = catalogue.accessor()
        assert accessor.list_universes() == order
        expected = [shared[name] for name in order]
        for _ in range(2):                                         # cold, then remembered
            assert accessor.resolve_symbol(CON_ID) == expected
            assert accessor.resolve_symbol(CON_ID, first_only=True) == expected[:1]
        assert [name for name, _ in accessor.resolve_universe_name(CON_ID)] == order

        service = Service(catalogue.accessor())                    # what trader_service answers
        sdk = sdk_for(service)
        assert sdk.resolve(CON_ID) == expected[:1]
        if expected:
            contract = sdk._resolve_contract(CON_ID)
            assert (contract.conId, contract.currency) == (CON_ID, expected[0].currency)
        assert service.ib_requests == [] or not expected


# ---------------------------------------------------------------------------
# "... then by stored order inside the universe"
# ---------------------------------------------------------------------------

def rows_of(universes, con_id=CON_ID):
    """(universe, row) for every stored row of the conId, in the written order: universes by
    name, rows as stored."""
    return [(name, stored_row) for name in todays_order(universes) for stored_row in universes[name]
            if stored_row.conId == con_id]


@pytest.mark.parametrize('stored_first', ['the routed row', 'the home-listing row'])
def test_today_inside_one_universe_the_row_stored_first_answers(stored_first):
    """The smallest case of the last clause. `portfolio` holds the instrument twice - the SMART
    row the trader wrote for the holding and the home-listing row a download wrote - behind
    another instrument, in either order. The conId is answered with the row stored FIRST: not
    with the home-listing row because it is one, not with the last. Every row comes back in
    stored order when all are asked for, by conId and by ticker."""
    routed, home = row(('SMART', 'ASX', 'AUD')), row(('ASX', 'ASX', 'AUD'))
    first, second = (routed, home) if stored_first == 'the routed row' else (home, routed)
    with Catalogue({'portfolio': [OTHER, first, second]}) as catalogue:
        accessor = catalogue.accessor()
        for _ in range(2):                                         # cold, then remembered
            assert accessor.resolve_symbol(CON_ID, first_only=True) == [first]
            assert accessor.resolve_symbol(CON_ID) == [first, second]
            assert accessor.resolve_symbol('BHP') == [first, second]
            assert accessor.resolve_symbol('BHP', first_only=True) == [first]
        service = Service(catalogue.accessor())                    # what trader_service answers
        assert service.resolve_symbol(CON_ID) == [first]
        assert service.resolve_symbol('BHP') == [first, second]
        assert sdk_for(service).resolve(CON_ID) == [first]


@st.composite
def catalogues_holding_an_instrument_more_than_once(draw):
    """One to three universes, each holding ONE TO THREE rows of the conId (distinct routes,
    listing venues or currencies, in a drawn order) with other instruments before, between
    and after them."""
    names = draw(st.lists(st.one_of(st.sampled_from(POOL), st.text(alphabet='abcXYZ019_', min_size=1, max_size=6)),
                          min_size=1, max_size=3, unique=True))
    universes = {}
    for name in names:
        held = []
        for variant in draw(st.lists(st.sampled_from(VARIANTS), min_size=1, max_size=3, unique=True)):
            held += [OTHER] * draw(st.integers(min_value=0, max_value=1)) + [row(variant)]
        universes[name] = held + [OTHER] * draw(st.integers(min_value=0, max_value=1))
    return universes, draw(st.permutations(names))


@settings(max_examples=30, deadline=None)
@given(catalogues_holding_an_instrument_more_than_once())
def test_today_the_rows_of_a_conid_answer_in_universe_order_and_then_in_stored_order(case):
    """For ALL such catalogues: the conId is answered with the first stored row of the first
    universe in the written order; all its rows come back universe by universe, each universe
    in stored order (a row stored identically twice, once); the ticker lists them the same way;
    a fresh process and a warm one agree; and that first row is what trader_service and the
    SDK answer the conId with."""
    universes, write_order = case
    with Catalogue(universes, write_order) as catalogue:
        placed = rows_of(universes)
        in_order = list(dict.fromkeys(stored_row for _, stored_row in placed))
        accessor = catalogue.accessor()
        for _ in range(2):                                         # cold, then remembered
            assert accessor.resolve_universe_name(CON_ID) == placed
            assert accessor.resolve_symbol(CON_ID) == in_order
            assert accessor.resolve_symbol(CON_ID, first_only=True) == in_order[:1]
            assert accessor.resolve_symbol('BHP') == in_order
        service = Service(catalogue.accessor())
        assert service.resolve_symbol(CON_ID) == in_order[:1]
        assert sdk_for(service).resolve(CON_ID) == in_order[:1]
        assert service.ib_requests == [] or not in_order


def test_today_a_stock_row_answers_before_an_option_or_a_future_row_whatever_the_universe_order():
    """The one thing that outranks the universe order. Rows that share a conId - or a ticker -
    and differ in security type come back stock first, then option, then future, then every
    other type; the universe order decides only among rows of one type. Here the universe
    order alone would put the future first. (For a TICKER this is by design: the stock is what
    a bare ticker means. One conId stored under two types is a conflict that nothing refuses -
    the ``xfail`` below - and until it is, this is the row a caller that states no type gets.)"""
    stock = definition(CON_ID, 'BHP', 'SMART', 'ASX', 'AUD')
    option = definition(CON_ID, 'BHP', 'SMART', 'ASX', 'AUD', sec_type='OPT')
    future = definition(CON_ID, 'BHP', 'SMART', 'ASX', 'AUD', sec_type='FUT')
    warrant = definition(CON_ID, 'BHP', 'SMART', 'ASX', 'AUD', sec_type='WAR')
    with Catalogue({'portfolio': [future, warrant], 'downloads': [option], 'watch': [stock]}) as catalogue:
        accessor = catalogue.accessor()
        assert accessor.list_universes() == ['portfolio', 'downloads', 'watch']
        for question in (CON_ID, 'BHP'):
            for _ in range(2):                                     # cold, then remembered
                assert accessor.resolve_symbol(question) == [stock, option, future, warrant]
                assert accessor.resolve_symbol(question, first_only=True) == [stock]
            assert [name for name, _ in accessor.resolve_universe_name(question)] == [
                'watch', 'downloads', 'portfolio', 'portfolio']
        assert Service(catalogue.accessor()).resolve_symbol(CON_ID) == [stock]   # trader_service, no type stated
    # ... and among rows of ONE type the universe order is back: two stock rows, two option rows
    held, traded = definition(CON_ID, 'BHP', 'SMART', 'ASX', 'AUD'), definition(CON_ID, 'BHP', 'ASX', 'ASX', 'AUD')
    with Catalogue({'portfolio': [option, held], 'watch': [traded]}) as catalogue:
        assert catalogue.accessor().resolve_symbol(CON_ID) == [held, traded, option]


# ---------------------------------------------------------------------------
# Owner decision 19: rows of one conId that disagree
# ---------------------------------------------------------------------------

IDENTITY_CONFLICTS = {
    'currency': [definition(CON_ID, 'BHP', 'SMART', 'ASX', 'AUD'), definition(CON_ID, 'BHP', 'SMART', 'ASX', 'USD')],
    'security type': [definition(CON_ID, 'BHP', 'SMART', 'ASX', 'AUD'),
                      definition(CON_ID, 'BHP', 'SMART', 'ASX', 'AUD', sec_type='OPT')],
    'listing venue': [definition(CON_ID, 'BHP', 'SMART', 'ASX', 'AUD'),
                      definition(CON_ID, 'BHP', 'SMART', 'NYSE', 'AUD')],
}


@pytest.mark.xfail(strict=True, reason='decision needed: 19 - stored rows of one conId that disagree on currency, '
                                       'security type or listing venue are ordered by universe name and the '
                                       'first is used; only a multiplier conflict refuses')
@pytest.mark.parametrize('names', [('portfolio', 'downloads'), ('downloads', 'portfolio'), ('ASX', 'portfolio'),
                                   ('Zeta', 'nasdaq')], ids=lambda names: '+'.join(names))
@pytest.mark.parametrize('field', sorted(IDENTITY_CONFLICTS))
def test_rows_of_one_conid_that_disagree_on_an_identity_field_are_never_silently_ordered(field, names):
    """Two universes hold a row for the conId and the rows disagree on WHICH instrument it is.
    Resolution refuses - as it already does when they disagree on the multiplier - instead of
    answering with whichever universe name sorts first."""
    rows = IDENTITY_CONFLICTS[field]
    with Catalogue({names[0]: [rows[0]], names[1]: [rows[1]]}) as catalogue:
        with pytest.raises(ValueError):
            catalogue.accessor().resolve_symbol(CON_ID, first_only=True)


def test_a_multiplier_conflict_between_two_universes_refuses_whichever_is_first():
    """The one disagreement that IS refused today, for contrast and so the refusal cannot be
    lost: 100 in one universe, 10 in the other, in either precedence order."""
    option = definition(700010, 'AAPL', 'SMART', '', 'USD', sec_type='OPT', multiplier='100')
    other = definition(700010, 'AAPL', 'SMART', '', 'USD', sec_type='OPT', multiplier='10')
    for first, second in (('portfolio', 'watch'), ('watch', 'portfolio')):
        with Catalogue({first: [option], second: [other]}) as catalogue:
            with pytest.raises(ValueError, match='Conflicting multipliers for conId 700010'):
                catalogue.accessor().resolve_symbol(700010, first_only=True)
