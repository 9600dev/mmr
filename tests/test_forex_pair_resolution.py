"""Which currency pair a forex symbol means (G101).

`buy EURUSD --sectype CASH` has to be an order for EUR against USD and nothing
else. The branch of ``MMR.resolve`` that decides this (it carries its own copy
of the pair parser) was executed by no test at a46ee8a: a default quote of EUR,
base and quote swapped, SMART instead of IDEALPRO and a stock instead of a pair
all passed the suite.

What is pinned here is the question put to IB and the contract that reaches the
order, for every spelling the CLI documents - not the parser's internals.

The second half is the defect (BUG-71): the catalogue is asked before the pair
rule, so a BARE base currency means whichever pair is stored. It is stated as a
table over (text, catalogue state) and is ``xfail(strict)`` for the texts it
fails for today.
"""
from __future__ import annotations

import pytest

from catalogue_harness import (
    AMD, AUDJPY, EURGBP, EURUSD, IDEALPRO_PAIRS, LIBRARY, Service, catalogue_config, definition, idealpro,
    run_cli, sdk_for,
)
from trader.data.universe import Universe, UniverseAccessor

# The six spellings and the pair each one names. Written out, not derived.
SPELLINGS = [
    ('EURUSD', 'EUR', 'USD'),
    ('EUR/GBP', 'EUR', 'GBP'),
    ('C:GBPJPY', 'GBP', 'JPY'),
    ('eurusd', 'EUR', 'USD'),
    ('EUR', 'EUR', 'USD'),          # a bare base currency is completed with USD ...
    ('AUD', 'AUD', 'USD'),          # ... whichever base it is
]


@pytest.fixture
def db(tmp_path):
    return str(tmp_path / 'catalogue.duckdb')


def service_for(db, *held) -> Service:
    accessor = UniverseAccessor(db, LIBRARY)
    if held:
        accessor.update(Universe('portfolio', [definition(**row) for row in held]))
    return Service(accessor, ib=idealpro)


# ---------------------------------------------------------------------------
# The question put to IB, and the contract an order carries
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('spelling,base,quote', SPELLINGS)
def test_the_pair_asked_of_ib_is_the_pair_written(db, spelling, base, quote):
    """One question, for exactly that pair, as a CASH contract on IDEALPRO, naming no conId."""
    service = service_for(db)
    rows = sdk_for(service).resolve(spelling, sec_type='CASH')
    asked, = service.ib_requests
    assert (asked.symbol, asked.currency, asked.exchange, asked.secType, asked.conId) == (
        base, quote, 'IDEALPRO', 'CASH', 0)
    assert [(row.conId, row.symbol, row.currency, row.secType) for row in rows] == [
        (IDEALPRO_PAIRS[(base, quote)], base, quote, 'CASH')]


@pytest.mark.parametrize('spelling,base,quote', SPELLINGS)
def test_an_order_for_a_spelling_is_for_that_pair_on_idealpro(db, spelling, base, quote):
    """sdk.buy / sdk.sell with sec_type='CASH': the contract handed to the order RPC is the
    pair's conId, base and quote, routed IDEALPRO with no primary exchange."""
    service = service_for(db)
    sdk = sdk_for(service)
    assert sdk.buy(spelling, quantity=20_000, market=True, sec_type='CASH').is_success()
    assert sdk.sell(spelling, quantity=5_000, limit_price=1.0725, sec_type='CASH').is_success()
    for order, action, quantity in zip(service.orders, ('BUY', 'SELL'), (20_000, 5_000)):
        sent = order['contract']
        assert (sent.conId, sent.symbol, sent.currency, sent.secType, sent.exchange, sent.primaryExchange) == (
            IDEALPRO_PAIRS[(base, quote)], base, quote, 'CASH', 'IDEALPRO', '')
        assert (order['action'], order['quantity']) == (action, quantity)


@pytest.mark.parametrize('spelling,base,quote', SPELLINGS[:4])
def test_the_cli_buys_the_pair_typed(db, capsys, monkeypatch, spelling, base, quote):
    """`mmr buy <pair> --sectype CASH --market --quantity N` through the real parser and
    dispatch: the same contract."""
    catalogue_config(monkeypatch, db)
    service = service_for(db)
    out = run_cli(sdk_for(service), capsys, 'buy', spelling, '--sectype', 'CASH', '--market', '--quantity', '20000')
    sent, = [order['contract'] for order in service.orders]
    assert (sent.conId, sent.symbol, sent.currency, sent.exchange) == (
        IDEALPRO_PAIRS[(base, quote)], base, quote, 'IDEALPRO'), out


@pytest.mark.parametrize('text', ['USD', 'EURUSDX', 'EU', 'XXXYYY', 'EURXXX'])
def test_a_text_that_names_no_pair_ib_knows_sends_no_order(db, text):
    """Texts that name no pair under any reading (the account currency alone, seven letters,
    two letters, an unknown pair, a currency IB does not list): refused, and nothing reaches
    the order RPC - in particular a text is never cut down to a pair it does not spell."""
    service = service_for(db)
    with pytest.raises(ValueError, match='Could not resolve symbol'):
        sdk_for(service).buy(text, quantity=20_000, market=True, sec_type='CASH')
    assert service.orders == []


@pytest.mark.parametrize('text', ['EUR.USD', 'c:eurusd', 'EURUSD '])
def test_today_three_spellings_of_a_pair_the_parser_does_not_read_are_refused(db, text):
    """TODAY, pinned by name: IB's own notation for the pair (`EUR.USD`), a lower-case `c:`
    prefix and a trailing space are not turned into EUR/USD - the order is refused and nothing
    is sent. A parser that read any of them as the pair they spell would be no defect; it
    would have to revise this pin. What must hold either way: the order is for EUR.USD or it
    is refused - never for another pair."""
    service = service_for(db)
    with pytest.raises(ValueError, match='Could not resolve symbol'):
        sdk_for(service).buy(text, quantity=20_000, market=True, sec_type='CASH')
    assert service.orders == []


@pytest.mark.parametrize('hint', ['SMART', 'NYSE', 'IDEALPRO', 'idealpro'])
def test_the_pair_is_asked_of_ib_on_idealpro_whatever_exchange_the_caller_hints(db, hint):
    """A currency pair exists on IDEALPRO and nowhere else, so the question put to IB names
    IDEALPRO - an exchange typed beside the pair (`resolve EURUSD --sectype CASH --exchange
    SMART`, a `universe add` with a stray `--exchange`) does not travel into it, and the pair
    is found. An ORDER for the pair on another exchange is refused: nothing is sent."""
    service = service_for(db)
    sdk = sdk_for(service)
    rows = sdk.resolve('EURUSD', sec_type='CASH', exchange=hint)
    asked, = service.ib_requests
    assert (asked.symbol, asked.currency, asked.exchange, asked.secType) == ('EUR', 'USD', 'IDEALPRO', 'CASH')
    assert [(row.conId, row.symbol, row.currency, row.exchange) for row in rows] == [
        (12087792, 'EUR', 'USD', 'IDEALPRO')]
    if hint.upper() != 'IDEALPRO':
        with pytest.raises(ValueError, match='No exact contract'):
            sdk.buy('EURUSD', quantity=20_000, market=True, sec_type='CASH', exchange=hint)
    else:
        sdk.buy('EURUSD', quantity=20_000, market=True, sec_type='CASH', exchange=hint)
    assert [(order['contract'].conId, order['contract'].exchange) for order in service.orders] == (
        [(12087792, 'IDEALPRO')] if hint.upper() == 'IDEALPRO' else [])


def test_today_a_currency_hint_on_a_bare_base_names_the_quote_of_the_order_not_of_the_lookup(db):
    """TODAY, pinned by name: resolve() itself completes a bare base with USD whatever the
    currency hint says; the ORDER path then finds no USD row satisfying the hint, asks IB again
    with it, and sends EUR.GBP. `universe add EUR --sectype CASH --currency GBP` has no such
    second question and stores EUR.USD (the BUG-70 family)."""
    service = service_for(db)
    sdk = sdk_for(service)
    assert [(row.symbol, row.currency) for row in sdk.resolve('EUR', sec_type='CASH', currency='GBP')] == [
        ('EUR', 'USD')]
    service.ib_requests.clear()
    sdk.buy('EUR', quantity=20_000, market=True, sec_type='CASH', currency='GBP')
    sent = service.orders[0]['contract']
    assert (sent.conId, sent.symbol, sent.currency, sent.exchange) == (12087807, 'EUR', 'GBP', 'IDEALPRO')
    assert [(c.symbol, c.currency) for c in service.ib_requests] == [('EUR', 'USD'), ('EUR', 'GBP')]


def test_a_stock_question_never_takes_the_pair_branch(db):
    """The pair rule is for sec_type CASH only: `EURUSD` asked as a stock is asked of IB as the
    ticker EURUSD, with the caller's (empty) hints."""
    service = Service(UniverseAccessor(db, LIBRARY), ib=lambda contract: [])
    assert sdk_for(service).resolve('EURUSD') == []
    asked, = service.ib_requests
    assert (asked.symbol, asked.secType, asked.exchange, asked.currency) == ('EURUSD', 'STK', '', '')


# ---------------------------------------------------------------------------
# The pair is determined by the text alone (BUG-71)
# ---------------------------------------------------------------------------

# Every state the `portfolio` universe can be in for these pairs: IB's portfolio stream stores a
# held pair as (symbol = base, currency = quote), so one base currency can have several rows.
CATALOGUES = {
    'empty': (),
    'EUR.USD held': (EURUSD,),
    'EUR.GBP held': (EURGBP,),
    'EUR.USD and EUR.GBP held': (EURUSD, EURGBP),
    'AUD.JPY held': (AUDJPY,),
    'a stock held': (AMD,),
    'every pair held': (EURUSD, EURGBP, AUDJPY),
}

_BUG_71 = pytest.mark.xfail(strict=True, reason=(
    'BUG-71: the catalogue answers before the pair rule, so a bare base currency buys whichever pair is '
    'stored (EUR.GBP once it is held) and is refused as ambiguous when two are (owner decision 19)'))


@pytest.mark.parametrize('text,base,quote,names_both', [
    pytest.param(*SPELLINGS[0], True), pytest.param(*SPELLINGS[1], True), pytest.param(*SPELLINGS[2], True),
    pytest.param(*SPELLINGS[3], True),
    pytest.param(*SPELLINGS[4], False, marks=_BUG_71),
    pytest.param(*SPELLINGS[5], False, marks=_BUG_71),
])
def test_what_is_held_never_changes_which_pair_a_text_buys(tmp_path, text, base, quote, names_both):
    """For every text and EVERY state of the catalogue the outcome is the same. A text that
    names both currencies buys that pair. A bare base currency has ONE outcome whatever is
    held - its USD pair, or a refusal (which of the two is the owner's) - never a pair chosen
    by the catalogue. Today `buy EUR --sectype CASH` buys EUR.USD on an empty catalogue,
    EUR.GBP once EUR.GBP is held, and is refused when both are."""
    outcomes = {}
    for state, held in CATALOGUES.items():
        service = service_for(str(tmp_path / f'{len(outcomes)}.duckdb'), *held)
        try:
            sdk_for(service).buy(text, quantity=20_000, market=True, sec_type='CASH')
            sent = service.orders[-1]['contract']
            outcomes[state] = (sent.symbol, sent.currency, sent.conId)
        except ValueError:
            outcomes[state] = 'refused'
    pair = (base, quote, IDEALPRO_PAIRS[(base, quote)])
    distinct = set(outcomes.values())
    if names_both:
        assert distinct == {pair}, outcomes
    else:
        assert len(distinct) == 1 and distinct <= {pair, 'refused'}, outcomes
