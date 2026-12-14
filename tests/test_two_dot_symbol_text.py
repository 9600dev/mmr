"""A text with two dots or more and no exchange: refused by name, never guessed (BUG-131).

`UniverseAccessor.resolve_universe` reads a text with a dot and no exchange hint as
`TICKER.EXCHANGE`. With two dots or more the text cannot be read that way, and the tuple
unpacking of `symbol.split('.')` raised ValueError('too many values to unpack (expected 2)'):
`mmr resolve BT.A.LSE` showed that sentence, which names neither the text nor what to type.

The repair is the refusal and nothing else: the same inputs raise the same exception TYPE
(callers branch on it: `sdk.close_position`, the RPC's error table, the vendor listeners), and
the message names the text and how to state a ticker that contains a dot. It does not start
answering such a text - which dot ends the ticker (`BT.A.LSE` is BT.A on LSE; `BCE.PR.A` is a
ticker by itself) is a decision of its own, and every catalogue below holds a row that a guess
would find.

The pins of the defect itself are in tests/test_catalogue_row_identity.py (the catalogue asked
`BT.A.LSE`; `buy BCE.PR.A` through the SDK); what the exits of a holder of such a ticker send is
tests/test_two_dot_symbol_exits.py.
"""
from __future__ import annotations

import pytest

from catalogue_harness import (
    AMD, BCE, BCE_PR_A, BHP_ADR, BHP_ASX, BOEING, BT_GROUP, LIBRARY, ROGERS_B, Service, definition, listings, sdk_for,
)
from trader.data.universe import Universe, UniverseAccessor

# Rows a GUESS would answer with. `BT` listed on an exchange called `A` and `BCE.PR` on one called `A`
# are not real listings: they are what "cut at the first dot" and "cut at the last dot" would find.
BT_ON_A = dict(con_id=880001, symbol='BT', exchange='A', primary='A', currency='GBP', valid='A')
BCE_PR_ON_A = dict(con_id=880002, symbol='BCE.PR', exchange='A', primary='A', currency='CAD', valid='A')
TEMPTING = (BT_GROUP, BT_ON_A, BCE, BCE_PR_A, BCE_PR_ON_A, BOEING, AMD, ROGERS_B, BHP_ASX, BHP_ADR)

TWO_DOTS_OR_MORE = ['BT.A.LSE', 'BCE.PR.A', 'BCE.PR.', 'BA..', '..', '.A.', 'A.B.C.D', '...', 'BHP.ASX.']


@pytest.fixture
def accessor(tmp_path) -> UniverseAccessor:
    accessor = UniverseAccessor(str(tmp_path / 'catalogue.duckdb'), LIBRARY)
    accessor.update(Universe('watch', [definition(**row) for row in TEMPTING]))
    return accessor


def refusal_of(question) -> ValueError:
    with pytest.raises(ValueError) as raised:
        question()
    return raised.value


@pytest.mark.parametrize('text', TWO_DOTS_OR_MORE)
@pytest.mark.parametrize('entry', ['resolve_universe', 'resolve_universe_name', 'resolve_symbol'])
def test_two_dots_and_no_exchange_is_a_valueerror_that_names_the_text_and_how_to_state_it(accessor, entry, text):
    """Every way into the catalogue, every shape of such a text, beside rows that each guess
    would find: a ValueError - exactly that type, as before - whose message holds the text as
    typed, says what it is not (TICKER.EXCHANGE) and what to do (state the exchange), and says
    nothing about unpacking values. Asked for the first row only, the same."""
    ask = getattr(accessor, entry)
    for hints in ({}, {'first_only': True}, {'sec_type': 'STK'}, {'universe': 'watch'}):
        refusal = refusal_of(lambda: ask(text, **hints))
        assert type(refusal) is ValueError, type(refusal)
        message = str(refusal)
        assert f"'{text}'" in message, message
        assert 'TICKER.EXCHANGE' in message and 'more than one dot' in message, message
        assert '--exchange' in message, message
        assert 'unpack' not in message, message


def test_the_refusal_is_not_remembered_and_changes_no_later_answer(accessor):
    """Asked twice it is refused twice, and the questions around it are answered as if it had
    not been asked: nothing of the refused text is kept."""
    before = accessor.resolve_symbol('BT.A', exchange='LSE')
    for _ in range(2):
        refusal_of(lambda: accessor.resolve_symbol('BT.A.LSE'))
    assert accessor.resolve_symbol('BT.A', exchange='LSE') == before == [definition(**BT_GROUP)]
    assert accessor.resolve_symbol('BCE') == [definition(**BCE)]
    assert accessor.resolve_symbol(BCE_PR_A['con_id']) == [definition(**BCE_PR_A)]


@pytest.mark.parametrize('spec,exchange', [(BCE_PR_A, 'TSE'), (BCE_PR_A, 'SMART'), (BCE_PR_ON_A, 'A')],
                         ids=['BCE.PR.A on TSE', 'BCE.PR.A on SMART', 'BCE.PR on A'])
def test_with_an_exchange_stated_a_dotted_ticker_is_looked_up_as_written(accessor, spec, exchange):
    """What the refusal tells the operator to do works: with the exchange stated the dots are
    part of the ticker - two of them included - and the row is found, by every entry."""
    row = definition(**spec)
    assert accessor.resolve_symbol(spec['symbol'], exchange=exchange) == [row]
    assert accessor.resolve_symbol(spec['symbol'], exchange=exchange, first_only=True) == [row]
    assert accessor.resolve_universe_name(spec['symbol'], exchange=exchange) == [('watch', row)]
    assert accessor.resolve_symbol('BCE.PR.A', exchange='LSE') == []       # a miss is a miss, not a refusal


def test_one_dot_is_still_ticker_dot_exchange_and_a_conid_is_never_split(accessor):
    """Unchanged beside it: one dot with both sides stated is TICKER.EXCHANGE; a ticker with
    one dot typed bare is read that way too and finds nothing (today's rule, pinned by name in
    tests/test_catalogue_row_identity.py); a text with no dot and an integer conId never reach
    the split."""
    assert accessor.resolve_symbol('BHP.ASX') == [definition(**BHP_ASX)]
    assert accessor.resolve_symbol('BHP.NYSE') == [definition(**BHP_ADR)]
    assert accessor.resolve_symbol('BHP.LSE') == []
    assert accessor.resolve_symbol('BT.A') == [definition(**BT_ON_A)]      # BT on the exchange called A
    assert accessor.resolve_symbol('RCI.B') == []
    assert accessor.resolve_symbol('AMD') == [definition(**AMD)]
    assert accessor.resolve_symbol(BT_GROUP['con_id']) == [definition(**BT_GROUP)]


@pytest.mark.parametrize('text', ['BT.A.LSE', 'BCE.PR.A', 'BA..'])
def test_through_the_service_and_the_sdk_the_same_refusal_reaches_the_caller_and_nothing_is_asked_of_ib(accessor,
                                                                                                         text):
    """trader_service's `resolve_symbol` and the SDK's `resolve`, `buy` and `sell`: the
    ValueError with the text, IB not asked about any part of it, no order. (IB lists every row
    here, so a caller that went on to IB after a guess would be answered.)"""
    service = Service(accessor, ib=listings(*TEMPTING))
    sdk = sdk_for(service)
    for question in (lambda: service.resolve_symbol(text),
                     lambda: sdk.resolve(text),
                     lambda: sdk.buy(text, quantity=140, market=True),
                     lambda: sdk.sell(text, quantity=140, market=True)):
        refusal = refusal_of(question)
        assert type(refusal) is ValueError and f"'{text}'" in str(refusal) and '--exchange' in str(refusal), refusal
    assert service.orders == [] and service.ib_requests == []
