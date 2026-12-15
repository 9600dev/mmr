"""A direct order that contradicts itself (the owner's decision 6 of 2026-12-13, question 22c;
fix unit D79; BUG-01, BUG-02, BUG-77).

"Refuse openings only: refused at every layer when the order would open exposure; an order
that only reduces keeps today's reading and the reply says which; `propose` keeps
limit-wins."

A direct order contradicts itself in exactly two ways: it says MARKET and states a limit
price (the builder makes a market order and the limit is not used), or it states a quantity
of 0 AND an amount (the builder sizes it from the amount, read in the instrument's currency).
Until D79 both were placed in every state: `buy X --market --limit 7.25` went out at the
market, and `buy X --quantity 0 --amount 1500` bought 1,500 of the INSTRUMENT's currency
where `--amount 1500` alone buys 1,500 of the account's.

This file holds the rules of the brief, one test each, through the real RPC handler, durable
intent journal, Trader and chokepoint (the money harness: a CAD account, 1 USD = 1.40 CAD, a
USD stock quoted 9.90 / 10.10), and the pure decision (`direct_order_request`) against the
order builder's own branches. What an EXIT does in each of these states is the subject of
tests/test_direct_order_contradiction_exit_differential.py.
"""
import asyncio
import itertools
import json
import math

import pytest
from hypothesis import given, settings, strategies as st
from ib_async import Stock

from agent_surface_harness import RecordingRpc, sdk_over
# Integration, batch 24 (D79): a module that imports anything from the harness imports its two
# autouse fixtures by name, so that each of its tests runs with no role from the shell and can
# start no process (tests/test_agent_surface_isolation.py::
# test_every_test_module_that_uses_the_harness_seals_each_of_its_tests). No test changes.
from agent_surface_harness import no_role_from_the_shell, nothing_leaves_the_process  # noqa: F401 (fixtures)
from gate_money_fixtures import (
    close_trader, direct_order, money_trader, placed, quote, stock, submissions,
)
from trader import mmr_cli
from trader.common.reactivex import SuccessFail
from trader.messaging.clientserver import pack, unpack
from trader.messaging.trader_service_api import TraderServiceApi
from trader.objects import Action
from trader.trading import direct_order_request as request_module
from trader.trading import trading_runtime as runtime_module
from trader.trading.direct_order_request import (
    CLASSIFYING_WORDS, MARKET_AND_LIMIT, ZERO_QUANTITY_WITH_AMOUNT, contradictions,
    free_of_classifying_words, reading_notes, refusal_text,
)

SAYS_BOTH = 'this order says market and states a limit price of 7.25: an order that opens exposure must say ' \
            'one or the other - nothing was sent for the opening part'
STATES_BOTH = 'this order states a quantity of 0 and an amount of 1500.0: an order that opens exposure must ' \
              'state one - nothing was sent for the opening part'
MARKET_NOTE = 'placed as a MARKET order; the limit price 7.25 was not used'
NO_AUTHORITY = 'Opening exposure requires an approved proposal'
FRONT_DOOR = 'Direct order rejected: require_proposal_approval is true'


@pytest.fixture
def desk(tmp_path):
    made = []

    def make(held=0, **kwargs):
        trader = money_trader(tmp_path / f'desk{len(made)}',
                              positions=[(stock(), held)] if held else [], **kwargs)
        made.append(trader)
        return trader

    yield make
    for trader in made:
        close_trader(trader)


def _notes(reply):
    return list(getattr(reply, 'notes', None) or [])


# ---------------------------------------------------------------------------
# Rule 1: where the order opens against a position the server read, the opening is not sent
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('held', [0, 40], ids=['flat', 'adds to a long'])
async def test_an_opening_that_says_market_and_states_a_limit_is_not_sent(desk, held):
    """BUG-01: `buy X --market --limit 7.25 --quantity 25` was a market order at 10.10."""
    trader = desk(held)
    reply = await direct_order(trader, stock(), 'BUY', 25, 7.25, market=True, client_intent_id='says-both')
    assert not reply.is_success()
    assert SAYS_BOTH in reply.error
    assert reply.not_submitted is True
    assert trader.placed == [] and submissions(trader) == []
    assert _notes(reply) == []                                  # nothing was placed: no reading to report
    # journalled REJECTED (its words hold no UNKNOWN: / DEFERRED:), and the same id replays the refusal
    assert trader.server_order_journal().get('says-both')['status'] == 'REJECTED'
    again = await direct_order(trader, stock(), 'BUY', 25, 7.25, market=True, client_intent_id='says-both')
    assert not again.is_success() and SAYS_BOTH in again.error and trader.placed == []


@pytest.mark.asyncio
@pytest.mark.parametrize('zero', [0, 0.0, False, ''], ids=repr)
@pytest.mark.parametrize('action', ['BUY', 'SELL'])
async def test_an_opening_that_states_a_quantity_of_zero_and_an_amount_is_not_sent(desk, action, zero):
    """BUG-02: sized from the amount, unconverted - 1,500 USD of a USD stock on a CAD account
    (148 shares at the ask) where `--amount 1500` alone is 1,500 CAD (106 shares)."""
    trader = desk()
    reply = await direct_order(trader, stock(), action, zero, None, amount=1500.0, market=True)
    assert not reply.is_success()
    assert STATES_BOTH in reply.error
    assert reply.not_submitted is True
    assert trader.placed == [] and submissions(trader) == []


@pytest.mark.asyncio
async def test_through_zero_the_reduction_is_placed_as_before_and_the_opening_half_is_not_sent(desk):
    """SELL 170 of 120 held, MARKET with a limit: 120 close - the market order they always
    were - and the 50 that would open a short are REJECTED with the contradiction's words."""
    trader = desk(120)
    reply = await direct_order(trader, stock(), 'SELL', 170, 7.25, market=True)
    assert placed(trader) == [('SELL', 120.0, 'MKT', None)]
    record, = submissions(trader)
    assert record.metadata['exit_class'] is True
    outcome = reply.execution_outcome
    assert outcome['reduction']['status'] == 'SUBMITTED' and outcome['reduction']['quantity'] == 120.0
    assert outcome['opening'] == {'status': 'REJECTED', 'quantity': 50.0, 'error': SAYS_BOTH}
    assert reply.error == f'PARTIAL: reduction SUBMITTED; opening REJECTED: {SAYS_BOTH}'
    assert _notes(reply) == [MARKET_NOTE]                      # the reduction WAS placed, and says how


# ---------------------------------------------------------------------------
# Rule 2: an order that only reduces is placed exactly as before, and the reply says which
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('approval_required', [False, True], ids=['requirement off', 'requirement on'])
async def test_a_reduction_that_says_market_and_states_a_limit_is_a_market_order_with_a_note(
        desk, approval_required):
    trader = desk(120)
    trader.require_proposal_approval = approval_required
    reply = await direct_order(trader, stock(), 'SELL', 120, 7.25, market=True)
    assert reply.is_success(), reply.error
    assert placed(trader) == [('SELL', 120.0, 'MKT', None)]
    assert _notes(reply) == [MARKET_NOTE]


@pytest.mark.asyncio
@pytest.mark.parametrize('approval_required', [False, True], ids=['requirement off', 'requirement on'])
async def test_a_reduction_that_states_a_quantity_of_zero_and_an_amount_is_sized_from_it_with_a_note(
        desk, approval_required):
    """620 at the bid of 9.90 is 62 shares - the amount read in USD, the instrument's
    currency, as it always was for a stated quantity of 0 (in CAD it would be 44)."""
    trader = desk(120)
    trader.require_proposal_approval = approval_required
    reply = await direct_order(trader, stock(), 'SELL', 0, None, amount=620.0, market=True)
    assert reply.is_success(), reply.error
    assert placed(trader) == [('SELL', 62.0, 'MKT', None)]
    assert _notes(reply) == ["sized from the amount 620.0 in USD, the instrument's currency: 62.0 shares"]


@pytest.mark.asyncio
async def test_the_note_is_on_the_reply_of_a_server_that_keeps_no_intent_journal():
    """`Trader.place_order_simple` hands the order over on two paths - through the durable
    intent, and, on a server with no database for one and a request with no intent id,
    straight from `_place_order_simple`. The reading is said on both."""
    trader = money_trader(positions=[(stock(), 120)])          # no tmp_path: the journal-less branch
    try:
        assert not isinstance(getattr(trader, 'duckdb_path', None), str)
        reply = await direct_order(trader, stock(), 'SELL', 120, 7.25, market=True)   # no client_intent_id
        assert reply.is_success(), reply.error
        assert placed(trader) == [('SELL', 120.0, 'MKT', None)]
        assert _notes(reply) == [MARKET_NOTE]
    finally:
        close_trader(trader)


@pytest.mark.asyncio
async def test_an_order_that_does_not_contradict_itself_carries_no_note(desk):
    """The control for the notes: a plain close, a plain open and a limit order say nothing."""
    close = await direct_order(desk(120), stock(), 'SELL', 120)
    opened = await direct_order(desk(), stock(), 'BUY', 25)
    limit = await direct_order(desk(), stock(), 'BUY', 25, 9.75)
    for reply in (close, opened, limit):
        assert reply.is_success(), reply.error
        assert _notes(reply) == []


# ---------------------------------------------------------------------------
# Rule 3: no authority to open - the refusals that stood, in the words that stood
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_without_the_authority_to_open_the_refusals_keep_their_words(desk):
    """`require_proposal_approval` withholds the authority from every direct order. A
    contradictory order that would open is refused there as it was - at the front door, or
    by the trader for a quantity of 0 its pre-check cannot size - and not in the new words."""
    flat = desk()
    flat.require_proposal_approval = True
    front_door = await direct_order(flat, stock(), 'BUY', 25, 7.25, market=True)
    assert not front_door.is_success() and FRONT_DOOR in front_door.error
    assert 'says market and states a limit' not in front_door.error

    sized = await direct_order(flat, stock(), 'BUY', 0, None, amount=1500.0, market=True)
    assert not sized.is_success() and NO_AUTHORITY in sized.error
    assert 'states a quantity of 0' not in sized.error
    assert flat.placed == []

    # through zero: the reduction with its note, the opening half refused in the standing words
    long = desk(120)
    long.require_proposal_approval = True
    crossing = await direct_order(long, stock(), 'SELL', 170, 7.25, market=True)
    assert placed(long) == [('SELL', 120.0, 'MKT', None)]
    assert crossing.execution_outcome['opening']['error'] == 'opening exposure requires an approved proposal'
    assert _notes(crossing) == [MARKET_NOTE]


# ---------------------------------------------------------------------------
# Rule 4 and state E3b (i): a position the server did not read keeps what it had
# ---------------------------------------------------------------------------

def _said_before_the_unit(error: str) -> bool:
    return 'says market and states a limit' not in error and 'states a quantity of 0' not in error


@pytest.mark.asyncio
async def test_an_order_whose_position_cannot_be_read_is_not_refused_for_contradicting_itself(desk):
    """The split calls the whole order an opening when the position read fails - and it may
    be a close. The new refusal is not extended to it: it goes on to the gates as it did
    (which refuse it here for the position they cannot value), in the words it always got."""
    trader = desk(120)

    def unreadable(account=''):
        raise ConnectionError('positions feed down')

    trader.client.ib.positions = unreadable
    trader.portfolio = None
    reply = await direct_order(trader, stock(), 'SELL', 120, 7.25, market=True)
    assert not reply.is_success()
    assert _said_before_the_unit(reply.error), reply.error
    assert 'aggregate position could not be valued' in reply.error


@pytest.mark.asyncio
async def test_before_the_positions_sync_has_completed_a_contradictory_order_is_placed_as_before(desk):
    """While a connection is still receiving its positions a holding that is not listed yet
    reads as flat, and a close of it is an order that only reduces: the refusal is made only
    on a connection whose positions sync has completed. The order goes on to the opening
    gates as it did, is placed - and says which reading it got."""
    trader = desk()                                   # the server's read lists nothing
    trader._positions_synced_ib = None                # ... and this connection has not synced
    reply = await direct_order(trader, stock(), 'SELL', 120, 7.25, market=True)
    assert reply.is_success(), reply.error
    assert placed(trader) == [('SELL', 120.0, 'MKT', None)]
    assert _notes(reply) == [MARKET_NOTE]

    synced = desk()                                   # the control: the same order, synced and flat
    refused = await direct_order(synced, stock(), 'SELL', 120, 7.25, market=True)
    assert not refused.is_success() and SAYS_BOTH in refused.error and synced.placed == []


@pytest.mark.asyncio
async def test_a_positions_sync_completed_by_an_earlier_connection_is_not_this_connections(desk):
    """After a reconnect the flag still names the IB object of the connection BEFORE it,
    until the new connection's own sync completes - and in that stretch a holding the new
    connection has not listed yet reads as flat, exactly as before the first sync of the
    process. "Some connection synced once" is not "this connection has synced": the refusal
    asks for THIS connection's (`is self.client.ib`), so the order goes on to the opening
    gates as it did, is placed - and says which reading it got."""
    trader = desk()                                   # the server's read lists nothing
    trader._positions_synced_ib = object()            # ... and the sync on record is another connection's
    assert trader._positions_synced_ib is not trader.client.ib
    reply = await direct_order(trader, stock(), 'SELL', 120, 7.25, market=True)
    assert reply.is_success(), reply.error
    assert placed(trader) == [('SELL', 120.0, 'MKT', None)]
    assert _notes(reply) == [MARKET_NOTE]


@pytest.mark.asyncio
@pytest.mark.parametrize(('quantity', 'limit', 'amount'), [(25, 7.25, None), (0, None, 1500.0)],
                         ids=['market and limit', 'zero quantity with amount'])
async def test_an_order_for_a_contract_that_names_no_instrument_is_not_refused_in_the_new_words(
        desk, quantity, limit, amount):
    """The split reads a position only for a contract that names an instrument (conId > 0);
    for one that names none it calls the whole order an opening WITHOUT a read. That is no
    "position the server read", so the new refusal is not made: the order goes on as it did -
    here, on a synced server with the requirement off and a quote to value it on, to the
    reservation, which refuses a contract with no conId in the words it always had."""
    nameless = Stock('AUDIT', 'SMART', 'USD', conId=0)
    trader = desk(quotes={0: quote(nameless)})
    assert trader._positions_synced_ib is trader.client.ib and not trader.require_proposal_approval
    reply = await direct_order(trader, nameless, 'BUY', quantity, limit, amount=amount, market=True)
    assert not reply.is_success()
    assert _said_before_the_unit(reply.error), reply.error
    assert 'reservation requires' in reply.error and 'exact conId' in ' '.join(reply.error.split())
    assert trader.placed == [] and _notes(reply) == []


@pytest.mark.asyncio
@pytest.mark.parametrize('broken', ['contradictions', 'contradiction_refusal', 'reading_notes'])
async def test_a_judgement_that_fails_never_costs_an_exit(desk, monkeypatch, broken):
    """The judgement runs for every direct order, before the server knows whether it is an
    exit. Whatever goes wrong in it - here each of its three functions raising - a close
    still goes out, whole, as the market order it always was."""
    def raises(*args, **kwargs):
        raise RuntimeError('the judgement is broken')

    monkeypatch.setattr(runtime_module, broken, raises)
    trader = desk(120)
    reply = await direct_order(trader, stock(), 'SELL', 120, 7.25, market=True)
    assert reply.is_success(), reply.error
    assert placed(trader) == [('SELL', 120.0, 'MKT', None)]
    crossing = desk(120)
    await direct_order(crossing, stock(), 'SELL', 170, 7.25, market=True)
    assert placed(crossing)[0] == ('SELL', 120.0, 'MKT', None)


# ---------------------------------------------------------------------------
# Rule 7: a positive quantity with an amount is not one of the two
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_positive_quantity_with_an_amount_is_placed_by_its_quantity_as_before(desk):
    trader = desk()
    reply = await direct_order(trader, stock(), 'BUY', 25, None, amount=1500.0, market=True)
    assert reply.is_success(), reply.error
    assert placed(trader) == [('BUY', 25.0, 'MKT', None)]
    assert _notes(reply) == []


# ---------------------------------------------------------------------------
# Rule 6: the SDK and the command line pass the request on and show the notes
# ---------------------------------------------------------------------------

def _sdk_on(trader):
    """The real ``MMR`` over the real handler and the real wire."""
    rpc = RecordingRpc(place_order_simple=lambda **order: unpack(pack(asyncio.run(
        TraderServiceApi(trader).place_order_simple(**order)))))
    sdk = sdk_over(rpc)
    sdk._resolve_contract = lambda symbol, sec_type='STK', exchange='', currency='': stock()
    return sdk, rpc


def test_the_sdk_sends_both_statements_and_returns_the_notes_of_a_success_and_of_a_partial(desk):
    closing, rpc = _sdk_on(desk(120))
    told = closing.sell('AUDIT', quantity=120, limit_price=7.25, market=True)
    sent, = rpc.made('place_order_simple')
    assert (sent.kwargs['limit_price'], sent.kwargs['market_order']) == (7.25, True)   # as it was made
    assert told.is_success(), told.error
    assert MARKET_NOTE in told.notes

    crossing, _ = _sdk_on(desk(120))
    partial = crossing.sell('AUDIT', quantity=170, limit_price=7.25, market=True)
    assert not partial.is_success()
    assert partial.error == f'PARTIAL: reduction SUBMITTED; opening REJECTED: {SAYS_BOTH}'
    assert partial.obj['reduction']['status'] == 'SUBMITTED'
    assert MARKET_NOTE in partial.notes

    opening, _ = _sdk_on(desk())
    refused = opening.buy('AUDIT', quantity=25, limit_price=7.25, market=True)
    assert not refused.is_success() and SAYS_BOTH in refused.error
    assert refused.not_submitted is True


@pytest.mark.parametrize('as_json', [True, False], ids=['json', 'text'])
@pytest.mark.parametrize('quantity', [120, 170], ids=['success', 'partial'])
def test_the_command_line_shows_the_note_for_a_success_and_for_a_partial(
        desk, quantity, as_json, monkeypatch, capsys):
    sdk, _ = _sdk_on(desk(120))
    result = sdk.sell('AUDIT', quantity=quantity, limit_price=7.25, market=True)
    assert result.is_success() == (quantity == 120)
    monkeypatch.setattr(mmr_cli, '_json_mode', as_json)
    capsys.readouterr()
    mmr_cli._print_trade_result(result, 'SELL', 'AUDIT')
    out = capsys.readouterr().out
    if as_json:
        printed = json.loads(out[out.index('{'):])
        assert printed['success'] is (quantity == 120)
        assert MARKET_NOTE in printed['notes']
    else:
        assert f'note: {MARKET_NOTE}' in ' '.join(out.split())


# ---------------------------------------------------------------------------
# The pure decision, against the order builder's own branches
# ---------------------------------------------------------------------------

_MARKET = [True, False, 0, 1, None]
_LIMITS = [None, 0.0, 90.0, float('nan')]
_QUANTITIES = [None, 0, 0.0, '', 10]
_AMOUNTS = [None, 0, 0.0, 500.0]


@pytest.mark.parametrize(('market', 'limit', 'quantity', 'amount'),
                         list(itertools.product(_MARKET, _LIMITS, _QUANTITIES, _AMOUNTS)))
def test_the_contradictions_named_are_the_readings_the_builder_applies(desk, market, limit, quantity, amount):
    """The exhaustive table. ``market-and-limit`` is named exactly when a limit is stated and
    the builder makes a MARKET order; ``zero-quantity-with-amount`` exactly when a quantity is
    stated and the builder takes its size from the amount."""
    found = contradictions(market, limit, quantity, amount)
    assert (MARKET_AND_LIMIT in found) == (bool(market) and limit is not None)
    assert (ZERO_QUANTITY_WITH_AMOUNT in found) == (quantity is not None and not quantity and bool(amount))
    assert set(found) <= {MARKET_AND_LIMIT, ZERO_QUANTITY_WITH_AMOUNT} and len(set(found)) == len(found)

    trader = desk()
    try:
        built = trader.executioner.helper_create_order(
            stock(), Action.BUY, quote(stock()), amount, quantity, limit, market, 0.0, 'global').order
    except Exception:
        return                                       # the builder refuses the request: no reading to name
    if MARKET_AND_LIMIT in found:
        assert built.orderType == 'MKT'              # the limit is not on the order
    if ZERO_QUANTITY_WITH_AMOUNT in found:           # sized from the amount, at the ask of 10.10
        assert float(built.totalQuantity) == math.floor(amount / 10.10)
    elif quantity:
        assert float(built.totalQuantity) == float(quantity)


_FOUND = st.sampled_from([(), (MARKET_AND_LIMIT,), (ZERO_QUANTITY_WITH_AMOUNT,),
                          (MARKET_AND_LIMIT, ZERO_QUANTITY_WITH_AMOUNT)])
_NUMBERS = st.one_of(st.none(), st.floats(), st.integers(), st.sampled_from(['UNKNOWN:', 'timeout', '', 'x' * 99]))


@settings(max_examples=300, deadline=None)
@given(found=_FOUND, limit=_NUMBERS, amount=_NUMBERS, sized=_NUMBERS,
       currency=st.one_of(st.sampled_from(['USD', 'AUD', '', 'UNKNOWN:', 'REFUSED', 'margin']), st.text(max_size=12)))
def test_no_text_holds_a_word_a_reply_is_filed_by_and_none_is_said_without_a_contradiction(
        found, limit, amount, sized, currency):
    words = refusal_text(found, limit, amount)
    notes = reading_notes(found, limit, amount, currency, sized)
    assert (words == '') == (found == ()) and len(notes) == len(found)
    for text in (words, *notes):
        assert free_of_classifying_words(text)
        assert 'UNKNOWN:' not in text and 'DEFERRED:' not in text and 'PARTIAL:' not in text
    if MARKET_AND_LIMIT in found:
        assert 'says market and states a limit price' in words and 'MARKET order' in notes[0]
    if ZERO_QUANTITY_WITH_AMOUNT in found:
        assert 'states a quantity of 0 and an amount' in words and 'sized from the amount' in notes[-1]


def test_the_words_checked_for_are_the_ones_replies_are_filed_by():
    """R9's list, lower case: the markers of the intent journal and the words callers read."""
    for word in ('UNKNOWN:', 'DEFERRED:', 'PARTIAL:', 'unknown', 'timeout', 'timed out', 'connection',
                 'reject', 'refus', 'risk gate', 'margin', 'leverage'):
        assert not free_of_classifying_words(f'an order {word} here')
    assert len(CLASSIFYING_WORDS) == 11
    assert request_module.KNOWN == (MARKET_AND_LIMIT, ZERO_QUANTITY_WITH_AMOUNT)
