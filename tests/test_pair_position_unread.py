"""A currency-pair order is refused, as a stock order is, while the position cannot be read.

THE STATE. An order in a currency pair (secType ``CASH``) arrives while the
read of the account's positions FAILS. The server cannot tell a close from an
opening, so the order is an opening to it and reaches the opening branch of
its order path. There the position is read once more, to value what the order
leaves (``Trader.aggregate_position_value``); that read fails too, and the
answer is "not a number". A stock is refused on it by the concentration check
('aggregate position could not be valued'). A pair is exempt from that check,
and was PLACED - with the approval tier off whatever the working-order book
said, and with the tier on whenever the tier could value it.

THE OWNER'S ANSWER (2026-12-15, question 15): "Refuse, as for stocks -
Refused in both cases with the reason 'the position could not be read'; it
goes out when sent again once the read works. Cost: a forex close typed as a
plain sell is refused during a failed read - new with the tier off."

WHAT HOLDS NOW, and what each test below says:

  1. the pair order is refused in that state, nothing sent, cancelled or
     reserved;
  2. on both order paths (`mmr buy` / `sell`, and approve / the executor);
  3. with the approval tier off and on - the refusal stands before the gate
     and the tier, so it is the one reason in both of the owner's cases;
  4. in the stock's sentence with the reason, under the path's own prefix for
     a gate refusal, with none of the words a reply is filed by; the direct
     path records it as it records the gate's refusal;
  5. the same order goes out when sent again once the read works;
  6. a pair whose position reads, and a stock, are untouched.

NOT COVERED BY THE ANSWER, pinned here as today's behaviour: a position row
with no size (owner decision 72's state), a row that is not a number, and a
read that answers nothing are not "the read failed" - a pair order goes out
beside them as it did.

The differential of exits against the tree before the change is
``tests/test_pair_position_unread_exit_differential.py``.
"""
import math

import pytest
from ib_async import Position

from non_stock_harness import pair, placed_orders, run, send, started_trader, stock
from non_stock_harness import retire_traders  # noqa: F401  (autouse: stops every Trader that harness built)
from trader.data.event_store import EventType
from trader.trading.executioner import POSITION_UNREAD, OpeningPositionUnreadError

PATHS = ['direct', 'expressive']
THE_REASON = 'the position could not be read'
THE_STOCKS_SENTENCE = 'aggregate position could not be valued'
GATE_PREFIX = {'direct': 'risk gate rejected: ', 'expressive': 'Risk gate: '}
FILED_BY = ('UNKNOWN', 'DEFERRED')


def _the_read_fails(trader):
    def failed():
        raise ConnectionError('positions unavailable')
    trader.get_positions = failed


def _a_pair(held=0, **kwargs):
    contract = pair()
    return started_trader(contract, held=held, portfolio_value=1_000_000, **kwargs), contract


def _cancels(trader):
    return trader.client.ib.cancelOrder.call_count


def _first_line(result):
    return str(result.error).splitlines()[0]


# ---------------------------------------------------------------------------
# 1, 2. Refused, on both paths
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize(('action', 'limit'), [('BUY', None), ('SELL', None), ('BUY', 0.85), ('SELL', 0.87)])
def test_a_pair_order_is_refused_while_the_position_read_fails(path, action, limit):
    trader, contract = _a_pair()
    _the_read_fails(trader)

    result = run(send(trader, path, contract, action, 20_000, limit))

    assert not result.is_success(), 'a pair order was sent while its position could not be read'
    assert THE_REASON in str(result.error), result.error
    assert placed_orders(trader) == [] and _cancels(trader) == 0
    assert [e for e in trader.event_store.events if e.event_type == EventType.ORDER_SUBMITTED] == []


@pytest.mark.parametrize('path', PATHS)
def test_whatever_the_working_order_book_says(path):
    """The cell the question was asked about: the read fails and the session
    cannot list its open orders. It was placed "whatever the order book
    says"; it is refused for the position, not for the book."""
    trader, contract = _a_pair()
    _the_read_fails(trader)

    def unlisted():
        raise ConnectionError('socket closed')
    trader.client.ib.openTrades = unlisted

    result = run(send(trader, path, contract, 'BUY', 20_000))

    assert not result.is_success() and THE_REASON in str(result.error), result.error
    assert 'working orders unreadable' not in str(result.error)
    assert placed_orders(trader) == []


@pytest.mark.parametrize('path', PATHS)
def test_the_close_typed_as_a_plain_sell_is_the_cost_the_answer_names(path):
    """50,000 held, SELL 20,000 while the read fails: in truth a close, an
    opening to the server ("an order we can't prove reduces exposure gets
    gated like an open"). Placed before; refused now - "a forex close typed
    as a plain sell is refused during a failed read". Nothing is cancelled
    for it."""
    trader, contract = _a_pair(held=50_000)
    _the_read_fails(trader)

    result = run(send(trader, path, contract, 'SELL', 20_000))

    assert not result.is_success() and THE_REASON in str(result.error), result.error
    assert placed_orders(trader) == [] and _cancels(trader) == 0


# ---------------------------------------------------------------------------
# 3. With the approval tier off and on
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('tier', ['off', 'on, the order under the threshold', 'on, the order above it and no key',
                                  'on, the order above it with the key', 'on, and the tier cannot value the order'])
def test_the_reason_is_the_positions_with_the_tier_off_and_on(path, tier):
    """The owner's two cases and the ones between them. With the tier on and
    no usable rate the order was refused by the tier ('the order notional
    could not be valued'); with the tier able to value it and satisfied, it
    was placed. One refusal now, with one reason, made before the tier is
    asked."""
    trader, contract = _a_pair()
    _the_read_fails(trader)
    key = ''
    if tier != 'off':
        trader.approver_key = 'held-by-the-approver-only'
        trader.approver_required_above_usd = 10_000_000.0 if 'under' in tier else 1_000.0
        key = trader.approver_key if 'with the key' in tier else ''
    if 'cannot value' in tier:
        trader.client.ib.accountValues = lambda: [
            row for row in _a_pair()[0].client.ib.accountValues() if row.tag != 'ExchangeRate']

    result = run(send(trader, path, contract, 'SELL', 20_000, approver_key=key))

    assert not result.is_success() and THE_REASON in str(result.error), result.error
    assert 'notional could not be valued' not in str(result.error) and 'approver' not in str(result.error).lower()
    assert placed_orders(trader) == []


# ---------------------------------------------------------------------------
# 4. The words, and the record
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('path', PATHS)
def test_it_is_the_stocks_refusal_with_the_reason(path):
    """A stock in the same state, on the same path: the gate's refusal for an
    exposure it cannot value. The pair's reply is that reply - the same
    prefix, the same sentence, the same "nothing was sent" flag - followed by
    the reason."""
    share = stock()
    a_stock = started_trader(share, portfolio_value=1_000_000)
    _the_read_fails(a_stock)
    for_the_stock = run(send(a_stock, path, share, 'BUY', 10, 9.00))
    assert not for_the_stock.is_success() and placed_orders(a_stock) == []
    assert _first_line(for_the_stock).endswith(GATE_PREFIX[path] + THE_STOCKS_SENTENCE), for_the_stock.error

    trader, contract = _a_pair()
    _the_read_fails(trader)
    for_the_pair = run(send(trader, path, contract, 'BUY', 20_000))

    assert _first_line(for_the_pair).endswith(GATE_PREFIX[path] + POSITION_UNREAD), for_the_pair.error
    assert POSITION_UNREAD.startswith(THE_STOCKS_SENTENCE + ': ' + THE_REASON)
    assert (_first_line(for_the_pair).split(THE_STOCKS_SENTENCE)[0]
            == _first_line(for_the_stock).split(THE_STOCKS_SENTENCE)[0])
    assert getattr(for_the_pair, 'not_submitted', None) == getattr(for_the_stock, 'not_submitted', None)
    assert type(for_the_pair.exception) is type(for_the_stock.exception)


def test_the_reply_carries_no_word_a_reply_is_filed_by():
    """UNKNOWN reserves an intent and DEFERRED makes it retryable; this is a
    refusal that sent nothing."""
    assert not any(word in POSITION_UNREAD.upper() for word in FILED_BY)
    assert 'not sent' in POSITION_UNREAD


def test_the_direct_path_records_it_as_it_records_the_gates_refusal():
    """One RISK_GATE_REJECTED row, as for the stock refused by the gate in
    that state; no ORDER_SUBMITTED row."""
    def rejected(trader):
        return [e.event_type for e in trader.event_store.events
                if e.event_type in (EventType.RISK_GATE_REJECTED, EventType.ORDER_SUBMITTED)]

    share = stock()
    a_stock = started_trader(share, portfolio_value=1_000_000)
    _the_read_fails(a_stock)
    run(send(a_stock, 'direct', share, 'BUY', 10, 9.00))

    trader, contract = _a_pair()
    _the_read_fails(trader)
    run(send(trader, 'direct', contract, 'BUY', 20_000))

    assert rejected(trader) == rejected(a_stock) == [EventType.RISK_GATE_REJECTED]


@pytest.mark.parametrize('path', PATHS)
def test_a_record_that_cannot_be_written_does_not_place_the_order(path):
    trader, contract = _a_pair()
    _the_read_fails(trader)

    def full(event):
        raise OSError('disk full')
    trader.event_store.append = full

    result = run(send(trader, path, contract, 'BUY', 20_000))

    assert not result.is_success() and THE_REASON in str(result.error), result.error
    assert placed_orders(trader) == []


# ---------------------------------------------------------------------------
# 5. Sent again once the read works
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize(('held', 'action', 'what'), [(0, 'BUY', 'an opening'), (50_000, 'SELL', 'a close')])
def test_the_same_order_goes_out_when_sent_again_once_the_read_works(path, held, action, what):
    trader, contract = _a_pair(held=held)
    reads = trader.get_positions
    _the_read_fails(trader)
    refused = run(send(trader, path, contract, action, 20_000))
    assert not refused.is_success() and placed_orders(trader) == []

    trader.get_positions = reads
    again = run(send(trader, path, contract, action, 20_000))

    assert again.is_success(), again.error
    assert placed_orders(trader) == [(action, 20_000.0, 'MKT')]
    stamps = [bool(e.metadata.get('exit_class')) for e in trader.event_store.events
              if e.event_type == EventType.ORDER_SUBMITTED]
    assert stamps == [what == 'a close']


# ---------------------------------------------------------------------------
# 6. Untouched: a pair whose position reads, and a stock
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize(('held', 'action', 'quantity', 'sent'), [
    (0, 'BUY', 20_000, [('BUY', 20_000.0, 'MKT')]),
    (0, 'SELL', 20_000, [('SELL', 20_000.0, 'MKT')]),
    (50_000, 'SELL', 20_000, [('SELL', 20_000.0, 'MKT')]),
    (50_000, 'SELL', 50_000, [('SELL', 50_000.0, 'MKT')]),
    (50_000, 'SELL', 70_000, [('SELL', 50_000.0, 'MKT'), ('SELL', 20_000.0, 'MKT')]),
    (-50_000, 'BUY', 50_000, [('BUY', 50_000.0, 'MKT')]),
])
def test_a_pair_whose_position_reads_is_placed_as_it_was(path, held, action, quantity, sent):
    trader, contract = _a_pair(held=held)
    result = run(send(trader, path, contract, action, quantity))
    assert result.is_success(), result.error
    assert placed_orders(trader) == sent


def test_nothing_is_raised_for_a_stock_and_the_answer_is_still_not_a_number():
    """The figure the gate refuses a stock on is the figure it was."""
    share = stock()
    trader = started_trader(share, portfolio_value=1_000_000)
    _the_read_fails(trader)
    assert math.isnan(trader.aggregate_position_value(share, 'BUY', 10, 100.0))


def test_for_a_pair_the_valuation_says_what_it_could_not_read():
    trader, contract = _a_pair()
    assert trader.aggregate_position_value(contract, 'BUY', 20_000, 17_000.0) == 17_000.0
    _the_read_fails(trader)
    with pytest.raises(OpeningPositionUnreadError) as raised:
        trader.aggregate_position_value(contract, 'BUY', 20_000, 17_000.0)
    assert str(raised.value) == POSITION_UNREAD


# ---------------------------------------------------------------------------
# Not covered by the answer: today's behaviour, by name
# ---------------------------------------------------------------------------

NOT_A_FAILED_READ = {
    'a row with no size': lambda trader, contract: [Position(trader.ib_account, contract, None, 1.0)],
    'a row that is not a number': lambda trader, contract: [Position(trader.ib_account, contract, float('nan'), 1.0)],
    'an infinite row': lambda trader, contract: [Position(trader.ib_account, contract, float('inf'), 1.0)],
    'the read answers nothing': lambda trader, contract: None,
}


@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('state', sorted(NOT_A_FAILED_READ))
def test_not_covered_by_the_answer_a_pair_beside_a_position_that_is_read_and_says_nothing_is_placed_as_it_was(
        path, state):
    """The answer is for a read that FAILS ("refused during a failed read";
    "once the read works"). These reads answer; what they answer cannot be
    believed. A stock's opening is refused beside the first three; a pair's
    goes out, as it did. Recorded for the owner, not decided here."""
    trader, contract = _a_pair()
    rows = NOT_A_FAILED_READ[state]
    trader.get_positions = lambda: rows(trader, contract)

    result = run(send(trader, path, contract, 'BUY', 20_000))

    assert result.is_success(), result.error
    assert placed_orders(trader) == [('BUY', 20_000.0, 'MKT')]


@pytest.mark.parametrize('path', PATHS)
def test_the_opening_half_of_a_crossing_order_is_refused_and_its_reduction_stands(path):
    """50,000 held, SELL 70,000. The server reads the position, splits the
    order and sends the reduction; the read made to value the opening half
    then fails. A stock's opening half is refused there; so is the pair's.
    The reduction is the order it was."""
    trader, contract = _a_pair(held=50_000)
    trader._opening_position_read = lambda conid: (None, None)       # the valuation's read, and no other

    result = run(send(trader, path, contract, 'SELL', 70_000))

    assert placed_orders(trader) == [('SELL', 50_000.0, 'MKT')]
    stamps = [bool(e.metadata.get('exit_class')) for e in trader.event_store.events
              if e.event_type == EventType.ORDER_SUBMITTED]
    assert stamps == [True] and _cancels(trader) == 0
    assert THE_REASON in str(getattr(result, 'error', '') or '') + str(getattr(result, 'obj', '') or '') + str(
        getattr(result, 'warnings', '') or ''), vars(result)
