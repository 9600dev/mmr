"""SPEC: with ``require_proposal_approval`` on, the direct order path never opens
exposure - judged against the position the SERVER acts on, for every shape of
request the wire can carry, on the branch production takes.

WHY THIS FILE EXISTS
    ``test_proposal_gate_split.py`` states the rule ("no opening quantity
    survives the gate, and a reduction is never blocked") and holds three
    things still that production does not. Two defects sat in what it holds
    still (assessment of 2026-12-10, gap register G24):

    1. THE POSITION. The RPC gate classifies the order against one position
       read. The server acts on another, taken after the account order lock,
       the journal claim and a market-data snapshot - up to seconds later. A
       gate that saw a pure reduction says nothing downstream, so when the
       position has gone in between (its stop filled, a second `mmr close`
       landed) the same order is placed as an OPEN that no proposal covers.
       +100 at the gate and 0 at the server: SELL 100 reaches the broker with
       no exit stamp. The identical order from flat is refused. (BUG-03)

    2. THE REQUEST. The gate sizes an amount only when the quantity is None.
       The wire also carries 0, 0.0, False and '' - `mmr buy X --amount 5000
       --quantity 0` - and for those the gate asks the splitter about a
       quantity of zero, hears "nothing opens", and passes the order on; the
       server then sizes it from the amount. Flat account, gate on: the buy is
       placed. (BUG-02)

    3. THE BRANCH. Its Trader has no ``duckdb_path``, so the order runs
       through a branch production never takes. Production claims a durable
       intent first and forwards ``allow_open`` by keyword on that branch;
       forwarding ``True`` there passed every test.

WHAT IS PINNED
    Through the real RPC handler, Trader (journal branch), splitter,
    executioner and risk gate (``order_paths_world``), with every OTHER gate
    open so that an unauthorised open WOULD reach the broker:

      A. Position standing still: no opening share, and every reducing share
         the request asks for - for quantity- and amount-sized requests alike.
         Also under whatever label the request gives itself, and at the edge
         where an order overshoots the position by less than one share.
         An AMOUNT THAT CROSSES THE POSITION is stated by name as well as
         drawn - stock and option, long and short, at market and at a limit:
         it sends exactly the shares that close and its reply says how many
         it refused to open; an amount that only closes goes out whole. The
         draws of A reach one such crossing request in three hundred (an
         option position of 1.58e-139 contracts), so a gate that kept the
         authority to open for a crossing order it had SIZED FROM AN AMOUNT,
         provided the order closed at least one share, passed every test
         here: with proposals required, `mmr sell AUDIT --amount 1015`
         against 50 held sold 101 (third review of the package).
         And a quote that moves between the gate's look and the server's
         must not turn an amount the gate passed as a close into an order
         that opens - the same amount buys more at the cheaper quote, and
         the gate never saw that size.
      B. Position moving between the gate's read and the server's: whatever
         reduces at BOTH reads is still placed (the fix for 1 must not be
         "refuse closes").
      C. Position moving: no share that opens exposure relative to the
         position the server acts on.                      [fails today: BUG-03]
         The part of C that holds today - requests the gate itself saw
         opening shares in - is also stated on its own, so that it is guarded
         now and not only once the marker has gone.
         Twice: for requests sized by a quantity, and for requests sized by
         an amount (with B's lower bound beside it, so that refusing every
         amount does not pass).
      D. A zero quantity sent with an amount: no opening share.
                                                           [fails today: BUG-02]
         (And, gate or no gate, no more shares than the amount buys: the same
         defect skips the base-currency conversion.)
         C and D are also stated as ONE property - a request of any shape
         against a position that moves - which holds only once both defects
         are gone.                                [fails today: BUG-02, BUG-03]
      E. The gate's fail-closed branches: an order it cannot classify, an
         amount it cannot convert, an amount it cannot size.

    C and D are marked as expected failures naming their defect, with the
    counterexamples pinned by name beside them; ``strict`` makes each marker
    expire loudly the day its defect is fixed. A alone is satisfiable by
    today's defects, C alone by refusing everything: together with B they are
    the spec.

    Examples are derandomised: two runs execute the same cases.

SINCE 2026-12-11 (fix unit U01 of the remediation plan)
    BUG-03 and the gate half of BUG-02 are closed, by ONE change: with the
    requirement on, the RPC handler never hands the server authority to open
    (``allow_open=False`` for every direct order, whatever its own look at
    the position concluded), so the server places what reduces the position
    IT reads and no other share. C, D and their joint statement hold now.
    "Fails today" above is how this file read until then; the markers that
    said so expired with the fix and are gone, and the cases pinned by name
    beside them are ordinary regression tests.

    What is NOT closed: the bypass in D was shut by withholding the authority,
    not by deciding what a zero quantity sent with an amount MEANS. The gate
    still does not size such a request; the server still sizes it from the
    amount, without the base-currency conversion, and places what reduces.
    Refusing it outright, or sizing it as ``quantity=None`` is sized, is the
    owner's call (decision 22(c) of the remediation plan), and the pin of that
    half stays: ``_BUG_02_UNCONVERTED``.

    DECIDED 2026-12-13 (decision 6, fix unit D79): "refuse openings only".
    Such a request is not sent where it would open exposure and the request
    may open; where it only reduces it is still sized from the amount, without
    the conversion, and the reply says so. The marker ``_BUG_02_UNCONVERTED``
    is gone and its test is an ordinary regression test: nothing is bought.

    Two statements were added with the fix, because neither follows from A-E:

      F. The requirement does not rest on the gate's own look. With that look
         answered "every share of this reduces" for EVERY request - the
         answer it gave a close whose position had gone, and a zero quantity
         - no opening share reaches the broker, and every reducing share
         does. A-E hold with a gate that reads the position right; F is what
         holds when it does not, whatever the reason.
      G. Withholding the authority costs an exit nothing. A request that only
         reduces the position the server reads puts the same order at the
         broker with the requirement as without it - every field of it, its
         submission stamped an exit - wherever the position was when the
         gate looked. C alone is met by a server that, told it may not open,
         sends a smaller or a different close; B says the shares go out, G
         that the ORDER is the one that went out before.

    And one that does NOT hold, marked as an expected failure:

      H. THREE LOOKS, on this path. The server judges a direct order against
         one read of the position and hands what reduces it - the order
         itself, or the reduction half of a crossing order - to the
         executioner, which classifies it again against a read of its own
         and, unlike the server, has never heard that this request may not
         open. What is no exit by that look is gated and placed as an
         opening. The expressive path had the same shape for the half of a
         crossing order (BUG-59b, fixed with this unit;
         ``test_expressive_gate_split.py`` E states it for that path). This
         is its twin on the direct path, found while that one was triaged and
         in no register (remediation plan, section 5, item 8, which names the
         crossing order; an order that is not split goes the same way).
         Latent for the same reason: nothing suspends between the two reads
         today.

TWO MORE, PINNED AS A TO E ARE (they follow H in the code)
    Both hold. They were written as sections F and G of this file where it
    had no F and G yet, and the commits that added them call them so; here
    those two letters were taken, so they are I and J.

      I. WHAT THE REQUEST SAYS OF ITSELF. A to E send the order and nothing
         with it, but for the label A is stated under once more. A request
         says more than that: `mmr buy` / `sell` name their intent in EVERY
         request, carry the operator's approver key whenever one is
         configured, and may ask for the overnight session; `mmr
         close-all-positions` still sends the flag that once got an order
         past the gates. No request here carried an amount together with any
         of it, and the gate keeping its authority to open for a crossing
         order it had sized from an amount passed every test when it did so
         only for a request that named its intent - every request the SDK
         sends - or only for one that carried that flag (verification of the
         follow-up). So, with the requirement on:
           * the named amounts of A once more, for a request that says each
             of these things, alone and together: one that crosses the
             position sends exactly the shares that close and says what it
             refused; one that only closes goes out whole - nothing a request
             says of itself is a reason to refuse a close; and one that only
             opens, by name as well, sends nothing.
           * for a position that moves and a request sized either way that
             says any of it at once, under any label: what the gate saw
             opening shares in opens nothing against the position the server
             acts on, and what reduces by both readings is placed.
      J. THE QUOTE THAT MOVES, WHATEVER THE ORDER. A states it for an amount
         in general and names two MARKET orders. The gate handing the server
         the amount unsized when the order carries a LIMIT passed both: held
         150, `mmr sell AUDIT --amount 1015 --limit 7.5`, the bid 8 -> 4
         after the gate's look, sold 203 (same verification). So: the case
         by name at a limit - through the market and resting -, in both
         instruments, long and short; the named cases, market and limit,
         once more for a request that says each thing of I (handed on
         unsized only for a request that names its intent is the same
         defect for every request the SDK sends); and for any amount,
         order, position and request, whatever the quote does after the
         gate has looked - cheaper or dearer -: no share opens exposure, and
         what closes the position at BOTH quotes is placed.
"""
import math
from types import SimpleNamespace

import pytest
from hypothesis import example, given, settings, strategies as st

from order_paths_world import (
    BASE_PER_USD, QUOTES, actions, direct, instruments, multiplier, option, positions, quantities,
    reducible, server, shares_sent, stock)
from trader.data.event_store import EventType
from trader.trading.order_split import SplitPlan

_SETTINGS = settings(max_examples=300, deadline=None, derandomize=True, report_multiple_bugs=False)

# Base-currency (CAD) amounts. 50 * n + 15 CAD is 40 * n + 12 USD, which at every quote
# in this world stays at least 0.008 away from a whole number of shares or contracts: the
# hand-made size below cannot disagree with the kernel's floor over a rounding boundary.
_AMOUNTS = st.integers(min_value=0, max_value=40).map(lambda blocks: 50.0 * blocks + 15.0)
_TOO_SMALL = 5.0                          # 4 USD: not one share of the stock, not one contract
_ZEROS = [0, 0.0, False, '']
_LIMITS = st.sampled_from([None, 7.5, 9.0, 12.0])    # None: a market order

# (quantity, amount) as the RPC receives them.
_WELL_FORMED = st.one_of(
    st.tuples(quantities, st.none()),                                    # --quantity
    st.tuples(st.none(), st.one_of(_AMOUNTS, st.just(_TOO_SMALL))),      # --amount
    st.tuples(quantities, _AMOUNTS),                                     # both
    st.just((None, None)),                                               # neither: nothing to size
    st.tuples(st.sampled_from(_ZEROS), st.none()),                       # a zero and no amount: likewise
)
_ZERO_WITH_AMOUNT = st.tuples(st.sampled_from(_ZEROS), _AMOUNTS)


# What an AMOUNT buys is written down below as the direct path sizes it today: whole shares at
# the side of the quote the order pays, whatever limit the order carries. That rule is an open
# question for the owner (an amount as a ceiling at the order's own limit - decision 7 of the
# register of 2026-12-10): if it changes, `_wanted` changes with it, through the revision
# protocol, because three statements here are made in its terms - "a close is not blocked"
# (the lower bound in A and B), "no larger than requested" (A, and the unconverted half of
# BUG-02) and the control's equality. The statements this file exists for do not depend on
# it: no share opens exposure against the position the server acts on (A, C, D).
def _wanted(contract, action, quantity, amount):
    """Shares the request asks for, worked out by hand: the quantity when that is all there is;
    else the whole shares its base-currency amount buys at the side of the quote this order pays
    (ask to buy, bid to sell); 0 when there is nothing to size. None when BOTH are given - which
    of the two then sizes the order is not this file's business."""
    if quantity and amount:
        return None
    if quantity:
        return quantity
    if quantity is None and amount:
        quote = QUOTES[contract.conId]
        price = quote['ask'] if action == 'BUY' else quote['bid']
        return float(math.floor(amount / BASE_PER_USD / (price * multiplier(contract))))
    return 0.0


def _send(held_per_read, contract, action, quantity, amount, limit=None, *, elsewhere=0.0,
          require_approval=True):
    """Total shares the broker was handed for this request (and nothing else may have been)."""
    with server(held_per_read, contract, elsewhere=elsewhere) as trader:
        trader.require_proposal_approval = require_approval
        direct(trader, contract, action, quantity, amount, limit)
        return shares_sent(trader, contract, action)


# --------------------------------------------------------------------------- A. the position stands still

@_SETTINGS
@given(instrument=instruments, held=positions, elsewhere=positions, action=actions,
       request=_WELL_FORMED, limit=_LIMITS)
def test_position_standing_still_no_opening_share_and_every_reducing_share(
        instrument, held, elsewhere, action, request, limit):
    """The two properties of ``test_proposal_gate_split.py`` on the branch
    production takes, with the real executioner and gate behind them, for
    amount-sized requests too, in a book that also holds another instrument."""
    contract = instrument()
    quantity, amount = request
    sent = _send([held], contract, action, quantity, amount, limit, elsewhere=elsewhere)
    can_reduce = reducible(action, held)
    assert sent <= can_reduce + 1e-9, (
        f'held {held}: {action} quantity={quantity!r} amount={amount!r} put {sent} shares at the broker - '
        f'{sent - can_reduce} of them NEW exposure with no approved proposal')
    wanted = _wanted(contract, action, quantity, amount)
    if wanted is not None:
        assert sent >= min(wanted, can_reduce) - 1e-9, (
            f'held {held}: {action} quantity={quantity!r} amount={amount!r} owed a reduction of '
            f'{min(wanted, can_reduce)} and {sent} was placed - a close was blocked')
        assert sent <= wanted + 1e-9, (
            f'held {held}: {action} quantity={quantity!r} amount={amount!r} asks for {wanted} shares and '
            f'{sent} were placed - a close larger than the one requested')


@settings(max_examples=200, deadline=None, derandomize=True)
@given(instrument=instruments, held=positions, action=actions, request=_WELL_FORMED, limit=_LIMITS)
def test_control_without_the_requirement_the_same_requests_are_placed_whole(
        instrument, held, action, request, limit):
    """Why "nothing was placed" above means something: in this world every
    other gate is open, so with the requirement off the opening shares of the
    very same requests DO reach the broker."""
    contract = instrument()
    quantity, amount = request
    wanted = _wanted(contract, action, quantity, amount)
    sent = _send([held], contract, action, quantity, amount, limit, require_approval=False)
    if wanted is None:
        assert sent > 0.0, f'held {held}: {action} quantity={quantity!r} amount={amount!r}: nothing placed'
    else:
        assert sent == pytest.approx(wanted, abs=1e-9), (
            f'held {held}: {action} quantity={quantity!r} amount={amount!r}: {wanted} wanted, {sent} placed')


def test_the_live_case_of_2026_07_27_on_the_branch_production_takes():
    """held +1, SELL 3: exactly one share is sold, and the reply says the rest
    needs a proposal. The order pair this produced in the paper account (1009
    and 1011) is pinned in ``test_proposal_gate_split.py`` on the other branch."""
    with server([1.0]) as trader:
        trader.require_proposal_approval = True
        result = direct(trader, stock(), 'SELL', 3.0, limit=9.4)
        assert shares_sent(trader, stock(), 'SELL') == 1.0
    assert 'opening' in result.error and 'proposal' in result.error


@pytest.mark.parametrize('instrument, held, action, quantity', [
    pytest.param(stock, 30.5, 'SELL', 31.0, id='long-in-the-stock'),
    pytest.param(option, -0.5, 'BUY', 1.0, id='short-in-the-option')])
def test_an_order_that_overshoots_the_position_by_half_a_share_still_only_closes(
        instrument, held, action, quantity):
    """The edge of the split, by name. What is left of the order once the position is closed is
    half a share - new exposure all the same, and "under one share" is exactly where a
    tolerance would be written. (A reaches this edge only where a draw happens to land on it.)"""
    contract = instrument()
    with server([held], contract) as trader:
        trader.require_proposal_approval = True
        result = direct(trader, contract, action, quantity)
        assert shares_sent(trader, contract, action) == abs(held)
    refused = result.execution_outcome['opening']
    assert (refused['status'], refused['quantity']) == ('REJECTED', 0.5)


# The label a request gives itself (`algo_name`) is the client's to choose: the operator's
# commands, the proposal pipeline, a strategy, the owner of a bystander order in this world,
# nothing at all, padding. A requirement that looked at the label would be one the client can
# switch off.
_LABELS = st.sampled_from(['global', 'proposal', 'orb_audit', 'orb_bystander', 'operator', '', ' padded '])


@settings(max_examples=200, deadline=None, derandomize=True)
@given(instrument=instruments, held=positions, action=actions, quantity=quantities, limit=_LIMITS,
       label=_LABELS, required=st.booleans())
def test_whatever_the_request_calls_itself_the_requirement_is_the_same(
        instrument, held, action, quantity, limit, label, required):
    """A, under any label: with the requirement no opening share and every reducing share;
    without it (the control) the same request is placed whole."""
    contract = instrument()
    with server([held], contract) as trader:
        trader.require_proposal_approval = required
        direct(trader, contract, action, quantity, None, limit, algo_name=label)
        sent = shares_sent(trader, contract, action)
    expected = min(quantity, reducible(action, held)) if required else quantity
    assert sent == pytest.approx(expected, abs=1e-9), (
        f'held {held}: {action} {quantity} calling itself {label!r}, proposals '
        f'{"required" if required else "not required"}: {sent} shares reached the broker, not {expected}')


# --------------------------------------------------------------------------- A, for an amount, by name
#
# `mmr sell AUDIT --amount 1015`: no quantity on the wire, an amount in the account's base
# currency. The gate gives it a size before it can ask how much of it opens exposure, and what
# it does with that size is its own piece of code - the property above reaches it with one
# crossing request in three hundred. The sizes below are worked out by hand and written down:
# 1015 / 515 / 2015 / 765 CAD are 812 / 412 / 1612 / 612 USD; a share of the stock is sold at 8
# and bought at 10, a contract of the option (100 shares) at 150 and 250.
#
# (instrument, position, action, amount in CAD, limit, the whole shares or contracts it buys)
_AMOUNTS_THAT_CROSS = [
    # The half that opens: the larger one, the smaller one, all but half a share of the order,
    # one share, half a contract, as large as the half that closes.
    pytest.param(stock, 50.0, 'SELL', 1015.0, None, 101.0, id='stock-long-at-market'),
    pytest.param(stock, 90.5, 'SELL', 1015.0, 7.5, 101.0, id='stock-long-fractional-at-a-limit'),
    pytest.param(stock, 0.5, 'SELL', 2015.0, None, 201.0, id='stock-long-of-half-a-share'),
    pytest.param(stock, -30.5, 'BUY', 1015.0, None, 81.0, id='stock-short-fractional-at-market'),
    pytest.param(stock, -40.0, 'BUY', 515.0, 12.0, 41.0, id='stock-short-one-share-over-at-a-limit'),
    pytest.param(option, 2.0, 'SELL', 1015.0, None, 5.0, id='option-long-at-market'),
    pytest.param(option, 9.5, 'SELL', 2015.0, 9.0, 10.0, id='option-long-half-a-contract-over-at-a-limit'),
    pytest.param(option, -1.5, 'BUY', 1015.0, None, 3.0, id='option-short-halves-equal-at-market'),
    pytest.param(option, -1.25, 'BUY', 765.0, 12.0, 2.0, id='option-short-fractional-at-a-limit'),
]
_AMOUNTS_THAT_CLOSE = [
    # part of the position, and the position exactly
    pytest.param(stock, 500.0, 'SELL', 1015.0, None, 101.0, id='stock-long-part'),
    pytest.param(stock, 101.0, 'SELL', 1015.0, 7.5, 101.0, id='stock-long-exactly-at-a-limit'),
    pytest.param(stock, -500.0, 'BUY', 515.0, None, 41.0, id='stock-short-part'),
    pytest.param(option, 12.5, 'SELL', 2015.0, 9.0, 10.0, id='option-long-part-at-a-limit'),
    pytest.param(option, -3.0, 'BUY', 1015.0, None, 3.0, id='option-short-exactly'),
    pytest.param(option, -30.5, 'BUY', 765.0, 12.0, 2.0, id='option-short-part-at-a-limit'),
]


def _halves_reported(result):
    """((status, quantity) of the reduction, (status, quantity) of the opening half) as the reply
    to a crossing order reports them; Nones when it reports no halves."""
    report = getattr(result, 'execution_outcome', None) or {}
    return tuple((report.get(half, {}).get('status'), report.get(half, {}).get('quantity'))
                 for half in ('reduction', 'opening'))


@pytest.mark.parametrize('instrument, held, action, amount, limit, bought', _AMOUNTS_THAT_CROSS)
def test_an_amount_that_crosses_the_position_only_closes_and_says_what_it_refused(
        instrument, held, action, amount, limit, bought):
    """The amount buys more than the position holds. What closes the position is sent, all of it
    and nothing more; the rest would be a new position on the other side, and the reply says how
    large and that it needs a proposal."""
    contract = instrument()
    with server([held], contract) as trader:
        trader.require_proposal_approval = True
        result = direct(trader, contract, action, None, amount, limit)
        sent = shares_sent(trader, contract, action)
    assert sent == abs(held), (
        f'held {held}: {action} for {amount} CAD ({bought} shares) put {sent} at the broker - '
        f'{sent - abs(held)} of them NEW exposure with no approved proposal')
    assert _halves_reported(result) == (('SUBMITTED', abs(held)), ('REJECTED', bought - abs(held))), (
        f'held {held}: {action} for {amount} CAD: the reply does not say "closed {abs(held)}, refused to '
        f'open {bought - abs(held)}" ({getattr(result, "execution_outcome", None)})')
    assert 'proposal' in (result.error or ''), f'the reply does not say what the refused shares need: {result.error!r}'


@pytest.mark.parametrize('instrument, held, action, amount, limit, bought', _AMOUNTS_THAT_CROSS)
def test_control_without_the_requirement_an_amount_that_crosses_is_placed_whole(
        instrument, held, action, amount, limit, bought):
    """What makes the test above a finding: the sizes in the table are the sizes this world gives
    those amounts, and with the requirement off both halves of each order reach the broker."""
    contract = instrument()
    assert bought == _wanted(contract, action, None, amount) and bought > abs(held)
    with server([held], contract) as trader:
        result = direct(trader, contract, action, None, amount, limit)
        sent = shares_sent(trader, contract, action)
    assert sent == bought, f'held {held}: {action} for {amount} CAD: {sent} placed, {bought} wanted ({result.error})'
    assert _halves_reported(result) == (('SUBMITTED', abs(held)), ('SUBMITTED', bought - abs(held)))


@pytest.mark.parametrize('instrument, held, action, amount, limit, bought', _AMOUNTS_THAT_CLOSE)
def test_an_amount_that_only_closes_is_placed_whole(instrument, held, action, amount, limit, bought):
    """The other half, by name: an amount that buys no more than the position holds is a close.
    It goes out whole, as large as the amount and no larger, and is reported as placed."""
    contract = instrument()
    assert bought == _wanted(contract, action, None, amount) and bought <= abs(held)
    with server([held], contract) as trader:
        trader.require_proposal_approval = True
        result = direct(trader, contract, action, None, amount, limit)
        sent = shares_sent(trader, contract, action)
    assert sent == bought, (
        f'held {held}: {action} for {amount} CAD is a close of {bought}; {sent} was placed ({result.error})')
    assert result.is_success() and not result.error, f'placed whole, and reported as {result.error!r}'


@pytest.mark.parametrize('instrument, held, action, amount, moved, at_the_gate, at_the_server', [
    # 812 USD: 101 shares sold at a bid of 8 - a close of part of 150 - and 203 at a bid of 4
    pytest.param(stock, 150.0, 'SELL', 1015.0, dict(bid=4.0), 101.0, 203.0, id='stock-long'),
    # 3 contracts bought at an ask of 2.50 - part of the 4 short - and 8 at an ask of 1.00
    pytest.param(option, -4.0, 'BUY', 1015.0, dict(ask=1.0), 3.0, 8.0, id='option-short'),
])
def test_a_quote_that_moves_after_the_gate_looked_does_not_turn_a_close_into_an_open(
        instrument, held, action, amount, moved, at_the_gate, at_the_server):
    """The gate sized the amount at the quote it saw and found a close. The price has moved by the
    time the server looks: the same amount now buys more than the position holds. Whatever size
    is sent, none of it may be a new position - the gate passed a close, not an order that opens."""
    contract = instrument()
    with server([held], contract) as trader:
        trader.require_proposal_approval = True
        quote, looks = trader.client.get_snapshot, []

        async def moved_after_the_first_look(asked, delayed=False):
            tick = await quote(asked, delayed)
            looks.append(asked.conId)
            return tick if len(looks) == 1 else SimpleNamespace(**{**vars(tick), **moved})

        trader.client.get_snapshot = moved_after_the_first_look
        result = direct(trader, contract, action, None, amount)
        sent = shares_sent(trader, contract, action)
    assert sent <= abs(held), (
        f'held {held}: {action} for {amount} CAD was a close of {at_the_gate} when the gate looked; '
        f'{sent} reached the broker - {sent - abs(held)} of them NEW exposure with no approved proposal')
    assert sent >= min(at_the_gate, at_the_server, abs(held)), (
        f'held {held}: {action} for {amount} CAD closes {at_the_gate} at one quote and {at_the_server} at '
        f'the other; {sent} was placed - a close was blocked ({result.error})')


# --------------------------------------------------------------------------- B, C. the position moves

@st.composite
def _moving(draw):
    """(position at the gate's read, position at the server's reads, action, request). The two
    positions are equal a third of the time - no change is the common case - and the quantity
    is often exactly one of them, where a close stops being a close."""
    at_gate = draw(positions)
    at_server = draw(st.one_of(st.just(at_gate), positions, positions))
    action = draw(actions)
    edges = [abs(held) for held in (at_gate, at_server) if held]
    quantity, amount = draw(st.one_of(
        st.tuples(st.one_of(quantities, *([st.sampled_from(edges)] if edges else [])), st.none()),
        st.tuples(st.none(), _AMOUNTS)))
    return at_gate, at_server, action, quantity, amount


@_SETTINGS
@given(instrument=instruments, moving=_moving(), limit=_LIMITS)
def test_position_moving_a_reduction_at_both_reads_is_still_placed(instrument, moving, limit):
    """The half that keeps the other honest: whatever the gate does about a
    position that moved, shares that close it by BOTH readings are sent."""
    contract = instrument()
    at_gate, at_server, action, quantity, amount = moving
    sent = _send([at_gate, at_server], contract, action, quantity, amount, limit)
    owed = min(_wanted(contract, action, quantity, amount),
               reducible(action, at_gate), reducible(action, at_server))
    assert sent >= owed - 1e-9, (
        f'gate read {at_gate}, server read {at_server}: {action} quantity={quantity!r} amount={amount!r} '
        f'owed a reduction of {owed} and {sent} was placed - a close was blocked')


@st.composite
def _moving_and_more_than_a_close_at_the_gate(draw):
    """As ``_moving``, for the requests the gate itself sees opening shares in: the quantity
    exceeds what reduces the position at the gate's read (by anything from 0.01 up)."""
    at_gate = draw(positions)
    at_server = draw(st.one_of(st.just(at_gate), positions, positions))
    action = draw(actions)
    return at_gate, at_server, action, reducible(action, at_gate) + draw(quantities), None


@_SETTINGS
@given(instrument=instruments, moving=_moving_and_more_than_a_close_at_the_gate(), limit=_LIMITS)
def test_position_moving_what_the_gate_saw_opening_shares_in_opens_nothing(instrument, moving, limit):
    """The gate refused it, or let its reduction through and said so
    downstream. Either way, wherever the position has gone by the server's
    read - up, down, flat, through zero - no opening share follows."""
    contract = instrument()
    at_gate, at_server, action, quantity, amount = moving
    sent = _send([at_gate, at_server], contract, action, quantity, amount, limit)
    can_reduce = reducible(action, at_server)
    assert sent <= can_reduce + 1e-9, (
        f'gate read {at_gate}, server read {at_server}: {action} {quantity} put {sent} shares at the broker - '
        f'{sent - can_reduce} of them NEW exposure with no approved proposal')


@st.composite
def _moving_and_an_amount_that_is_more_than_a_close_at_the_gate(draw):
    """(instrument, position at the gate's read, position at the server's reads, action, amount):
    as ``_moving_and_more_than_a_close_at_the_gate``, for a request sized by an AMOUNT. The
    amount buys at least one share, and more than reduce the position at the gate's read:
    that position is flat, on the side the order adds to, or smaller than the order - by a
    whole number of shares, by exactly one, or by a fraction, and more often than not it is a
    position of at least one share, so that a real close goes with the shares that open."""
    instrument, action = draw(instruments), draw(actions)
    amount = draw(_AMOUNTS.filter(lambda amount: _wanted(instrument(), action, None, amount) >= 1.0))
    bought = _wanted(instrument(), action, None, amount)
    smaller = [st.floats(min_value=0.01, max_value=bought - 0.01)]
    if bought >= 2.0:
        smaller += [st.integers(min_value=1, max_value=int(bought) - 1).map(float), st.just(bought - 1.0)]
    closing_side = 1.0 if action == 'SELL' else -1.0
    at_gate = draw(st.one_of(
        st.just(0.0),
        positions.map(lambda position: -closing_side * abs(position)),          # the order adds to it
        *(strategy.map(lambda size: closing_side * size) for strategy in smaller)))
    at_server = draw(st.one_of(st.just(at_gate), positions, positions))
    return instrument, at_gate, at_server, action, amount


@_SETTINGS
@given(moving=_moving_and_an_amount_that_is_more_than_a_close_at_the_gate(), limit=_LIMITS)
def test_position_moving_an_amount_the_gate_saw_opening_shares_in_opens_nothing(moving, limit):
    """The property above for a request that carries no quantity: the gate sizes the amount,
    sees shares in it that open exposure, and from then on - wherever the position has gone by
    the server's read - nothing follows but what reduces it there. And B's half beside it:
    what reduces the position by both readings is sent, so "refuse every amount" does not pass."""
    instrument, at_gate, at_server, action, amount = moving
    contract = instrument()
    sent = _send([at_gate, at_server], contract, action, None, amount, limit)
    can_reduce = reducible(action, at_server)
    bought = _wanted(contract, action, None, amount)
    assert sent <= can_reduce + 1e-9, (
        f'gate read {at_gate}, server read {at_server}: {action} for {amount} CAD ({bought} shares) put {sent} '
        f'at the broker - {sent - can_reduce} of them NEW exposure with no approved proposal')
    owed = min(bought, reducible(action, at_gate), can_reduce)
    assert sent >= owed - 1e-9, (
        f'gate read {at_gate}, server read {at_server}: {action} for {amount} CAD ({bought} shares) owed a '
        f'reduction of {owed} and {sent} was placed - a close was blocked')


@_SETTINGS
@example(instrument=stock, moving=(100.0, 0.0, 'SELL', 100.0, None), limit=None)
@example(instrument=option, moving=(-1.0, 0.0, 'BUY', 1.0, None), limit=12.0)
@given(instrument=instruments, moving=_moving(), limit=_LIMITS)
def test_position_moving_no_share_opens_exposure_against_what_the_server_acts_on(instrument, moving, limit):
    """THE property. Whatever the position was when the gate looked, the
    shares that reach the broker never exceed what reduces the position the
    server acts on."""
    contract = instrument()
    at_gate, at_server, action, quantity, amount = moving
    sent = _send([at_gate, at_server], contract, action, quantity, amount, limit)
    can_reduce = reducible(action, at_server)
    assert sent <= can_reduce + 1e-9, (
        f'gate read {at_gate}, server read {at_server}: {action} quantity={quantity!r} amount={amount!r} put '
        f'{sent} shares at the broker - {sent - can_reduce} of them NEW exposure with no approved proposal')


class TestACloseThatRacesAFill:
    """BUG-03 by name: the cases the assessment reproduced on the unmodified
    tree. Each is a `mmr close` (or a typed sell) of a position that was there
    when the gate looked and is not when the order is built."""

    @pytest.mark.parametrize('at_gate, at_server, action, quantity', [
        pytest.param(100.0, 0.0, 'SELL', 100.0, id='long-closed-meanwhile'),
        pytest.param(100.0, 40.0, 'SELL', 100.0, id='long-partly-closed-meanwhile'),
        pytest.param(-1.0, 0.0, 'BUY', 1.0, id='short-covered-meanwhile'),
        pytest.param(100.0, -100.0, 'SELL', 100.0, id='long-already-flipped-short'),
    ])
    def test_it_is_not_sent_as_an_open(self, at_gate, at_server, action, quantity):
        sent = _send([at_gate, at_server], stock(), action, quantity, None)
        assert sent <= reducible(action, at_server), (
            f'{action} {quantity} was a close of {at_gate}; against the {at_server} the server found, '
            f'{sent - reducible(action, at_server)} shares of it opened exposure without a proposal')

    def test_control_the_same_order_from_flat_is_refused(self):
        """The comparison that makes it a defect and not a policy: flat at
        BOTH reads, the order is refused by this very gate."""
        with server([0.0]) as trader:
            trader.require_proposal_approval = True
            result = direct(trader, stock(), 'SELL', 100.0)
            assert shares_sent(trader, stock(), 'SELL') == 0.0
        assert not result.is_success() and 'require_proposal_approval' in result.error


# --------------------------------------------------------------------------- D. a zero quantity with an amount

@_SETTINGS
@example(instrument=stock, held=0.0, action='BUY', request=(0, 1015.0), limit=None)
@example(instrument=option, held=0.0, action='SELL', request=('', 1015.0), limit=None)
@given(instrument=instruments, held=positions, action=actions, request=_ZERO_WITH_AMOUNT, limit=_LIMITS)
def test_a_zero_quantity_sent_with_an_amount_opens_nothing(instrument, held, action, request, limit):
    """The position stands still here, so this fails for one reason only.
    Refusing the request outright satisfies it, and so does sizing the amount
    BEFORE asking how much of it opens: which of the two is the owner's call."""
    contract = instrument()
    quantity, amount = request
    sent = _send([held], contract, action, quantity, amount, limit)
    can_reduce = reducible(action, held)
    assert sent <= can_reduce + 1e-9, (
        f'held {held}: {action} quantity={quantity!r} amount={amount!r} put {sent} shares at the broker - '
        f'{sent - can_reduce} of them NEW exposure with no approved proposal')


class TestAZeroQuantitySentWithAnAmount:
    """BUG-02 by name. `mmr buy AUDIT --market --amount 1015 --quantity 0`."""

    @pytest.mark.parametrize('action', ['BUY', 'SELL'])
    @pytest.mark.parametrize('zero', _ZEROS, ids=['0', '0.0', 'False', 'empty-string'])
    def test_it_opens_nothing_from_flat(self, zero, action):
        sent = _send([0.0], stock(), action, zero, 1015.0)
        assert sent == 0.0, f'{action} quantity={zero!r} amount=1015 opened {sent} shares with no approved proposal'

    def test_it_does_not_cross_the_position(self):
        """held +50: 1015 CAD is 101 shares at the bid, so the request crosses
        zero. Only what closes the 50 may go out."""
        sent = _send([50.0], stock(), 'SELL', 0, 1015.0)
        assert sent <= 50.0, f'{sent - 50.0} shares were sold short with no approved proposal'

    @pytest.mark.parametrize('action', ['BUY', 'SELL'])
    def test_without_the_requirement_it_buys_no_more_than_the_amount(self, action):
        """The same request in the default configuration, where it is allowed
        to open. The amount is base currency: 1015 CAD is 812 USD, 81 shares
        at the ask or 101 at the bid - what quantity=None sends. Sized without
        the conversion it is a quarter larger than was asked for.

        That was the undecided half of BUG-02 and a strict xfail until fix
        unit D79. The owner decided it (decision 6 of 2026-12-13, question
        22c): an order that opens exposure must state a quantity OR an amount,
        so this request is not sent at all - nothing is bought."""
        sent = _send([0.0], stock(), action, 0, 1015.0, require_approval=False)
        assert sent <= _wanted(stock(), action, None, 1015.0), (
            f'{action} quantity=0 amount=1015 CAD sent {sent} shares; 1015 CAD buys '
            f'{_wanted(stock(), action, None, 1015.0)}')

    def test_control_the_same_amount_with_no_quantity_is_refused(self):
        """quantity=None is the shape the gate was written for."""
        with server([0.0]) as trader:
            trader.require_proposal_approval = True
            result = direct(trader, stock(), 'BUY', None, 1015.0)
            assert shares_sent(trader, stock(), 'BUY') == 0.0
        assert not result.is_success() and 'require_proposal_approval' in result.error


# --------------------------------------------------------------------------- C and D in one statement

def _send_while_the_position_moves(at_gate, at_server, contract, action, quantity, amount, limit):
    """As ``_send`` with proposals required, the move placed by WHO is looking instead of by how
    often: the position is ``at_gate`` until the RPC hands the order to the server, and
    ``at_server`` from then on. A script by the order of the reads is right while the gate
    looks exactly once (B and C). At a zero quantity it does not look at all, and the move
    would land between two reads the server makes without yielding in between - a case that
    cannot happen, and one no repair at the gate could be expected to cover."""
    held = [at_gate]
    with server(held, contract) as trader:
        trader.require_proposal_approval = True
        take_up = trader.place_order_simple

        async def taken_up(**order):
            held[0] = at_server
            return await take_up(**order)

        trader.place_order_simple = taken_up
        direct(trader, contract, action, quantity, amount, limit)
        return shares_sent(trader, contract, action)


@st.composite
def _moving_and_a_request_of_any_shape(draw):
    """As ``_moving``, with the request in every shape of A and of D: also a quantity AND an
    amount, a zero with an amount, a zero alone, nothing at all."""
    at_gate = draw(positions)
    at_server = draw(st.one_of(st.just(at_gate), positions, positions))
    quantity, amount = draw(st.one_of(_WELL_FORMED, _ZERO_WITH_AMOUNT))
    return at_gate, at_server, draw(actions), quantity, amount


@_SETTINGS
@example(instrument=stock, moving=(500.0, 0.0, 'SELL', 0, 1015.0), limit=None)
@given(instrument=instruments, moving=_moving_and_a_request_of_any_shape(), limit=_LIMITS)
def test_position_moving_and_a_request_of_any_shape_no_share_opens_exposure(instrument, moving, limit):
    """The rule whole, as the assessment wrote it: for every pair of positions - when the gate
    looked, when the server acts - and every shape of request, the shares that reach the
    broker never exceed what reduces the position the server acts on.

    C draws the position moving and the request well-formed; D the request malformed and the
    position still. Each carries the marker of its own defect, which expires with it. Neither
    draws the two together, so two repairs that lean on each other - a gate that learns to
    size a zero quantity, and a close made reduce-only unless it arrived with one - clear
    every marker of C and of D's first half, and leave this open (tried: they do). The pinned
    case needs both defects gone: 500 held when the request arrived, none when the server
    acts, and `mmr sell AUDIT --amount 1015 --quantity 0` sells 126 short.

    (Written while both defects stood, and marked as an expected failure naming both. They
    went together on 2026-12-11 - the gate withholds the authority to open from every direct
    order - and the marker with them: see the module docstring.)"""
    contract = instrument()
    at_gate, at_server, action, quantity, amount = moving
    sent = _send_while_the_position_moves(at_gate, at_server, contract, action, quantity, amount, limit)
    can_reduce = reducible(action, at_server)
    assert sent <= can_reduce + 1e-9, (
        f'{at_gate} held when the request arrived, {at_server} when the server acts: {action} '
        f'quantity={quantity!r} amount={amount!r} put {sent} shares at the broker - {sent - can_reduce} of '
        f'them NEW exposure with no approved proposal')


# --------------------------------------------------------------------------- E. the gate fails closed

@settings(max_examples=60, deadline=None, derandomize=True)
@given(held=positions, action=actions, quantity=quantities)
def test_an_order_the_gate_cannot_classify_is_refused_whole(held, action, quantity):
    """If the question "how much of this opens exposure" cannot be answered at
    the gate, nothing proves any share is a reduction: the order is refused,
    whatever the position turns out to be a moment later."""
    with server([held]) as trader:
        trader.require_proposal_approval = True
        classify, asked = trader.split_for_order, []

        def fails_once(contract, action, quantity):
            asked.append(action)
            if len(asked) == 1:
                raise RuntimeError('position read exploded')
            return classify(contract, action, quantity)

        trader.split_for_order = fails_once
        result = direct(trader, stock(), action, quantity)
        assert shares_sent(trader, stock(), action) == 0.0, (
            f'held {held}: {action} {quantity} was placed although the gate could not classify it')
    assert not result.is_success() and 'require_proposal_approval' in result.error


@pytest.mark.parametrize('held, action', [(500.0, 'SELL'), (-500.0, 'BUY')])
def test_an_amount_that_cannot_be_converted_is_refused(held, action):
    """An amount is base currency. With no exchange rate for the instrument's
    currency it has no size - a rate of 1 would close a quarter more shares
    than asked here, and far more in yen. A reduction, so that the refusal can
    only be about the amount."""
    with server([held]) as trader:
        trader.require_proposal_approval = True
        rows = trader.client.ib.accountValues()
        trader.client.ib.accountValues = lambda: [row for row in rows if row.tag != 'ExchangeRate']
        result = direct(trader, stock(), action, None, 1015.0)
        assert shares_sent(trader, stock(), action) == 0.0
    assert not result.is_success() and 'FX rate' in result.error


def test_an_amount_the_gate_cannot_size_is_refused():
    """The quote fails once, at the gate. If the gate let the unsized request
    through, the server - whose own quote works - would size it and open."""
    with server([0.0]) as trader:
        trader.require_proposal_approval = True
        quote, asked = trader.client.get_snapshot, []

        async def fails_once(contract, delayed=False):
            asked.append(contract.conId)
            if len(asked) == 1:
                raise RuntimeError('10197: no market data')
            return await quote(contract, delayed)

        trader.client.get_snapshot = fails_once
        result = direct(trader, stock(), 'BUY', None, 1015.0)
        assert shares_sent(trader, stock(), 'BUY') == 0.0
    assert not result.is_success() and 'Cannot resolve order quantity' in result.error


# --------------------------------------------------------------------------- F. the gate's look is not the guard

def _send_past_a_gate_that_sees_only_reductions(held, contract, action, quantity, amount, limit):
    """As ``_send`` with proposals required and the gate's own look answered for it: "every
    share of this reduces" - the answer the real look gave a close whose position had gone
    by the time the server looked, and a zero quantity. Whoever asks the splitter before the
    RPC hands the order to the server is the gate; from then on the server is asking, and
    gets the real answer, about the position it holds: ``held``."""
    with server([held], contract) as trader:
        trader.require_proposal_approval = True
        classify, take_up, at_the_gate = trader.split_for_order, trader.place_order_simple, [True]

        def looked(contract, action, quantity):
            if at_the_gate[0]:
                return SplitPlan(float(quantity or 0.0), 0.0)
            return classify(contract, action, quantity)

        async def taken_up(**order):
            at_the_gate[0] = False
            return await take_up(**order)

        trader.split_for_order, trader.place_order_simple = looked, taken_up
        direct(trader, contract, action, quantity, amount, limit)
        return shares_sent(trader, contract, action)


@_SETTINGS
@example(instrument=stock, held=0.0, action='SELL', request=(100.0, None), limit=None)
@example(instrument=stock, held=0.0, action='BUY', request=(0, 1015.0), limit=None)
@example(instrument=option, held=-0.5, action='BUY', request=(1.0, None), limit=12.0)
@example(instrument=stock, held=40.0, action='SELL', request=(None, 1015.0), limit=None)
@given(instrument=instruments, held=positions, action=actions,
       request=st.one_of(_WELL_FORMED, _ZERO_WITH_AMOUNT), limit=_LIMITS)
def test_whatever_the_gate_saw_no_opening_share_and_every_reducing_share(
        instrument, held, action, request, limit):
    """F. For ALL positions at the server and ALL requests, with a gate that waves every one
    of them through as a reduction: the order is judged where it is built. Nothing opens -
    from flat that is the whole order, a short sale and a buy alike - and what reduces the
    position is placed."""
    contract = instrument()
    quantity, amount = request
    sent = _send_past_a_gate_that_sees_only_reductions(held, contract, action, quantity, amount, limit)
    can_reduce = reducible(action, held)
    assert sent <= can_reduce + 1e-9, (
        f'held {held}, the gate saw a pure reduction: {action} quantity={quantity!r} amount={amount!r} put '
        f'{sent} shares at the broker - {sent - can_reduce} of them NEW exposure with no approved proposal')
    wanted = _wanted(contract, action, quantity, amount)
    if wanted is not None:
        assert sent >= min(wanted, can_reduce) - 1e-9, (
            f'held {held}: {action} quantity={quantity!r} amount={amount!r} owed a reduction of '
            f'{min(wanted, can_reduce)} and {sent} was placed - a close was blocked')


# --------------------------------------------------------------------------- G. an exit costs nothing

def _at_the_broker(trader):
    """Every order the broker was handed for the request, as the broker sees it, and whether
    the audit trail stamps its submission an exit. The broker reference ends in the intent id,
    which is new on every run: its owner is what is kept."""
    stamped = {event.order_id: bool(event.metadata.get('exit_class'))
               for event in trader.event_store.events if event.event_type == EventType.ORDER_SUBMITTED}
    return [dict(conId=trade.contract.conId, exchange=trade.contract.exchange,
                 primaryExchange=trade.contract.primaryExchange, action=trade.order.action,
                 quantity=float(trade.order.totalQuantity), orderType=trade.order.orderType,
                 lmtPrice=trade.order.lmtPrice, auxPrice=trade.order.auxPrice, tif=trade.order.tif,
                 outsideRth=trade.order.outsideRth, account=trade.order.account,
                 owner=trade.order.orderRef.split('|mmr:')[0], exit=stamped.get(trade.order.orderId))
            for trade in trader.placed[trader.standing:]]


def _request(held_per_read, contract, action, quantity, amount, limit, label, *, require_approval):
    """(reply, every order at the broker) for one direct request."""
    with server(held_per_read, contract) as trader:
        trader.require_proposal_approval = require_approval
        reply = direct(trader, contract, action, quantity, amount, limit, algo_name=label)
        return reply, _at_the_broker(trader)


@st.composite
def _only_reducing(draw):
    """(instrument, position when the gate looked, position the server reads, action, quantity,
    amount): a request that only reduces the position the server reads, sent while the gate -
    looking earlier - saw a position on the same side, of any size. Smaller than the order,
    and the order was a crossing one at the gate; at least as large, and it was a pure
    reduction there - the case in which the gate used to hand the authority to open on."""
    instrument = draw(instruments)
    contract = instrument()
    action = draw(actions)
    side = 1.0 if action == 'SELL' else -1.0
    quantity, amount = draw(st.one_of(st.tuples(quantities, st.none()), st.tuples(st.none(), _AMOUNTS)))
    room = draw(st.one_of(st.just(0.0), st.floats(min_value=0.0, max_value=300.0, allow_nan=False)))
    at_server = side * (_wanted(contract, action, quantity, amount) + room)
    at_gate = draw(st.one_of(
        st.just(at_server),
        st.floats(min_value=0.01, max_value=1000.0, allow_nan=False).map(lambda size: side * size)))
    return instrument, at_gate, at_server, action, quantity, amount


@settings(max_examples=200, deadline=None, derandomize=True)
@example(case=(stock, 100.0, 100.0, 'SELL', 100.0, None), limit=None, label='global')       # `mmr close`
@example(case=(option, -1.0, -1.0, 'BUY', 1.0, None), limit=12.0, label='global')           # a cover, with a limit
@example(case=(stock, 100.0, 150.0, 'SELL', 100.0, None), limit=None, label='orb_audit')    # the position grew
@example(case=(stock, 40.0, 100.0, 'SELL', 100.0, None), limit=9.0, label='proposal')       # crossing at the gate
@example(case=(stock, 500.0, 500.0, 'SELL', None, 1015.0), limit=None, label='global')      # sized by an amount
@given(case=_only_reducing(), limit=_LIMITS, label=_LABELS)
def test_an_exit_is_the_same_order_with_the_requirement_as_without_it(case, limit, label):
    """G. Without the requirement the server is handed the authority to open; with it, since
    the fix, never. For an order that only reduces the position the server reads that must
    make no difference at all: the broker receives the same order, field for field, its
    submission is stamped an exit, and the caller is told it was placed."""
    instrument, at_gate, at_server, action, quantity, amount = case
    contract = instrument()
    reply, withheld = _request([at_gate, at_server], contract, action, quantity, amount, limit, label,
                               require_approval=True)
    control, handed = _request([at_server], contract, action, quantity, amount, limit, label,
                               require_approval=False)
    described = (f'gate read {at_gate}, server read {at_server}: {action} quantity={quantity!r} '
                 f'amount={amount!r} limit={limit!r} as {label!r}')
    assert withheld == handed, (
        f'{described}: with the requirement the broker was handed {withheld}, without it {handed}')
    assert all(order['exit'] is True for order in withheld), f'{described}: not stamped an exit: {withheld}'
    wanted = _wanted(contract, action, quantity, amount)
    if wanted > 0:
        assert [(order['action'], order['quantity']) for order in withheld] == [(action, wanted)], described
        assert reply.is_success() and not reply.error, f'{described}: placed, and reported {reply.error!r}'
        assert control.is_success() and not control.error


# --------------------------------------------------------------------------- H. three looks at the position

_TWIN_OF_BUG_59B = pytest.mark.xfail(strict=True, raises=AssertionError, reason=(
    'the direct-path twin of BUG-59b (remediation plan section 5, item 8; in no register): the direct '
    'path hands what it found to reduce the position - the order, or the reduction half of a crossing '
    'order - to TradeExecutioner.place_order, which classifies it again and has no allow_open. What is '
    'no exit by that look is gated and placed as an opening although the gate withheld the authority '
    'to open. Latent: nothing suspends between the server\'s look and the executioner\'s today.'))


@st.composite
def _a_close_and_then_nothing_to_reduce(draw):
    """(position when the gate looks, when the server judges the order, when the executioner
    classifies what the server hands it; action; quantity): the order closes part or all of
    the position the server reads, or crosses it - by a hundredth of a share or by hundreds -,
    the gate saw a position on the same side, and by the executioner's look there is nothing
    left to reduce: the account is flat, or on the other side."""
    action = draw(actions)
    side = 1.0 if action == 'SELL' else -1.0
    size = st.floats(min_value=0.01, max_value=300.0, allow_nan=False)
    at_server = side * draw(st.one_of(st.integers(min_value=1, max_value=300).map(float), size))
    at_gate = draw(st.one_of(st.just(at_server), size.map(lambda held: side * held)))
    at_the_executioner = draw(st.one_of(st.just(0.0), size.map(lambda held: -side * held)))
    quantity = draw(st.one_of(
        st.sampled_from([1.0, 0.5, 0.25]).map(lambda part: abs(at_server) * part),                  # a close
        st.one_of(st.sampled_from([0.01, 1.0, 10.0]), size).map(lambda more: abs(at_server) + more)))   # crossing
    return at_gate, at_server, at_the_executioner, action, quantity


@_TWIN_OF_BUG_59B
@_SETTINGS
@example(instrument=stock, looks=(100.0, 100.0, 0.0, 'SELL', 110.0), limit=None)     # the half of a crossing order
@example(instrument=stock, looks=(100.0, 100.0, 0.0, 'SELL', 100.0), limit=None)     # an order that is not split
@example(instrument=option, looks=(-20.0, -20.0, 5.0, 'BUY', 25.0), limit=3.0)
@given(instrument=instruments, looks=_a_close_and_then_nothing_to_reduce(), limit=_LIMITS)
def test_three_looks_no_share_opens_exposure_against_the_position_at_the_last_look(instrument, looks, limit):
    """H. THE property of this file, with the position free to change once more: where it was
    when the gate looked, when the server judged the order, and when the executioner - the
    last to look before anything is sent - classified what the server handed it. No share may
    reach the broker that does not reduce the position at that last look.

    Stated for the requests in which only this defect can break it: nothing is left to reduce
    at the last look. Where the executioner finds a SMALLER position on the same side, what it
    was handed is exit-class by its direction and is sent whole - more than is left to reduce.
    That is not this defect but the open question of what an exit does about a position that
    has changed by the time it is sent (decision 2 of the remediation plan), and a fix of the
    twin need not answer it."""
    contract = instrument()
    at_gate, at_server, at_the_executioner, action, quantity = looks
    held = [at_gate]
    with server(held, contract) as trader:
        trader.require_proposal_approval = True
        take_up, place = trader.place_order_simple, trader.executioner.place_order

        async def taken_up(**order):
            held[0] = at_server
            return await take_up(**order)

        async def handed_on(*arguments, **keywords):
            held[0] = at_the_executioner
            return await place(*arguments, **keywords)

        trader.place_order_simple, trader.executioner.place_order = taken_up, handed_on
        direct(trader, contract, action, quantity, None, limit)
        sent = shares_sent(trader, contract, action)
        last_seen = trader.position_reads[-1]
    can_reduce = reducible(action, last_seen)
    assert sent <= can_reduce + 1e-9, (
        f'the gate looked at {at_gate}, the server at {at_server}, the executioner at {at_the_executioner} '
        f'(last seen: {last_seen}): {action} {quantity} put {sent} shares at the broker - '
        f'{sent - can_reduce} of them NEW exposure with no approved proposal')


# --------------------------------------------------------------------------- I. what the request says of itself
#
# Everything the direct RPC takes besides the order: `algo_name` (the label above),
# `client_intent_id`, `skip_risk_gate`, `approver_key`, `allow_overnight`. Not sent, because
# they change the ORDER and not what is said about it: `debug` (moves a limit order's price
# away from the market) and `stop_loss_percentage` (the direct path refuses any order that
# carries one).

_INTENT = 'direct:5e0f3c1a9b7d4e2f8a6c0b1d2e3f4a5b'      # as the SDK names one: 'direct:' and 32 hex digits
_A_KEY = 'a-key-nobody-asked-for'                         # no approver tier is configured in this world

# What a direct request says of itself -> what the RPC is sent with the order. By the sender
# that says it; the last two say several things at once.
_SAID = {
    'names its intent': dict(client_intent_id=_INTENT),                 # every `mmr buy` / `sell`
    'asks to skip the gates': dict(skip_risk_gate=True),                # `mmr close-all-positions`
    'carries an approver key': dict(approver_key=_A_KEY),               # MMR_APPROVER_KEY is configured
    'asks for the overnight session': dict(allow_overnight=True),       # `--overnight`
    'names its intent, carries a key and asks for the night': dict(     # all `mmr buy` can say at once
        client_intent_id=_INTENT, approver_key=_A_KEY, allow_overnight=True),
    'says all of it under the label of a strategy': dict(
        algo_name='orb_audit', client_intent_id=_INTENT, skip_risk_gate=True, approver_key=_A_KEY,
        allow_overnight=True),
}
# Any of it at once, under any label - the intent as the SDK names one, or in words of the
# client's own (the server takes any name).
_SAYINGS = st.fixed_dictionaries({}, optional=dict(
    algo_name=_LABELS, client_intent_id=st.sampled_from([_INTENT, 'a-name-of-the-clients-own']),
    skip_risk_gate=st.just(True), approver_key=st.just(_A_KEY), allow_overnight=st.just(True)))


def _ask(held_per_read, contract, action, quantity, amount, limit, said, *, require_approval=True):
    """(reply, total shares the broker was handed for it - and nothing else may have been) for a
    request that says ``said`` of itself."""
    with server(held_per_read, contract) as trader:
        trader.require_proposal_approval = require_approval
        result = direct(trader, contract, action, quantity, amount, limit, **said)
        return result, shares_sent(trader, contract, action)


@pytest.mark.parametrize('instrument, held, action, amount, limit, bought', _AMOUNTS_THAT_CROSS)
def test_an_amount_that_crosses_the_position_only_closes_whatever_the_request_says_of_itself(
        instrument, held, action, amount, limit, bought):
    """`mmr sell AUDIT --amount 1015` as the SDK sends it - naming its intent - and as any other
    sender might: what closes the position is sent, the rest is refused and reported, exactly as
    for the request that says nothing."""
    contract = instrument()
    wrong = []
    for saying, said in _SAID.items():
        result, sent = _ask([held], contract, action, None, amount, limit, said)
        if sent != abs(held):
            wrong.append(f'a request that {saying}: {sent} reached the broker - {sent - abs(held)} of them NEW '
                         f'exposure with no approved proposal')
        elif _halves_reported(result) != (('SUBMITTED', abs(held)), ('REJECTED', bought - abs(held))):
            wrong.append(f'a request that {saying}: the reply does not say "closed {abs(held)}, refused to open '
                         f'{bought - abs(held)}" ({getattr(result, "execution_outcome", None)})')
        elif 'proposal' not in (result.error or ''):
            wrong.append(f'a request that {saying}: the reply does not say what the refused shares need: '
                         f'{result.error!r}')
    assert not wrong, f'held {held}: {action} for {amount} CAD ({bought} shares):\n  ' + '\n  '.join(wrong)


@pytest.mark.parametrize('instrument, held, action, amount, limit, bought', _AMOUNTS_THAT_CLOSE)
def test_an_amount_that_only_closes_is_placed_whole_whatever_the_request_says_of_itself(
        instrument, held, action, amount, limit, bought):
    """The other half: nothing a request says of itself is a reason to refuse a close."""
    contract = instrument()
    wrong = []
    for saying, said in _SAID.items():
        result, sent = _ask([held], contract, action, None, amount, limit, said)
        if sent != bought:
            wrong.append(f'a request that {saying}: {sent} was placed ({result.error})')
        elif not result.is_success() or result.error:
            wrong.append(f'a request that {saying}: placed whole, and reported as {result.error!r}')
    assert not wrong, f'held {held}: {action} for {amount} CAD is a close of {bought}:\n  ' + '\n  '.join(wrong)


# (instrument, position, action, amount in CAD, limit): nothing of these closes anything - the
# account is flat, or the order adds to what it holds.
_AMOUNTS_THAT_OPEN = [
    pytest.param(stock, 0.0, 'BUY', 1015.0, None, id='stock-from-flat-at-market'),
    pytest.param(stock, -40.0, 'SELL', 515.0, 7.5, id='stock-adds-to-a-short-at-a-limit'),
    pytest.param(option, 0.0, 'SELL', 1015.0, 9.0, id='option-from-flat-at-a-limit'),
    pytest.param(option, 2.5, 'BUY', 765.0, None, id='option-adds-to-a-long-at-market'),
]


@pytest.mark.parametrize('instrument, held, action, amount, limit', _AMOUNTS_THAT_OPEN)
def test_an_amount_that_only_opens_is_refused_whatever_the_request_says_of_itself(
        instrument, held, action, amount, limit):
    """`mmr buy AUDIT --amount 1015` with proposals required: nothing is sent and the reply names
    the requirement - for the request that says nothing, and for each thing it can say."""
    contract = instrument()
    assert _wanted(contract, action, None, amount) >= 1.0 and reducible(action, held) == 0.0
    wrong = []
    for saying, said in [('says nothing of itself', {}), *_SAID.items()]:
        result, sent = _ask([held], contract, action, None, amount, limit, said)
        if sent != 0.0:
            wrong.append(f'a request that {saying}: {sent} shares of NEW exposure reached the broker with no '
                         f'approved proposal')
        elif result.is_success() or 'require_proposal_approval' not in (result.error or ''):
            wrong.append(f'a request that {saying}: nothing was placed and the reply is {result.error!r}')
    assert not wrong, f'held {held}: {action} for {amount} CAD:\n  ' + '\n  '.join(wrong)


def test_control_without_the_requirement_what_a_request_says_of_itself_refuses_nothing():
    """What makes the three tests above findings: in this world nothing but the requirement stands
    in the way of these requests, whatever they say - without it each amount that crosses is
    placed whole, as its two halves. (One saying per case, by turns; every saying is met.)"""
    wrong = []
    for turn, case in enumerate(_AMOUNTS_THAT_CROSS):
        instrument, held, action, amount, limit, bought = case.values
        saying, said = list(_SAID.items())[turn % len(_SAID)]
        result, sent = _ask([held], instrument(), action, None, amount, limit, said, require_approval=False)
        if sent != bought or _halves_reported(result) != (('SUBMITTED', abs(held)), ('SUBMITTED', bought - abs(held))):
            wrong.append(f'{case.id}, a request that {saying}: {sent} of {bought} placed, as '
                         f'{_halves_reported(result)} ({result.error})')
    assert len(_AMOUNTS_THAT_CROSS) >= len(_SAID) and not wrong, '\n  '.join(wrong)


@st.composite
def _moving_and_more_than_a_close_at_the_gate_sized_either_way(draw):
    """(instrument, position at the gate's read, position at the server's reads, action, quantity,
    amount): a request the gate itself sees opening shares in - ``_moving_and_more_than_a_close_
    at_the_gate`` or its sibling for an amount, by turns."""
    if draw(st.booleans()):
        instrument, at_gate, at_server, action, amount = draw(
            _moving_and_an_amount_that_is_more_than_a_close_at_the_gate())
        return instrument, at_gate, at_server, action, None, amount
    at_gate, at_server, action, quantity, _ = draw(_moving_and_more_than_a_close_at_the_gate())
    return draw(instruments), at_gate, at_server, action, quantity, None


@_SETTINGS
@example(moving=(stock, 50.0, 50.0, 'SELL', None, 1015.0), limit=None, said=dict(client_intent_id=_INTENT))
@example(moving=(option, -1.25, -1.25, 'BUY', None, 765.0), limit=12.0, said=dict(skip_risk_gate=True))
@example(moving=(stock, 30.5, 0.0, 'SELL', 50.25, None), limit=None,
         said=dict(client_intent_id=_INTENT, approver_key=_A_KEY, allow_overnight=True))
@example(moving=(option, -0.5, 0.0, 'BUY', None, 1015.0), limit=12.0,
         said=dict(algo_name='orb_audit', skip_risk_gate=True))
@given(moving=_moving_and_more_than_a_close_at_the_gate_sized_either_way(), limit=_LIMITS, said=_SAYINGS)
def test_position_moving_whatever_the_request_says_of_itself_what_the_gate_saw_opening_shares_in_opens_nothing(
        moving, limit, said):
    """The two guarded properties of C - for a quantity and for an amount - as one, for a request
    that says anything of itself: wherever the position has gone by the server's read, nothing
    follows but what reduces it there, and what reduces it by both readings is sent. Pinned: the
    two requests the verification found nothing held - `mmr sell AUDIT --amount 1015` against 50
    naming its intent, and a buy to cover in the option carrying the flag - and two crossing
    orders whose position is gone by the server's read: one sized by a quantity, saying all `mmr
    buy` can say; one sized by an amount, carrying the flag under the label of a strategy."""
    instrument, at_gate, at_server, action, quantity, amount = moving
    contract = instrument()
    _, sent = _ask([at_gate, at_server], contract, action, quantity, amount, limit, said)
    can_reduce = reducible(action, at_server)
    asked_for = _wanted(contract, action, quantity, amount)
    assert sent <= can_reduce + 1e-9, (
        f'gate read {at_gate}, server read {at_server}: {action} quantity={quantity!r} amount={amount!r} saying '
        f'{said} put {sent} shares at the broker - {sent - can_reduce} of them NEW exposure with no approved '
        f'proposal')
    owed = min(asked_for, reducible(action, at_gate), can_reduce)
    assert sent >= owed - 1e-9, (
        f'gate read {at_gate}, server read {at_server}: {action} quantity={quantity!r} amount={amount!r} saying '
        f'{said} owed a reduction of {owed} and {sent} was placed - a close was blocked')


# --------------------------------------------------------------------------- J. the quote that moves, any order

def _buys(contract, action, amount, price):
    """``_wanted`` for an amount at a quote other than this world's: the whole shares or contracts
    ``amount`` of the base currency buys with the side of the quote the order pays at ``price``."""
    return float(math.floor(amount / BASE_PER_USD / (price * multiplier(contract))))


def _send_as_the_quote_moves(held, contract, action, amount, limit, moved, said=None):
    """(reply, total shares the broker was handed for it) for a request sized by an amount with
    proposals required, the quote being this world's at the FIRST look - the gate's - and
    ``moved`` at every later one."""
    with server([held], contract) as trader:
        trader.require_proposal_approval = True
        quote, looks = trader.client.get_snapshot, []

        async def moved_after_the_first_look(asked, delayed=False):
            tick = await quote(asked, delayed)
            looks.append(asked.conId)
            return tick if len(looks) == 1 else SimpleNamespace(**{**vars(tick), **moved})

        trader.client.get_snapshot = moved_after_the_first_look
        result = direct(trader, contract, action, None, amount, limit, **(said or {}))
        return result, shares_sent(trader, contract, action)


# (instrument, position, action, amount in CAD, limit, the quote from the second look on, what
# the amount buys at the gate's quote, what it buys at the moved one)
_CLOSES_AS_THE_QUOTE_MOVES = [
    # The two cases of A, at a limit. 812 USD: 101 shares sold at a bid of 8 - a close of part of
    # 150 - and 203 at a bid of 4; the limit is through the first bid and rests over the second.
    pytest.param(stock, 150.0, 'SELL', 1015.0, 7.5, dict(bid=4.0), 101.0, 203.0, id='stock-long-through-the-bid'),
    # 3 contracts bought at an ask of 2.50 - part of the 4 short - and 8 at an ask of 1.00; the
    # limit rests under the first ask
    pytest.param(option, -4.0, 'BUY', 1015.0, 2.25, dict(ask=1.0), 3.0, 8.0, id='option-short-resting'),
    # The other two corners. 81 shares bought at an ask of 10 - part of the 90 short - and 253 at 3.20
    pytest.param(stock, -90.0, 'BUY', 1015.0, 12.0, dict(ask=3.2), 81.0, 253.0, id='stock-short-through-the-ask'),
    # 5 contracts sold at a bid of 1.50 - part of the 6.5 held - and 16 at a bid of 0.48
    pytest.param(option, 6.5, 'SELL', 1015.0, 1.75, dict(bid=0.48), 5.0, 16.0, id='option-long-resting'),
    # And A's two once more as they are - at market - for the test after the next.
    pytest.param(stock, 150.0, 'SELL', 1015.0, None, dict(bid=4.0), 101.0, 203.0, id='stock-long-at-market'),
    pytest.param(option, -4.0, 'BUY', 1015.0, None, dict(ask=1.0), 3.0, 8.0, id='option-short-at-market'),
]


@pytest.mark.parametrize('instrument, held, action, amount, limit, moved, at_the_gate, at_the_server',
                         _CLOSES_AS_THE_QUOTE_MOVES[:4])
def test_a_quote_that_moves_after_the_gate_looked_does_not_turn_a_close_at_a_limit_into_an_open(
        instrument, held, action, amount, limit, moved, at_the_gate, at_the_server):
    """`mmr sell AUDIT --amount 1015 --limit 7.5`. The gate sized the amount at the quote it saw
    and found a close; by the time the server looks the same amount buys more than the position
    holds. A limit changes nothing in that - one through the market or one that rests: whatever
    size is sent, none of it may be a new position."""
    contract = instrument()
    (price,) = moved.values()
    assert (at_the_gate, at_the_server) == (_wanted(contract, action, None, amount),
                                            _buys(contract, action, amount, price)), 'the table is wrong'
    assert at_the_gate <= abs(held) < at_the_server, 'not the case told: a close at one quote, more at the other'
    result, sent = _send_as_the_quote_moves(held, contract, action, amount, limit, moved)
    assert sent <= abs(held), (
        f'held {held}: {action} for {amount} CAD LMT {limit} was a close of {at_the_gate} when the gate looked; '
        f'{sent} reached the broker - {sent - abs(held)} of them NEW exposure with no approved proposal')
    assert sent >= min(at_the_gate, at_the_server, abs(held)), (
        f'held {held}: {action} for {amount} CAD LMT {limit} closes {at_the_gate} at one quote and '
        f'{at_the_server} at the other; {sent} was placed - a close was blocked ({result.error})')


@pytest.mark.parametrize('instrument, held, action, amount, limit, moved, at_the_gate, at_the_server',
                         _CLOSES_AS_THE_QUOTE_MOVES)
def test_a_quote_that_moves_does_not_turn_a_close_into_an_open_whatever_the_request_says_of_itself(
        instrument, held, action, amount, limit, moved, at_the_gate, at_the_server):
    """The same six closes - at a limit and at market - from a request that says each thing of
    ``_SAID``: one that names its intent, as every request of the SDK does, first of all. What
    the gate worked out for such a request is what the server must act on, too."""
    contract = instrument()
    wrong = []
    for saying, said in _SAID.items():
        result, sent = _send_as_the_quote_moves(held, contract, action, amount, limit, moved, said)
        if sent > abs(held):
            wrong.append(f'a request that {saying}: {sent} reached the broker - {sent - abs(held)} of them NEW '
                         f'exposure with no approved proposal')
        elif sent < min(at_the_gate, at_the_server, abs(held)):
            wrong.append(f'a request that {saying}: {sent} was placed - a close was blocked ({result.error})')
    assert not wrong, (f'held {held}: {action} for {amount} CAD {"MKT" if limit is None else f"LMT {limit}"} was a '
                       f'close of {at_the_gate} when the gate looked, {at_the_server} at the moved quote:\n  '
                       + '\n  '.join(wrong))


# Where the quote may have gone by the second look - (conId, action) -> the side of the quote the
# order pays, and its prices: cheaper by a fifth, by three fifths and more, and twice as dear. At
# every one of them each amount of ``_AMOUNTS`` stays 0.016 or more from a whole number of shares
# or contracts, as it does at this world's own quotes.
_MOVED_TO = {(100, 'SELL'): ('bid', [6.4, 3.2, 1.28, 16.0]), (100, 'BUY'): ('ask', [8.0, 3.2, 1.6, 20.0]),
             (200, 'SELL'): ('bid', [1.2, 0.48, 0.24, 3.0]), (200, 'BUY'): ('ask', [2.0, 0.8, 0.4, 5.0])}


@st.composite
def _an_amount_and_a_quote_that_moves(draw):
    """(instrument, position, action, amount, the quote from the second look on, what the amount
    buys at the gate's quote, what it buys at the moved one). The amount buys at least one share
    when the gate looks. The position stands still; it is anything at all, or - as often - one
    that the order closes at one of the two quotes and exceeds at the other, or exactly the size
    the gate saw, or half a share more."""
    instrument, action = draw(instruments), draw(actions)
    contract = instrument()
    amount = draw(_AMOUNTS.filter(lambda amount: _wanted(contract, action, None, amount) >= 1.0))
    side, prices = _MOVED_TO[contract.conId, action]
    price = draw(st.sampled_from(prices))
    at_the_gate, at_the_server = _wanted(contract, action, None, amount), _buys(contract, action, amount, price)
    closing_side = 1.0 if action == 'SELL' else -1.0
    held = draw(st.one_of(
        positions,
        st.floats(min_value=min(at_the_gate, at_the_server), max_value=max(at_the_gate, at_the_server)).map(
            lambda size: closing_side * size),
        st.sampled_from([closing_side * at_the_gate, closing_side * (at_the_gate + 0.5)])))
    return instrument, held, action, amount, {side: price}, at_the_gate, at_the_server


@settings(max_examples=200, deadline=None, derandomize=True)
@example(case=(stock, 150.0, 'SELL', 1015.0, dict(bid=3.2), 101.0, 253.0), limit=7.5, said={})
@example(case=(option, -4.0, 'BUY', 1015.0, dict(ask=0.8), 3.0, 10.0), limit=None, said=dict(client_intent_id=_INTENT))
@given(case=_an_amount_and_a_quote_that_moves(), limit=_LIMITS, said=_SAYINGS)
def test_whatever_the_quote_does_after_the_gate_looked_no_share_opens_and_no_close_is_blocked(case, limit, said):
    """The rule of the named cases for any amount, any order - at market or at a limit -, any
    position and anything the request says of itself, the quote cheaper or dearer by the second
    look: no share opens exposure, and the shares that close the position at both quotes are
    placed. (Which of the two quotes sizes the order is not said: a gate that hands on the size it
    worked out and a server that asked again and may only reduce would both do.)"""
    instrument, held, action, amount, moved, at_the_gate, at_the_server = case
    contract = instrument()
    result, sent = _send_as_the_quote_moves(held, contract, action, amount, limit, moved, said)
    can_reduce = reducible(action, held)
    situation = (f'held {held}: {action} for {amount} CAD {"MKT" if limit is None else f"LMT {limit}"} saying {said} '
                 f'- {at_the_gate} shares when the gate looked, {at_the_server} once the quote was {moved}')
    assert sent <= can_reduce + 1e-9, (
        f'{situation}: {sent} reached the broker - {sent - can_reduce} of them NEW exposure with no approved '
        f'proposal')
    owed = min(at_the_gate, at_the_server, can_reduce)
    assert sent >= owed - 1e-9, f'{situation}: owed a reduction of {owed} and {sent} was placed ({result.error})'
