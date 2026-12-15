"""Fix unit C13 (BUG-180, BUG-184) changes no exit: what reaches the broker,
and how every refusal of an exit is filed.

C13 changes how a refusal is FILED - final for its request id, or "may be
asked again" - and the same rule decides whether a deferred exit may be asked
again under its id (filed final by mistake, the executor's one close request
replays its refusal for ever: the defect of 2026-11-14). It states a class
for two refusals of OPENINGS whose sentence holds the caller's text (after
hours: the contract's symbol; a turnover cap: the owner's name), labels the
opening part of a position-crossing order from what was reserved for it, and
guards the call for that opening part.

So this file sends exits through the real stack in exactly the states those
changes touch - after hours, under a turnover cap that is spent, for a
contract or an owner called UNKNOWN / DEFERRED, behind another owner's
working order (DEFERRED:), behind an order whose size cannot be read
(UNKNOWN:), and as the closing part of an order whose opening part is
refused or raises - and states, for each: every order that reaches the
broker, the verdict, the journal's status for the request, the number of
orders reserved under it, and what the same request does when it is asked
again under the same id.

The exits: a plain close, a partial close, the same through the RPC handler,
the direct door's close, a protective stop, a strategy's emergency close and
the closing part of a position-crossing order on both paths.

It asserts nothing about the new fields and imports nothing the unit added,
so that it runs UNCHANGED on the tree before the unit. It passed there (a
scratch worktree of the unit's base) and passes here, cell for cell: that is
the comparison.

The real Trader, chokepoint, coordinator and journals run throughout
(``in_memory_journal_world``); only the broker is a fake.
"""
import pytest
from ib_async import Position, Stock

from in_memory_journal_world import desk
from trader.trading.executioner import WorkingOrdersUnreadableError
from trader.trading.risk_gate import RiskGate, RiskLimits

AFTER_HOURS = ('an opening limit order placed now would trade at once in the US overnight session; '
               'say so with --overnight')
INTENT = 'the-exit'

# name -> (how it is asked, the orders it puts at the broker)
EXITS = {
    'a plain close': (lambda d, c, o: d.expressive('SELL', 100, INTENT, contract=c, owner=o), [('SELL', 100.0)]),
    'a partial close': (lambda d, c, o: d.expressive('SELL', 40, INTENT, contract=c, owner=o), [('SELL', 40.0)]),
    'a close through the RPC handler': (
        lambda d, c, o: d.rpc_expressive('SELL', 100, INTENT, contract=c, owner=o), [('SELL', 100.0)]),
    "the direct door's close": (lambda d, c, o: d.simple('SELL', 100, INTENT, contract=c, owner=o),
                                [('SELL', 100.0)]),
    'a protective stop': (
        lambda d, c, o: d.standalone('SELL', 100, 'STP', INTENT, contract=c, owner=o, aux_price=8.0),
        [('SELL', 100.0)]),
    "a strategy's emergency close": (lambda d, c, o: d.emergency_close(100, 100, o, INTENT), [('SELL', 100.0)]),
}
# The closing part of an order through zero: SELL 150 against 100 held.
CROSSING = {
    'the closing part of a crossing order (approve path)':
        lambda d, c, o: d.expressive('SELL', 150, INTENT, contract=c, owner=o),
    'the closing part of a crossing order (direct path)':
        lambda d, c, o: d.simple('SELL', 150, INTENT, contract=c, owner=o),
}


def _named(symbol):
    return Stock(symbol, 'SMART', 'USD', conId=100)


def _filed(d, intent=INTENT):
    row = d.server.server_order_journal().get(intent)
    return row['status'], len(row['orders'])


def _after_hours(d, monkeypatch):
    monkeypatch.setattr(d.server, '_overnight_open_refusal', lambda *args, **kwargs: AFTER_HOURS)


def _cap_spent(d, monkeypatch):
    d.server.risk_gate = RiskGate(RiskLimits(max_daily_open_notional_per_strategy=1.0), d.server.event_store)


def _book_unreadable_for_an_opening_part(d, monkeypatch):
    real = d.server.aggregate_position_value

    def aggregate(*args, **kwargs):
        if kwargs.get('opening_part'):
            raise WorkingOrdersUnreadableError('UNKNOWN: working orders unreadable: the quantity of a working '
                                               'order on this side cannot be read (order id 0, permId 9001)')
        return real(*args, **kwargs)

    monkeypatch.setattr(d.server, 'aggregate_position_value', aggregate)


def _a_gate_input_raises_for_an_opening(d, monkeypatch):
    async def margin_checks(contract, order):
        raise RuntimeError('probe: a gate input raised')

    monkeypatch.setattr(d.server, 'margin_checks', margin_checks)


# The states in which an opening is refused, or its part of a crossing order
# is: an exit is asked in each of them.
STATES = {
    'after hours': _after_hours,
    'a turnover cap that is spent': _cap_spent,
    'the working orders cannot be read for an opening part': _book_unreadable_for_an_opening_part,
    'a gate input raises for an opening': _a_gate_input_raises_for_an_opening,
}
NAMES = [('AUDIT', 'orb_wds'), ('UNKNOWN', 'orb_wds'), ('DEFERRED', 'orb_wds'), ('AUDIT', 'UNKNOWN'),
         ('AUDIT', 'DEFERRED')]


# ---------------------------------------------------------------------------
# An exit goes out, in every state in which an opening does not
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('symbol, owner', NAMES)
@pytest.mark.parametrize('state', list(STATES))
@pytest.mark.parametrize('exit_', list(EXITS))
async def test_an_exit_is_placed_in_full_in_every_state_that_refuses_an_opening(
        monkeypatch, exit_, state, symbol, owner):
    ask, at_the_broker = EXITS[exit_]
    with desk({100: 100}) as d:
        STATES[state](d, monkeypatch)

        result = await ask(d, _named(symbol), owner)

        assert result.is_success(), result.error
        assert d.sent() == at_the_broker and d.cancels == []
        assert _filed(d) == ('SUBMITTED', 1)


@pytest.mark.asyncio
@pytest.mark.parametrize('symbol, owner', NAMES)
@pytest.mark.parametrize('state', list(STATES))
@pytest.mark.parametrize('exit_', list(CROSSING))
async def test_the_closing_part_of_a_crossing_order_is_placed_whatever_happens_to_its_opening_part(
        monkeypatch, exit_, state, symbol, owner):
    """SELL 150 against 100 held. In every one of these states the opening 50
    is not placed; the closing 100 is, and it is the only order at the
    broker and the only one reserved under the request."""
    with desk({100: 100}) as d:
        STATES[state](d, monkeypatch)

        await CROSSING[exit_](d, _named(symbol), owner)

        assert d.sent() == [('SELL', 100.0)] and d.cancels == []
        row = d.server.server_order_journal().get(INTENT)
        assert len(row['orders']) == 1
        assert row['status'] in ('PARTIAL', 'UNKNOWN')      # never REJECTED or RETRYABLE: an order is out


# ---------------------------------------------------------------------------
# A refused exit may be asked again under its id, and is judged again
# ---------------------------------------------------------------------------

def _another_owners_stop_holds_the_shares(d):
    """DEFERRED: all 100 held are reserved by a working order owned elsewhere."""
    return d.foreign_working_stop(100), 'DEFERRED:'


def _a_working_order_of_unreadable_size(d):
    """UNKNOWN: a working order on the exit's side whose quantity cannot be read."""
    return d.foreign_working_stop(float('nan')), 'UNKNOWN:'


BLOCKERS = {'deferred behind another owner\'s stop': _another_owners_stop_holds_the_shares,
            'beside a working order of unreadable size': _a_working_order_of_unreadable_size}


@pytest.mark.asyncio
@pytest.mark.parametrize('symbol, owner', NAMES)
@pytest.mark.parametrize('blocker', list(BLOCKERS))
@pytest.mark.parametrize('exit_', list(EXITS) + list(CROSSING))
async def test_a_refused_exit_is_filed_as_one_that_may_be_asked_again_and_goes_out_under_the_same_id(
        monkeypatch, exit_, blocker, symbol, owner):
    """The refusal sends nothing and reserves nothing; its request is filed
    RETRYABLE - never final. Once the blocker is gone the SAME request id is
    claimed again, judged again and placed."""
    ask, at_the_broker = EXITS[exit_] if exit_ in EXITS else (CROSSING[exit_], None)
    with desk({100: 100}) as d:
        stop, marker = BLOCKERS[blocker](d)

        refused = await ask(d, _named(symbol), owner)

        assert not refused.is_success() and marker in str(refused.error), refused.error
        assert d.sent() == [] and d.cancels == []
        assert _filed(d) == ('RETRYABLE', 0)

        stop.order.totalQuantity = 100
        stop.orderStatus.remaining = 100
        stop.orderStatus.status = 'Cancelled'
        d.server.order_tracker.on_trade(stop)
        again = await ask(d, _named(symbol), owner)

        if at_the_broker is None:
            # A crossing order: its closing 100 first; its opening 50 is
            # another order and is judged as an opening.
            assert d.sent()[:1] == [('SELL', 100.0)] and d.sent()[1:] in ([], [('SELL', 50.0)])
            assert _filed(d)[0] in ('SUBMITTED', 'PARTIAL') and _filed(d)[1] == len(d.sent())
        else:
            assert again.is_success(), again.error
            assert d.sent() == at_the_broker
            assert _filed(d) == ('SUBMITTED', 1)
        assert d.cancels == []


# ---------------------------------------------------------------------------
# A close whose position could not be READ, refused after hours
# ---------------------------------------------------------------------------
#
# The opening-only branch of both order paths also holds a physical close
# whose position could not be read: "not an exit", fail-closed, and gated
# like an open. After hours it is refused in the opening's sentence, which
# begins with the contract's symbol. For a contract called UNKNOWN or
# DEFERRED those words have always filed the request "may be asked again",
# and the SAME request id went out once the position was readable. The first
# build of C13 stated the refusal's class (final) for every order in that
# branch: these cells were then filed REJECTED and their refusal replayed for
# ever - the only cells of the review's table that differed at the broker.
# The class is now stated only where the server READ the position as opening.

LIMIT = {'order_type': 'LIMIT', 'limit_price': 9.5}
UNREAD_CLOSES = {
    'the approve path': lambda d, c: d.expressive('SELL', 100, INTENT, contract=c),
    'the approve path, a limit order': lambda d, c: d.expressive('SELL', 100, INTENT, contract=c, spec=LIMIT),
    'the RPC handler': lambda d, c: d.rpc_expressive('SELL', 100, INTENT, contract=c),
    'the direct door, at market': lambda d, c: d.simple('SELL', 100, INTENT, contract=c),
    'the direct door, a limit order': lambda d, c: d.simple('SELL', 100, INTENT, contract=c, limit=9.5),
}


def _the_position_read_fails(d):
    readable = d.server.get_positions

    def unreadable():
        raise RuntimeError('probe: the positions cannot be read')

    d.server.get_positions = unreadable
    return lambda: setattr(d.server, 'get_positions', readable)


def _the_position_is_not_a_number(d):
    d.held[100] = float('nan')
    return lambda: d.held.__setitem__(100, 100)


NOT_READ = {'the position read fails': _the_position_read_fails,
            'the position is not a number': _the_position_is_not_a_number}


@pytest.mark.asyncio
@pytest.mark.parametrize('symbol', ['UNKNOWN', 'DEFERRED'])
@pytest.mark.parametrize('not_read', list(NOT_READ))
@pytest.mark.parametrize('path', list(UNREAD_CLOSES))
async def test_a_close_whose_position_could_not_be_read_goes_out_under_the_same_id_once_it_can(
        monkeypatch, path, not_read, symbol):
    """100 held and not readable, SELL 100 after hours, a contract whose
    symbol is a marker word. Refused in the opening's words, nothing sent,
    filed RETRYABLE - never final. Once the position is readable the same
    request id is claimed again, the order is an exit, and it goes out."""
    with desk({100: 100}) as d:
        _after_hours(d, monkeypatch)
        readable_again = NOT_READ[not_read](d)

        refused = await UNREAD_CLOSES[path](d, _named(symbol))

        assert not refused.is_success() and AFTER_HOURS in str(refused.error), refused.error
        assert d.sent() == [] and d.cancels == []
        assert _filed(d) == ('RETRYABLE', 0)

        readable_again()
        again = await UNREAD_CLOSES[path](d, _named(symbol))

        assert again.is_success(), again.error
        assert d.sent() == [('SELL', 100.0)] and d.cancels == []
        assert _filed(d) == ('SUBMITTED', 1)


@pytest.mark.asyncio
@pytest.mark.parametrize('not_read', list(NOT_READ))
@pytest.mark.parametrize('path', list(UNREAD_CLOSES))
async def test_the_same_close_of_an_ordinary_contract_is_filed_as_it_was(monkeypatch, path, not_read):
    """AS FOUND, on the tree before the unit and after it: the twin for a
    contract with an ordinary symbol holds no marker word, is filed REJECTED,
    and the same request id is answered with the stored refusal - nothing is
    sent when the position is readable again (a NEW request id goes out).
    This states what the unit leaves alone, not what is right: whether such a
    refusal should be final is not this unit's question."""
    with desk({100: 100}) as d:
        _after_hours(d, monkeypatch)
        readable_again = NOT_READ[not_read](d)

        refused = await UNREAD_CLOSES[path](d, _named('AUDIT'))

        assert not refused.is_success() and AFTER_HOURS in str(refused.error), refused.error
        assert d.sent() == [] and d.cancels == []
        assert _filed(d) == ('REJECTED', 0)

        readable_again()
        again = await UNREAD_CLOSES[path](d, _named('AUDIT'))

        assert not again.is_success() and AFTER_HOURS in str(again.error), again.error
        assert d.sent() == [] and d.cancels == []
        assert _filed(d) == ('REJECTED', 0)


# ---------------------------------------------------------------------------
# A close whose position was not read AT CLASSIFICATION, refused by the gate
# ---------------------------------------------------------------------------
#
# The other refusal whose class the unit states is the gate's: a turnover cap
# that is spent answers "daily turnover cap for <owner>: ...", in the owner's
# name. It is made after the waits of the opening-only branch (the margin
# preview, a quote), and the position is read again before it: an order whose
# position was not read when it was CLASSIFIED - "not an exit", fail-closed -
# can be valued on a read that answers, and is then refused by the cap like
# an opening. For an owner called UNKNOWN or DEFERRED those words have always
# filed the request "may be asked again", and the SAME request id went out
# as the close it is once the position was readable. With the class stated
# for every order of the branch these cells were filed REJECTED and their
# refusal replayed for ever (the confirmation of the unit's review: the only
# cells in which the orders at the broker differed from the tree before the
# unit). The gate's class is stated only for an order the classifier's own
# read said is opening.

FAILS, NOT_A_NUMBER, FLAT, HELD = 'fails', 'not a number', 'flat', 'held'


def _reads_of_the_first_asking(answer):
    """``get_positions`` for the FIRST asking of a request: ``answer(n)`` says
    what its n-th call does (1 = the split's read, 2 = the classifier's,
    later ones are made after the waits). It FAILS, answers a size that is
    NOT_A_NUMBER, answers an account that holds nothing (FLAT) or the 100
    HELD. Returns what makes the positions readable again."""
    def arrange(d):
        readable = d.server.get_positions
        asked = {'calls': 0}

        def read():
            asked['calls'] += 1
            # Integration (batch 19): the trunk this unit landed on holds D41
            # (BUG-66), which looks at the position once BEFORE the split's
            # read - `_split_at_the_look`, to decide whether a quote is read
            # ahead of the order lock. That look is the first call here and
            # is answered as the split's read is (the same reader, a moment
            # earlier), so ``answer`` keeps the numbering of its docstring.
            what = answer(max(1, asked['calls'] - 1))
            if what == FAILS:
                raise RuntimeError('probe: the positions cannot be read')
            if what == NOT_A_NUMBER:
                return [Position(row.account, row.contract, float('nan'), row.avgCost) for row in readable()]
            return [] if what == FLAT else readable()

        d.server.get_positions = read
        return lambda: setattr(d.server, 'get_positions', readable)
    return arrange


UNREAD_AT_CLASSIFICATION = {
    'both reads of the classification fail': _reads_of_the_first_asking(lambda n: FAILS if n <= 2 else HELD),
    'both reads of the classification are not a number':
        _reads_of_the_first_asking(lambda n: NOT_A_NUMBER if n <= 2 else HELD),
    "the classifier's own read fails": _reads_of_the_first_asking(lambda n: FAILS if n == 2 else HELD),
    "the classifier's own read is not a number":
        _reads_of_the_first_asking(lambda n: NOT_A_NUMBER if n == 2 else HELD),
    # Not read at classification, and every read after it says the account is
    # flat: decided on a read made at the refusal, the class would be stated.
    'both reads of the classification fail, and the next ones answer flat':
        _reads_of_the_first_asking(lambda n: FAILS if n <= 2 else FLAT),
    # Shares the broker had not reported yet: "nothing held" to the classifier
    # (an opening by its read), and reported before the gate answers.
    "the classifier's own read answers flat, and the shares are reported during the waits":
        _reads_of_the_first_asking(lambda n: FLAT if n == 2 else HELD),
}
GATED_CLOSES = {
    'the approve path': lambda d, o: d.expressive('SELL', 100, INTENT, owner=o),
    'the approve path, a limit order': lambda d, o: d.expressive('SELL', 100, INTENT, owner=o, spec=LIMIT),
    'the RPC handler': lambda d, o: d.rpc_expressive('SELL', 100, INTENT, owner=o),
    'the direct door, at market': lambda d, o: d.simple('SELL', 100, INTENT, owner=o),
    'the direct door, a limit order': lambda d, o: d.simple('SELL', 100, INTENT, owner=o, limit=9.5),
}
GATED_CROSSING = {
    'a crossing order (approve path)': lambda d, o: d.expressive('SELL', 150, INTENT, owner=o),
    'a crossing order (direct path)': lambda d, o: d.simple('SELL', 150, INTENT, owner=o),
}

# Integration (batch 19), for fix unit D41 (BUG-66; the owner's decision 16a,
# rule 1: "A direct order that states its quantity and only reduces ...
# requests no quote, before the lock or under it"). D41 is on the trunk this
# unit landed on and was not on the tree it was built on. On the DIRECT door,
# an order the split's read calls a reduction therefore has no price when the
# classifier's own read - the next one - does not answer "held": the gate,
# asked about it as an opening, refuses it for want of a price before the
# turnover cap is asked, in a sentence that holds nothing of the caller's, so
# the request is filed REJECTED under any owner and its refusal is replayed.
# Measured on the trunk with this unit's production files and with the ones
# before it (882436d4): the same in every one of these cells, so they still
# say what this file is for - the unit changes no exit. What the cells were
# written for (the cap's words under an owner called UNKNOWN / DEFERRED file
# the request "may be asked again") is held by the approve path's cells and by
# the direct door's where no read of the classification answered; that these
# six states now end in a refusal that is final is D41's and is reported with
# the batch. As found, not what is right.
NO_PRICE = ('risk gate rejected: no price available to value the position — refusing to open new exposure '
            'without the concentration check (fail-closed)')
REFUSED_FOR_WANT_OF_A_PRICE_SINCE_D41 = {
    (path, unread)
    for path in ('the direct door, at market', 'the direct door, a limit order')
    for unread in ("the classifier's own read fails", "the classifier's own read is not a number",
                   "the classifier's own read answers flat, and the shares are reported during the waits")}
assert REFUSED_FOR_WANT_OF_A_PRICE_SINCE_D41 <= {(path, unread) for path in GATED_CLOSES
                                                 for unread in UNREAD_AT_CLASSIFICATION}


@pytest.mark.asyncio
@pytest.mark.parametrize('owner', ['UNKNOWN', 'DEFERRED'])
@pytest.mark.parametrize('unread', list(UNREAD_AT_CLASSIFICATION))
@pytest.mark.parametrize('path', list(GATED_CLOSES))
async def test_a_close_not_read_at_classification_and_refused_by_a_cap_goes_out_under_the_same_id(
        monkeypatch, path, unread, owner):
    """100 held, not read when SELL 100 is classified and read when it is
    valued; the owner's turnover cap is spent and the owner's name is a
    marker word. Refused in the cap's words, nothing sent, filed RETRYABLE -
    never final. Once the position is readable the same request id is
    claimed again, the order is an exit, and it goes out."""
    with desk({100: 100}) as d:
        _cap_spent(d, monkeypatch)
        readable_again = UNREAD_AT_CLASSIFICATION[unread](d)

        refused = await GATED_CLOSES[path](d, owner)

        if (path, unread) in REFUSED_FOR_WANT_OF_A_PRICE_SINCE_D41:
            # Integration (batch 19), D41: see the table. The expected values
            # of these cells were the ones below; they are what the trunk
            # does, before this unit and after it.
            assert not refused.is_success() and NO_PRICE in str(refused.error), refused.error
            assert d.sent() == [] and d.cancels == []
            assert _filed(d) == ('REJECTED', 0)

            readable_again()
            again = await GATED_CLOSES[path](d, owner)

            assert not again.is_success() and NO_PRICE in str(again.error), again.error
            assert d.sent() == [] and d.cancels == []
            assert _filed(d) == ('REJECTED', 0)
            return

        assert not refused.is_success() and f'daily turnover cap for {owner}:' in str(refused.error), refused.error
        assert d.sent() == [] and d.cancels == []
        assert _filed(d) == ('RETRYABLE', 0)

        readable_again()
        again = await GATED_CLOSES[path](d, owner)

        assert again.is_success(), again.error
        assert d.sent() == [('SELL', 100.0)] and d.cancels == []
        assert _filed(d) == ('SUBMITTED', 1)


@pytest.mark.asyncio
@pytest.mark.parametrize('owner', ['UNKNOWN', 'DEFERRED'])
@pytest.mark.parametrize('unread', list(UNREAD_AT_CLASSIFICATION))
@pytest.mark.parametrize('path', list(GATED_CROSSING))
async def test_a_crossing_order_not_read_at_classification_places_its_closing_part_under_the_same_id(
        monkeypatch, path, unread, owner):
    """SELL 150 against 100 held, in the same state. Whatever the first
    asking came to, it was not filed final with nothing at the broker: asked
    again under the same id once the position is readable, the closing 100
    go out (the opening 50 are the cap's to refuse)."""
    with desk({100: 100}) as d:
        _cap_spent(d, monkeypatch)
        readable_again = UNREAD_AT_CLASSIFICATION[unread](d)

        await GATED_CROSSING[path](d, owner)
        first, at_the_broker_first = _filed(d), d.sent()

        readable_again()
        await GATED_CROSSING[path](d, owner)

        assert first != ('REJECTED', 0), 'filed final with nothing sent: the refusal is replayed for ever'
        assert at_the_broker_first in ([], [('SELL', 100.0)])
        assert d.sent() == [('SELL', 100.0)] and d.cancels == []
        assert _filed(d)[0] in ('PARTIAL', 'UNKNOWN') and _filed(d)[1] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('unread', list(UNREAD_AT_CLASSIFICATION))
@pytest.mark.parametrize('path', list(GATED_CLOSES))
async def test_the_same_close_under_an_ordinary_owner_is_filed_as_it_was(monkeypatch, path, unread):
    """AS FOUND, on the tree before the unit and after it: the twin under an
    owner with an ordinary name holds no marker word, is filed REJECTED, and
    the same request id is answered with the stored refusal - nothing is
    sent when the position is readable again. What the unit leaves alone,
    not what is right."""
    with desk({100: 100}) as d:
        _cap_spent(d, monkeypatch)
        readable_again = UNREAD_AT_CLASSIFICATION[unread](d)

        # Integration (batch 19), D41: in the cells of the table the gate's
        # sentence is the one for an opening with no price (it was the cap's).
        sentence = (NO_PRICE if (path, unread) in REFUSED_FOR_WANT_OF_A_PRICE_SINCE_D41
                    else 'daily turnover cap for orb_wds:')

        refused = await GATED_CLOSES[path](d, 'orb_wds')

        assert not refused.is_success() and sentence in str(refused.error), refused.error
        assert d.sent() == [] and d.cancels == []
        assert _filed(d) == ('REJECTED', 0)

        readable_again()
        again = await GATED_CLOSES[path](d, 'orb_wds')

        assert not again.is_success() and sentence in str(again.error), again.error
        assert d.sent() == [] and d.cancels == []
        assert _filed(d) == ('REJECTED', 0)


# ---------------------------------------------------------------------------
# A close whose position row states NO SIZE, refused after hours
# ---------------------------------------------------------------------------
#
# A position row can state no size: it is what MMR's cache keeps when the
# last position message for the instrument carried none, and what
# ``get_positions`` serves before a connection's first positions sync. The
# exit classifier counts such a row as 0.0 - no order becomes an exit by it -
# so a physical close of that holding is in the opening-only branch, like one
# whose read failed. To an opening that position is UNKNOWN (owner decision
# 72: "what a position read that FAILS already gives"). After hours it is
# refused in the opening's sentence, which begins with the contract's symbol;
# for a contract called UNKNOWN or DEFERRED those words have always filed the
# request "may be asked again", and the SAME request id went out once the
# position was readable. The read behind the after-hours class statement
# took the classifier's 0.0 for a read of "nothing held", stated the class,
# and these cells were filed REJECTED with their refusal replayed for ever
# (the second review of the unit: the only cells in which the orders at the
# broker differed from the tree before it). A row with no size is not a read.

NO_SIZE = 'a row with no size'


def _first_asking_reads(answer):
    """As ``_reads_of_the_first_asking``, with a row that states NO_SIZE, and
    for a holding of either sign (the rows are the desk's own)."""
    def arrange(d):
        readable = d.server.get_positions
        asked = {'calls': 0}

        def read():
            asked['calls'] += 1
            what = answer(asked['calls'])
            if what == FAILS:
                raise RuntimeError('probe: the positions cannot be read')
            if what == NO_SIZE:
                return [Position(row.account, row.contract, None, row.avgCost) for row in readable()]
            return readable()

        d.server.get_positions = read
        return lambda: setattr(d.server, 'get_positions', readable)
    return arrange


SIZE_NOT_STATED = {
    'every read answers a row with no size': _first_asking_reads(lambda n: NO_SIZE),
    # The reads of the classification fail (one on the direct path, two on
    # the approve path) and the read made at the refusal has no size.
    'the first read fails, the next ones answer a row with no size':
        _first_asking_reads(lambda n: FAILS if n <= 1 else NO_SIZE),
    'the first two reads fail, the next ones answer a row with no size':
        _first_asking_reads(lambda n: FAILS if n <= 2 else NO_SIZE),
}
# name -> (the position held, how it is asked, the orders it puts at the broker)
SIZELESS_CLOSES = {
    'the approve path': (100, lambda d, c: d.expressive('SELL', 100, INTENT, contract=c), [('SELL', 100.0)]),
    'the approve path, a limit order': (
        100, lambda d, c: d.expressive('SELL', 100, INTENT, contract=c, spec=LIMIT), [('SELL', 100.0)]),
    'the RPC handler': (100, lambda d, c: d.rpc_expressive('SELL', 100, INTENT, contract=c), [('SELL', 100.0)]),
    'the direct door, at market': (100, lambda d, c: d.simple('SELL', 100, INTENT, contract=c), [('SELL', 100.0)]),
    'the direct door, a limit order': (
        100, lambda d, c: d.simple('SELL', 100, INTENT, contract=c, limit=9.5), [('SELL', 100.0)]),
    'a partial close (approve path)': (
        100, lambda d, c: d.expressive('SELL', 40, INTENT, contract=c), [('SELL', 40.0)]),
    'a partial close (direct path)': (100, lambda d, c: d.simple('SELL', 40, INTENT, contract=c), [('SELL', 40.0)]),
    'a short covered (approve path)': (
        -100, lambda d, c: d.expressive('BUY', 100, INTENT, contract=c), [('BUY', 100.0)]),
    'a short covered (direct path)': (-100, lambda d, c: d.simple('BUY', 100, INTENT, contract=c), [('BUY', 100.0)]),
}
# name -> (the position held, how it is asked, its closing part)
SIZELESS_CROSSING = {
    'a crossing sell (approve path)': (
        100, lambda d, c: d.expressive('SELL', 150, INTENT, contract=c), ('SELL', 100.0)),
    'a crossing sell (direct path)': (100, lambda d, c: d.simple('SELL', 150, INTENT, contract=c), ('SELL', 100.0)),
    'a crossing buy (approve path)': (
        -100, lambda d, c: d.expressive('BUY', 150, INTENT, contract=c), ('BUY', 100.0)),
    'a crossing buy (direct path)': (-100, lambda d, c: d.simple('BUY', 150, INTENT, contract=c), ('BUY', 100.0)),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('symbol', ['UNKNOWN', 'DEFERRED'])
@pytest.mark.parametrize('reads', list(SIZE_NOT_STATED))
@pytest.mark.parametrize('close', list(SIZELESS_CLOSES))
async def test_a_close_whose_position_row_states_no_size_goes_out_under_the_same_id_once_it_does(
        monkeypatch, close, reads, symbol):
    """A holding whose row states no size, closed after hours, a contract
    whose symbol is a marker word. Refused in the opening's words, nothing
    sent, filed RETRYABLE - never final. Once the row states its size the
    same request id is claimed again, the order is an exit, and it goes out."""
    held, ask, at_the_broker = SIZELESS_CLOSES[close]
    with desk({100: held}) as d:
        _after_hours(d, monkeypatch)
        readable_again = SIZE_NOT_STATED[reads](d)

        refused = await ask(d, _named(symbol))

        assert not refused.is_success() and AFTER_HOURS in str(refused.error), refused.error
        assert d.sent() == [] and d.cancels == []
        assert _filed(d) == ('RETRYABLE', 0)

        readable_again()
        again = await ask(d, _named(symbol))

        assert again.is_success(), again.error
        assert d.sent() == at_the_broker and d.cancels == []
        assert _filed(d) == ('SUBMITTED', 1)


@pytest.mark.asyncio
@pytest.mark.parametrize('symbol', ['UNKNOWN', 'DEFERRED'])
@pytest.mark.parametrize('reads', list(SIZE_NOT_STATED))
@pytest.mark.parametrize('crossing', list(SIZELESS_CROSSING))
async def test_a_crossing_order_whose_position_row_states_no_size_places_its_closing_part_under_the_same_id(
        monkeypatch, crossing, reads, symbol):
    """An order through zero against the same holding. The first asking is
    refused whole in the opening's words and filed RETRYABLE; asked again
    under the same id once the row states its size, the closing 100 go out
    (the opening 50 are refused after hours, as an opening is)."""
    held, ask, closing_part = SIZELESS_CROSSING[crossing]
    with desk({100: held}) as d:
        _after_hours(d, monkeypatch)
        readable_again = SIZE_NOT_STATED[reads](d)

        refused = await ask(d, _named(symbol))

        assert not refused.is_success() and AFTER_HOURS in str(refused.error), refused.error
        assert d.sent() == [] and d.cancels == []
        assert _filed(d) == ('RETRYABLE', 0)

        readable_again()
        await ask(d, _named(symbol))

        assert d.sent() == [closing_part] and d.cancels == []
        assert _filed(d)[0] in ('PARTIAL', 'UNKNOWN') and _filed(d)[1] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize('reads', list(SIZE_NOT_STATED))
@pytest.mark.parametrize('close', list(SIZELESS_CLOSES))
async def test_the_same_close_of_an_ordinary_contract_whose_row_states_no_size_is_filed_as_it_was(
        monkeypatch, close, reads):
    """AS FOUND, on the tree before the unit and after it: the twin for a
    contract with an ordinary symbol holds no marker word, is filed REJECTED,
    and the same request id is answered with the stored refusal - nothing is
    sent when the row states its size again. What the unit leaves alone, not
    what is right."""
    held, ask, _ = SIZELESS_CLOSES[close]
    with desk({100: held}) as d:
        _after_hours(d, monkeypatch)
        readable_again = SIZE_NOT_STATED[reads](d)

        refused = await ask(d, _named('AUDIT'))

        assert not refused.is_success() and AFTER_HOURS in str(refused.error), refused.error
        assert d.sent() == [] and d.cancels == []
        assert _filed(d) == ('REJECTED', 0)

        readable_again()
        again = await ask(d, _named('AUDIT'))

        assert not again.is_success() and AFTER_HOURS in str(again.error), again.error
        assert d.sent() == [] and d.cancels == []
        assert _filed(d) == ('REJECTED', 0)
