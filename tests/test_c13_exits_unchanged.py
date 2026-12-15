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
from ib_async import Stock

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
