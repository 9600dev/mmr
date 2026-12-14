"""A close whose position size cannot be read. (BUG-24)

`close` took its side and its clamp from one number, the position's size, and
guarded only ``size == 0``. The server reports NaN for a position IB has listed
and not yet sized (the row comes out of its portfolio cache), and for NaN
neither comparison is the test it looks like: ``nan > 0`` is False, so the side
was BUY, and nothing is above NaN, so the clamp let every quantity through.
`mmr close AMD --quantity 5` on such a row sent BUY 5, which the server placed
as an OPEN beside the long.

What holds now, for ``MMR.close_position`` and for the command line alike:

1. A size that is a finite number decides, alone, as it always did; the
   positions read is not asked.
2. A size that is not one decides nothing. The positions read is asked, and
   ONE order may still go out: the BUY that was sent in this state, where that
   read shows a short and a quantity was asked for - for that quantity, or for
   the short, whichever is smaller.
3. Everything else sends nothing and says so: a reported long (the reply names
   `mmr sell`), a short with no quantity asked, a flat row, no row, a row that
   states no number either, a read that failed.
4. The command line and the SDK send the same order for the same two reads.
5. A positions read that raises does not end the command in a traceback.
6. That one BUY goes out WHOLE, and no strategy's executor is asked or handed
   anything, by every route - as before the repair, when no quantity was "all
   of" a NaN. (A full close of a size that CAN be read still asks, and hands
   over what a strategy holds.) The first cut of the repair put the reported
   short where the NaN stood, so `close --quantity 40` on a short of 40 was
   cut to BUY 30 by a strategy said to hold 10, and that holding handed to
   its executor - which cancels its protective stop first.

Why a reported LONG is not closed with a SELL, and a reported short not closed
whole, from the positions read: either would be an order MMR does not send
today, and it would displace a stop that stays working today. That is the
owner's decision (register, decision 6), not this repair.

The rule itself is ``trader/trading/close_order.py``; its contract is stated in
tests/invariants/test_close_order.py.
"""
import json
import math

import pytest
from ib_async import Position

from command_harness import ACCOUNT, AMD, BHP_ADR, BHP_ASX, SHOP, Desk, Holding, run_cli, sdk_over

NAN = float('nan')


def _desk(summary, reported, *, in_summary=True):
    """AMD and a Canadian short. AMD's portfolio row says ``summary``; its row
    in the positions read says ``reported`` - None: the read lists no AMD; an
    exception: the read ends in it."""
    amd = Holding(AMD, summary, 150.0, daily_pnl=5.0, in_summary=in_summary)
    desk = Desk(holdings=[amd, Holding(SHOP, -40, 90.0, daily_pnl=3.0)])

    def positions():
        if isinstance(reported, BaseException):
            raise reported
        rows = [Position(ACCOUNT, SHOP.held_contract(), -40, 90.0)]
        if reported is not None:
            rows.insert(0, Position(ACCOUNT, AMD.held_contract(), reported, 150.0))
        return rows

    desk.get_positions = positions
    return desk


def _quantity_option(requested):
    return [] if requested is None else [f'--quantity={requested}']


ROUTES = {
    'sdk, by ticker': lambda mmr, summary, requested: mmr.close_position('AMD', quantity=requested),
    'sdk, by conId': lambda mmr, summary, requested: mmr.close_position(
        'AMD', quantity=requested, con_id=AMD.con_id),
    # as `mmr close` and `close-all-positions` do: the size is handed over
    'sdk, size from the caller': lambda mmr, summary, requested: mmr.close_position(
        'AMD', quantity=requested, con_id=AMD.con_id, _pos_size=summary),
    'command line, by ticker': lambda mmr, summary, requested: run_cli(
        mmr, ['close', 'AMD', '--yes'] + _quantity_option(requested)),
    'command line, by conId': lambda mmr, summary, requested: run_cli(
        mmr, ['close', '--conid', str(AMD.con_id), '--yes'] + _quantity_option(requested)),
}

# (the portfolio row's size, the positions read's, the quantity asked) -> the one order, or None
UNREADABLE = [
    (NAN, -40.0, 5.0, ('BUY', 5.0)),                    # the BUY that was sent, confirmed as a reduction
    (NAN, -40.0, 40.0, ('BUY', 40.0)),
    (NAN, -40.0, 250.0, ('BUY', 40.0)),                 # ... and clamped to the short (it was BUY 250)
    (NAN, -40.0, -5.0, ('BUY', 5.0)),                   # a size with a minus sign is that size
    (math.inf, -40.0, 5.0, ('BUY', 5.0)),
    (-math.inf, -0.5, 5.0, ('BUY', 0.5)),
    (NAN, -40.0, None, None),                           # no quantity asked: not closed whole from the report
    (NAN, 11.0, 5.0, None),                             # a long: it was BUY 5, an open beside it
    (NAN, 11.0, None, None),
    (NAN, 11.0, 250.0, None),
    (-math.inf, 11.0, 5.0, None),
    (NAN, 0.0, 5.0, None),                              # flat in the report
    (NAN, NAN, 5.0, None),                              # the report states no number either
    (NAN, math.inf, 5.0, None),
    (NAN, -math.inf, 5.0, None),
    (NAN, None, 5.0, None),                             # the report lists no such position
    (NAN, TimeoutError('RPC get_positions timed out after 30s'), 5.0, None),      # the read failed
]


def _sent(rpc):
    assert all(call.method == 'place_order_simple' for call in rpc.changes()), [c.method for c in rpc.changes()]
    return [(call.con_id, call['action'], call['quantity'], call['market_order'], call['limit_price'],
             call['equity_amount']) for call in rpc.changes()]


@pytest.mark.parametrize('route', ROUTES)
@pytest.mark.parametrize(('summary', 'reported', 'requested', 'expected'), UNREADABLE,
                         ids=lambda value: repr(value) if not isinstance(value, tuple) else '-'.join(map(str, value)))
def test_a_size_that_cannot_be_read_sends_the_confirmed_buy_or_nothing(route, summary, reported, requested, expected):
    """Rules 2, 3 and 4: by every route, the same order - today's BUY where the
    positions read confirms it reduces a short, clamped - or none at all."""
    mmr, rpc = sdk_over(_desk(summary, reported))

    ROUTES[route](mmr, summary, requested)

    orders = [] if expected is None else [(AMD.con_id, expected[0], expected[1], True, None, None)]
    assert _sent(rpc) == orders


@pytest.mark.parametrize('route', ROUTES)
@pytest.mark.parametrize(('held', 'requested', 'expected'), [
    (11.0, None, ('SELL', 11.0)), (11.0, 5.0, ('SELL', 5.0)), (11.0, 250.0, ('SELL', 11.0)),
    (-7.5, None, ('BUY', 7.5)), (-7.5, 2.5, ('BUY', 2.5)), (-7.5, math.inf, ('BUY', 7.5)),
])
def test_a_size_that_can_be_read_decides_alone_and_the_positions_read_is_not_asked(route, held, requested, expected):
    """Rule 1. The positions read here contradicts the portfolio row (and fails,
    in the second half): a close with a readable size neither asks nor waits."""
    for reported in (-held, ConnectionError('trader_service closed the connection')):
        mmr, rpc = sdk_over(_desk(held, reported))

        ROUTES[route](mmr, held, requested)

        assert _sent(rpc) == [(AMD.con_id, expected[0], expected[1], True, None, None)]
        assert rpc.sent('get_positions') == []


def _held_by_a_strategy(desk, quantity=10.0):
    desk.strategy_holdings = [{'strategy': 'orb_amd', 'conid': AMD.con_id, 'quantity': quantity}]
    return desk


@pytest.mark.parametrize('route', ROUTES)
@pytest.mark.parametrize('requested', [40.0, 250.0, -40.0, math.inf])
def test_the_cover_planned_from_the_positions_read_is_sent_whole_and_no_strategy_is_asked(route, requested):
    """Rule 6. All of the reported short is asked for (or more), and the strategy
    service would say a strategy holds 10 of the instrument."""
    mmr, rpc = sdk_over(_held_by_a_strategy(_desk(NAN, -40.0)))

    ROUTES[route](mmr, NAN, requested)

    assert _sent(rpc) == [(AMD.con_id, 'BUY', 40.0, True, None, None)]     # not BUY 30, and nothing handed over
    assert rpc.sent('list_strategy_holdings', 'close_strategy_holding') == []


@pytest.mark.parametrize('route', ROUTES)
def test_a_full_close_of_a_size_that_can_be_read_still_hands_a_strategys_holding_to_its_executor(route):
    """The control for rule 6, and what must not have moved: the same book with a
    portfolio row that states its size."""
    mmr, rpc = sdk_over(_held_by_a_strategy(_desk(-40.0, -40.0)))

    ROUTES[route](mmr, -40.0, 40.0)

    assert [call.method for call in rpc.changes()] == ['close_strategy_holding', 'place_order_simple']
    handed = rpc.only('close_strategy_holding')
    assert (handed['strategy'], handed['conid']) == ('orb_amd', AMD.con_id)
    order = rpc.only('place_order_simple')
    assert (order['action'], order['quantity']) == ('BUY', 30.0)


def test_a_size_the_caller_says_it_took_from_the_positions_read_is_sent_whole_and_no_strategy_is_asked():
    """What `mmr close` hands over when the portfolio row stated no size: the
    reported short, and that it is one."""
    mmr, rpc = sdk_over(_held_by_a_strategy(_desk(NAN, -40.0)))

    result = mmr.close_position('AMD', quantity=40.0, con_id=AMD.con_id, _pos_size=-40.0,
                                _from_positions_report=True)

    assert result.is_success()
    assert _sent(rpc) == [(AMD.con_id, 'BUY', 40.0, True, None, None)]
    assert rpc.sent('list_strategy_holdings', 'close_strategy_holding', 'get_positions') == []


@pytest.mark.parametrize(('size', 'requested'), [(11.0, 5.0), (11.0, None), (-40.0, None), (0.0, 5.0)])
def test_a_size_said_to_be_from_the_positions_read_is_held_to_the_rule_of_that_read(size, requested):
    """The marker cannot be used to sell a long, or to close a short whole, past
    the strategy that holds it: a reported size plans that one BUY or nothing."""
    mmr, rpc = sdk_over(_held_by_a_strategy(_desk(NAN, size), quantity=abs(size)))

    result = mmr.close_position('AMD', quantity=requested, con_id=AMD.con_id, _pos_size=size,
                                _from_positions_report=True)

    assert not result.is_success()
    assert size == 0.0 or (result.not_submitted is True and 'Nothing was sent' in result.error)
    assert rpc.changes() == [] and rpc.sent('list_strategy_holdings') == []


def test_a_reported_long_is_not_sold_from_the_report_and_the_reply_names_the_command_that_sells():
    mmr, rpc = sdk_over(_desk(NAN, 11.0))

    result = mmr.close_position('AMD', quantity=5)

    assert not result.is_success() and result.not_submitted is True
    assert 'nan' in result.error and '11' in result.error and 'Nothing was sent' in result.error
    assert '`mmr sell AMD --quantity N --market`' in result.error
    assert rpc.changes() == []


def test_a_reported_short_with_no_quantity_says_that_a_stated_quantity_can_be_sent():
    mmr, rpc = sdk_over(_desk(NAN, -40.0))

    result = mmr.close_position('AMD')

    assert not result.is_success() and result.not_submitted is True
    assert '-40' in result.error and '`mmr close AMD --quantity N`' in result.error
    assert rpc.changes() == []


@pytest.mark.parametrize('size', [NAN, math.inf, -math.inf, 'eleven', [11.0]], ids=repr)
def test_a_size_handed_over_by_the_caller_that_is_no_number_sends_nothing(size):
    """``_pos_size`` is what `mmr close` and `close-all-positions` hand over. One
    that is no finite number is not a size: the positions read is asked, and
    here it shows a long."""
    mmr, rpc = sdk_over(_desk(11.0, 11.0))

    result = mmr.close_position('AMD', quantity=5, con_id=AMD.con_id, _pos_size=size)

    assert not result.is_success() and result.not_submitted is True
    assert rpc.changes() == []


@pytest.mark.parametrize('requested', ['five', [5.0], {'quantity': 5}], ids=repr)
def test_a_quantity_that_is_not_a_number_at_all_is_an_answer_and_sends_nothing(requested):
    """It raised TypeError where the size was read (``abs('five')``); it is a
    refusal now. (A NaN quantity is still passed on and refused by the server:
    tests/test_cli_buy_sell_dispatch.py, TestARequestedSizeThatIsNoSize.)"""
    mmr, rpc = sdk_over(_desk(11.0, 11.0))

    result = mmr.close_position('AMD', quantity=requested)

    assert not result.is_success() and result.not_submitted is True
    assert 'not a number' in result.error and rpc.changes() == []


# --------------------------------------------------------------------------- the command line says what it read

def _reply(capsys):
    lines = [line for line in capsys.readouterr().out.splitlines() if line.startswith('{')]
    return json.loads(lines[-1])


@pytest.mark.parametrize(('reported', 'said'), [
    (11.0, 'the positions report says 11'),
    (NAN, 'the positions report says nan'),
    (None, 'the positions report states no finite size for it'),
    (TimeoutError('RPC get_positions timed out after 30s'),
     'the positions report could not be read (TimeoutError: RPC get_positions timed out after 30s)'),
])
def test_the_command_line_says_what_each_read_answered(reported, said, capsys):
    mmr, rpc = sdk_over(_desk(NAN, reported))

    run_cli(mmr, ['close', 'AMD', '--quantity', '5', '--yes'])

    reply = _reply(capsys)
    assert reply['success'] is False
    assert 'the portfolio summary says nan' in reply['message'] and said in reply['message']
    assert reply['message'].endswith('Nothing was sent.') or '`mmr sell AMD --quantity N --market`' in reply['message']
    assert rpc.changes() == []


@pytest.mark.parametrize('ending', [TimeoutError('RPC get_positions timed out after 30s'),
                                    ConnectionError('trader_service closed the connection'),
                                    RuntimeError('reply could not be decoded')], ids=repr)
def test_a_positions_read_that_raises_does_not_escape_the_command(ending, capsys):
    """Rule 5. The portfolio summary lists no AMD (IB has not valued it yet), so
    the command asks the positions read - which ends in an exception. That was
    a traceback out of the handler; it is a failure that says nothing was sent."""
    mmr, rpc = sdk_over(_desk(11.0, ending, in_summary=False))

    run_cli(mmr, ['close', 'AMD', '--yes'])

    reply = _reply(capsys)
    assert reply['success'] is False
    assert 'could not be read' in reply['message'] and str(ending) in reply['message']
    assert 'Nothing was sent' in reply['message'] and rpc.changes() == []


def test_a_position_only_the_positions_read_lists_is_still_closed_from_it():
    """The control for the test above, and what must not have moved: a position
    IB has reported and not yet valued has no portfolio row at all, and the
    command line closes it from the positions read - a long with a SELL, whole."""
    mmr, rpc = sdk_over(_desk(11.0, 11.0, in_summary=False))

    run_cli(mmr, ['close', 'AMD', '--yes'])

    assert _sent(rpc) == [(AMD.con_id, 'SELL', 11.0, True, None, None)]


def test_quantity_zero_is_no_quantity_so_an_unreadable_short_is_not_closed_whole(capsys):
    """`--quantity 0` means the whole position, as it always did - and a whole
    position is not closed from the positions read."""
    mmr, rpc = sdk_over(_desk(NAN, -40.0))

    run_cli(mmr, ['close', 'AMD', '--quantity', '0', '--yes'])

    assert _reply(capsys)['success'] is False and rpc.changes() == []


# --------------------------------------------------------------------------- the reader itself

def test_the_reader_sums_the_rows_of_the_instrument_as_the_server_does():
    desk = _desk(NAN, -40.0)
    rows = desk.get_positions()
    desk.get_positions = lambda: rows + [Position(ACCOUNT, AMD.held_contract(), 15.0, 150.0)]
    mmr, _ = sdk_over(desk)

    assert mmr._position_size_from_positions('AMD', AMD.con_id) == -25.0
    assert mmr._position_size_from_positions('AMD', None) == -25.0


def test_the_reader_names_neither_of_two_listings_that_share_a_ticker():
    desk = Desk(holdings=[Holding(BHP_ASX, -340, 41.6), Holding(BHP_ADR, 60, 55.0)])
    mmr, _ = sdk_over(desk)

    assert mmr._position_size_from_positions('BHP', None) is None
    assert mmr._position_size_from_positions('BHP', BHP_ASX.con_id) == -340.0
    assert mmr._position_size_from_positions('BHP', BHP_ADR.con_id) == 60.0


@pytest.mark.parametrize('reported', [None, NAN, math.inf, TimeoutError('no reply'), KeyError('position')], ids=repr)
def test_the_reader_answers_none_and_never_raises(reported):
    mmr, _ = sdk_over(_desk(NAN, reported))

    assert mmr._position_size_from_positions('AMD', AMD.con_id) is None


def test_the_reader_leaves_the_numbered_rows_as_they_were():
    """`close N` reads the row map of the table that was shown last. The second
    read of a close is not a table."""
    mmr, _ = sdk_over(_desk(NAN, -40.0))
    mmr.portfolio()
    shown = dict(mmr._position_map)
    assert shown

    assert mmr._position_size_from_positions('AMD', AMD.con_id) == -40.0

    assert mmr._position_map == shown
