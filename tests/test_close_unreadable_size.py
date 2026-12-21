"""A close whose position size cannot be read. (BUG-24)

`close` took its side and its clamp from one number, the position's size, and
guarded only ``size == 0``. The server reports NaN for a position IB has listed
and not yet sized (the row comes out of its portfolio cache), and for NaN
neither comparison is the test it looks like: ``nan > 0`` is False, so the side
was BUY, and nothing is above NaN, so the clamp let every quantity through.
`mmr close AMD --quantity 5` on such a row sent BUY 5, which the server placed
as an OPEN beside the long.

What holds now, for ``MMR.close_position`` and for the command line alike
(rules 2, 3 and 6 as the owner decided them on 2026-12-13 - decision 11, fix
unit D64: "`close` takes side and size from the positions read when the cached
row has no size or reads zero"):

1. A size that is a finite number other than zero decides, alone, as it always
   did; the positions read is not asked.
2. A size that is not one - no number, or ZERO: the last mark of a position
   closed earlier, which the server's cache keeps (BUG-23) - decides nothing.
   The positions read is asked for the same instrument, and a size it states
   is closed as a row of that size would be: SELL a long, BUY a short, whole
   or for the quantity asked, never for more than it reports. The reply says
   which read the size came from.
3. When neither read states a size nothing is sent and the reply says what
   each answered: a flat row, no row, a row that states no number either, a
   read that failed.
4. The command line and the SDK send the same order for the same two reads.
5. A positions read that raises does not end the command in a traceback.
6. The one order that was already sent from the positions read before the
   decision - a stated quantity against a reported short, beside a row with NO
   size - goes out as it did: WHOLE, and no strategy's executor is asked or
   handed anything. (The first cut of the BUG-24 repair put the reported short
   where the NaN stood, so `close --quantity 40` on a short of 40 was cut to
   BUY 30 by a strategy said to hold 10, and that holding handed to its
   executor - which cancels its protective stop first.) Every other full
   close sized from the positions read hands a strategy's holding to its
   executor, as a full close of a row does.

``close-all-positions`` does not ask the positions read: it names a row whose
size is no number, sends nothing for it, and says how to close it.

The rules are ``trader/trading/close_order.py`` (``close_order``,
``close_source``); the contract of the first is stated in
tests/invariants/test_close_order.py.
"""
import json
import math

import pytest
from ib_async import Position

from command_harness import ACCOUNT, AMD, BHP_ADR, BHP_ASX, SHOP, Desk, Holding, run_cli, sdk_over
from trader.common.reactivex import SuccessFail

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
    (NAN, -40.0, None, ('BUY', 40.0)),                  # decision 11: the reported short, closed whole
    (NAN, 11.0, 5.0, ('SELL', 5.0)),                    # ... and a reported long is sold (BUG-24 sent BUY 5)
    (NAN, 11.0, None, ('SELL', 11.0)),
    (NAN, 11.0, 250.0, ('SELL', 11.0)),                 # never for more than the read reports
    (-math.inf, 11.0, 5.0, ('SELL', 5.0)),
    (NAN, 0.0, 5.0, None),                              # flat in the report
    (NAN, NAN, 5.0, None),                              # the report states no number either
    (NAN, math.inf, 5.0, None),
    (NAN, -math.inf, 5.0, None),
    (NAN, None, 5.0, None),                             # the report lists no such position
    (NAN, TimeoutError('RPC get_positions timed out after 30s'), 5.0, None),      # the read failed
    # A row that reads ZERO says as little (BUG-23, from the other side: it answered "no open position").
    (0.0, 11.0, None, ('SELL', 11.0)),
    (0.0, 11.0, 5.0, ('SELL', 5.0)),
    (-0.0, 11.0, 250.0, ('SELL', 11.0)),
    (0.0, -40.0, None, ('BUY', 40.0)),
    (-0.0, -40.0, 5.0, ('BUY', 5.0)),
    (0.0, -40.0, 250.0, ('BUY', 40.0)),
    (0.0, 0.0, 5.0, None),                              # flat in both reads
    (0.0, -0.0, None, None),
    (0.0, NAN, 5.0, None),
    (0.0, math.inf, None, None),
    (0.0, None, None, None),                            # the report lists no such position
    (0.0, ConnectionError('trader_service closed the connection'), 5.0, None),
]


def _sent(rpc):
    assert all(call.method == 'place_order_simple' for call in rpc.changes()), [c.method for c in rpc.changes()]
    return [(call.con_id, call['action'], call['quantity'], call['market_order'], call['limit_price'],
             call['equity_amount']) for call in rpc.changes()]


@pytest.mark.parametrize('route', ROUTES)
@pytest.mark.parametrize(('summary', 'reported', 'requested', 'expected'), UNREADABLE,
                         ids=lambda value: repr(value) if not isinstance(value, tuple) else '-'.join(map(str, value)))
def test_a_row_with_no_size_or_a_zero_row_is_closed_from_the_positions_read_or_not_at_all(
        route, summary, reported, requested, expected):
    """Rules 2, 3 and 4: by every route, the same order - the close of the size
    the positions read states, on its reducing side and clamped to it - or none
    at all when that read states no size either."""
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


@pytest.mark.parametrize('route', ROUTES)
@pytest.mark.parametrize(('summary', 'reported', 'requested', 'direct'), [
    (NAN, 11.0, None, ('SELL', 1.0)),           # a reported long, whole
    (0.0, 11.0, None, ('SELL', 1.0)),           # ... beside a row that reads zero
    (0.0, 11.0, 250.0, ('SELL', 1.0)),
    (NAN, -40.0, None, ('BUY', 30.0)),          # a reported short with no quantity asked
    (0.0, -40.0, 40.0, ('BUY', 30.0)),          # a stated quantity, beside a ZERO row: not the order of rule 6
], ids=str)
def test_every_other_full_close_from_the_positions_read_hands_a_strategys_holding_to_its_executor(
        route, summary, reported, requested, direct):
    """Rule 2, "as a row of that size would be": the closes decision 11 adds are
    routed like any full close. Sent directly instead, the close of a holding a
    strategy protects is deferred behind that strategy's stop."""
    mmr, rpc = sdk_over(_held_by_a_strategy(_desk(summary, reported)))

    ROUTES[route](mmr, summary, requested)

    assert [call.method for call in rpc.changes()] == ['close_strategy_holding', 'place_order_simple']
    handed = rpc.only('close_strategy_holding')
    assert (handed['strategy'], handed['conid']) == ('orb_amd', AMD.con_id)
    order = rpc.only('place_order_simple')
    assert (order['action'], order['quantity']) == direct


@pytest.mark.parametrize('route', ROUTES)
@pytest.mark.parametrize(('summary', 'reported'), [(NAN, 11.0), (0.0, 11.0), (0.0, -40.0)], ids=str)
def test_a_partial_close_from_the_positions_read_asks_no_strategy_as_a_partial_close_of_a_row_does_not(
        route, summary, reported):
    mmr, rpc = sdk_over(_held_by_a_strategy(_desk(summary, reported)))

    ROUTES[route](mmr, summary, 5.0)

    assert _sent(rpc) == [(AMD.con_id, 'SELL' if reported > 0 else 'BUY', 5.0, True, None, None)]
    assert rpc.sent('list_strategy_holdings', 'close_strategy_holding') == []


def test_a_size_the_caller_says_it_took_from_the_positions_read_is_sent_whole_and_no_strategy_is_asked():
    """What `mmr close` hands over when the portfolio row stated no size: the
    reported short, and that it is one."""
    mmr, rpc = sdk_over(_held_by_a_strategy(_desk(NAN, -40.0)))

    result = mmr.close_position('AMD', quantity=40.0, con_id=AMD.con_id, _pos_size=-40.0,
                                _from_positions_report=True)

    assert result.is_success()
    assert _sent(rpc) == [(AMD.con_id, 'BUY', 40.0, True, None, None)]
    assert rpc.sent('list_strategy_holdings', 'close_strategy_holding', 'get_positions') == []


@pytest.mark.parametrize(('size', 'requested', 'sent'), [
    (11.0, 5.0, [('place_order_simple', 'SELL', 5.0)]),         # a part: sent, and no strategy asked
    (11.0, None, [('close_strategy_holding', None, None)]),     # all of it: the strategy that holds it closes it
    (-40.0, None, [('close_strategy_holding', None, None)]),
])
def test_a_size_said_to_be_from_the_positions_read_is_closed_as_a_row_of_that_size_is(size, requested, sent):
    """The marker names the one order of rule 6 and nothing else. For every
    other size handed over with it the close is the one a row would produce -
    it cannot be used to close a holding whole past the strategy that holds
    it."""
    mmr, rpc = sdk_over(_held_by_a_strategy(_desk(NAN, size), quantity=abs(size)))

    result = mmr.close_position('AMD', quantity=requested, con_id=AMD.con_id, _pos_size=size,
                                _from_positions_report=True)

    assert result.is_success()
    assert [(call.method, call.arguments.get('action'), call.arguments.get('quantity'))
            for call in rpc.changes()] == sent
    assert rpc.sent('get_positions') == []                      # the size handed over is one: nothing more is read


def test_a_zero_handed_over_with_the_marker_is_no_size_either():
    mmr, rpc = sdk_over(_held_by_a_strategy(_desk(NAN, 0.0)))

    result = mmr.close_position('AMD', quantity=5.0, con_id=AMD.con_id, _pos_size=0.0,
                                _from_positions_report=True)

    assert not result.is_success() and result.not_submitted is True
    assert rpc.changes() == [] and rpc.sent('list_strategy_holdings') == []


def test_a_reported_long_is_sold_from_the_report_and_the_reply_says_which_read_the_size_came_from():
    mmr, rpc = sdk_over(_desk(NAN, 11.0))

    result = mmr.close_position('AMD', quantity=5)

    assert result.is_success()
    assert _sent(rpc) == [(AMD.con_id, 'SELL', 5.0, True, None, None)]
    assert any('states no size (nan)' in note and 'the positions read, which reports 11' in note
               for note in result.notes), result.notes


def test_a_reported_short_with_no_quantity_is_closed_whole():
    mmr, rpc = sdk_over(_desk(NAN, -40.0))

    result = mmr.close_position('AMD')

    assert result.is_success()
    assert _sent(rpc) == [(AMD.con_id, 'BUY', 40.0, True, None, None)]
    assert any('the positions read, which reports -40' in note for note in result.notes), result.notes


def test_a_position_behind_a_zero_row_is_closed_and_the_reply_says_which_read_the_size_came_from():
    mmr, rpc = sdk_over(_desk(0.0, 11.0))

    result = mmr.close_position('AMD')

    assert result.is_success()
    assert _sent(rpc) == [(AMD.con_id, 'SELL', 11.0, True, None, None)]
    assert any('the portfolio row reads zero' in note and 'the positions read, which reports 11' in note
               for note in result.notes), result.notes
    assert len(rpc.sent('get_positions')) == 1                  # one more read, once


def test_a_close_handed_whole_to_a_strategy_says_which_read_the_size_came_from_as_well():
    mmr, rpc = sdk_over(_held_by_a_strategy(_desk(0.0, 10.0)))

    result = mmr.close_position('AMD')

    assert result.is_success() and [call.method for call in rpc.changes()] == ['close_strategy_holding']
    assert any('the portfolio row reads zero' in note for note in result.notes), result.notes


@pytest.mark.parametrize(('reported', 'said'), [
    (0.0, 'the positions report reads zero as well'),
    (None, 'the positions report states no finite size for it'),
    (NAN, 'the positions report states no finite size for it'),
    (TimeoutError('RPC get_positions timed out after 30s'), 'the positions report states no finite size for it'),
], ids=repr)
def test_a_zero_row_with_no_size_in_the_positions_read_sends_nothing_and_says_what_each_read_answered(reported, said):
    mmr, rpc = sdk_over(_desk(0.0, reported))

    result = mmr.close_position('AMD', quantity=5)

    assert not result.is_success() and result.not_submitted is True
    assert result.error.startswith('Position for AMD is zero')          # the words it had
    assert 'the portfolio summary reads zero' in result.error and said in result.error
    assert result.error.endswith('Nothing was sent.') and rpc.changes() == []


@pytest.mark.parametrize('size', [NAN, math.inf, -math.inf, 'eleven', [11.0], 0.0, -0.0], ids=repr)
def test_a_size_handed_over_by_the_caller_that_is_no_size_is_not_believed_and_the_positions_read_is_asked(size):
    """``_pos_size`` is what `mmr close` hands over. One that is no finite
    number, or zero, is not a size: the positions read is asked - here it shows
    a long of 11, where the size handed over would have been read as a short
    (NaN: BUY 5) or as nothing to close."""
    mmr, rpc = sdk_over(_desk(11.0, 11.0))

    result = mmr.close_position('AMD', quantity=5, con_id=AMD.con_id, _pos_size=size)

    assert result.is_success()
    assert _sent(rpc) == [(AMD.con_id, 'SELL', 5.0, True, None, None)]


@pytest.mark.parametrize('size', [NAN, math.inf, 'eleven', [11.0], 0.0], ids=repr)
def test_a_size_handed_over_that_is_no_size_sends_nothing_when_the_positions_read_states_none(size):
    mmr, rpc = sdk_over(_desk(11.0, None))

    result = mmr.close_position('AMD', quantity=5, con_id=AMD.con_id, _pos_size=size)

    assert not result.is_success() and result.not_submitted is True
    assert 'Nothing was sent' in result.error and rpc.changes() == []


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
    (0.0, 'the positions report says 0'),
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
    assert reply['message'].endswith('Nothing was sent.')
    assert rpc.changes() == []


@pytest.mark.parametrize(('reported', 'said'), [
    (0.0, 'the positions report reads zero'),
    (-0.0, 'the positions report reads zero'),
    (None, 'the positions report lists no such position'),
    (NAN, 'the positions report says nan'),
    (TimeoutError('RPC get_positions timed out after 30s'),
     'the positions report could not be read (TimeoutError: RPC get_positions timed out after 30s)'),
], ids=repr)
def test_the_command_line_keeps_its_words_for_a_zero_row_and_adds_what_each_read_answered(reported, said, capsys):
    mmr, rpc = sdk_over(_desk(0.0, reported))

    run_cli(mmr, ['close', 'AMD', '--yes'])

    reply = _reply(capsys)
    assert reply['success'] is False
    assert 'AMD: no open position — nothing to close' in reply['message']
    assert 'the portfolio row reads zero' in reply['message'] and said in reply['message']
    assert rpc.changes() == [] and len(rpc.sent('get_positions')) == 1


def test_the_command_line_with_no_row_in_either_read_keeps_its_words_and_says_so(capsys):
    desk = _desk(11.0, None, in_summary=False)
    mmr, rpc = sdk_over(desk)

    run_cli(mmr, ['close', 'AMD', '--yes'])

    message = _reply(capsys)['message']
    assert 'AMD: no open position — nothing to close' in message
    assert 'the portfolio summary lists no such position' in message
    assert 'the positions report lists no such position' in message and rpc.changes() == []


@pytest.mark.parametrize(('summary', 'reported', 'row_said'), [
    (0.0, 11.0, 'the portfolio row reads zero'),
    (NAN, 11.0, 'the portfolio row states no size (nan)'),
    (0.0, -40.0, 'the portfolio row reads zero'),
], ids=str)
def test_the_command_line_says_which_read_the_size_came_from(summary, reported, row_said, capsys):
    """In its JSON reply (``notes``), and on a screen in one line printed before
    the confirmation is asked."""
    mmr, rpc = sdk_over(_desk(summary, reported))

    run_cli(mmr, ['close', 'AMD', '--yes'])

    reply = _reply(capsys)
    line = f'AMD: {row_said}; side and size are taken from the positions read, which reports {reported:g}'
    assert reply['success'] is True and line in reply['notes']
    assert _sent(rpc) == [(AMD.con_id, 'SELL' if reported > 0 else 'BUY', abs(reported), True, None, None)]

    mmr, rpc = sdk_over(_desk(summary, reported))
    run_cli(mmr, ['close', 'AMD', '--yes'], json_mode=False)
    screen = ' '.join(capsys.readouterr().out.split())
    assert screen.count(line) == 1 and screen.index(line) < screen.index('submitted')      # once, not as a note again
    assert len(rpc.changes()) == 1


def test_the_command_line_says_nothing_of_the_kind_for_a_row_that_states_its_size(capsys):
    mmr, rpc = sdk_over(_desk(11.0, -11.0))

    run_cli(mmr, ['close', 'AMD', '--yes'])

    reply = _reply(capsys)
    assert reply['success'] is True and 'positions read' not in json.dumps(reply)
    assert _sent(rpc) == [(AMD.con_id, 'SELL', 11.0, True, None, None)] and rpc.sent('get_positions') == []


# --------------------------------------------------------------------------- ... also when the close fails

def _refused(words):
    def place_order_simple(**_):
        return SuccessFail.fail(error=words)
    return place_order_simple


def _not_answered(**_):
    raise TimeoutError('RPC place_order_simple timed out after 30s')


# how the close ends -> the words of that ending the reply must still carry
ENDINGS = {
    'the server defers it': (
        _refused('DEFERRED: a working reduction of 11 is owned elsewhere'),
        'DEFERRED: a working reduction of 11 is owned elsewhere'),
    # the server's own read, under its order lock, finds nothing to reduce: the
    # positions read this client believed was a remembered one
    # Adapted at integration (batch 14) for fix unit C71 (BUG-238): a close that sent nothing
    # because nothing is held is said in a close's own terms (the SDK's ``nothing_to_close``) -
    # one sentence now stands between "nothing was sent." and the trader's answer. Before C71
    # this read 'nothing was sent. The trader answered: no share of this order reduces the
    # position held now'. The trader's words are still the end of it.
    'the server finds no position': (
        _refused('no share of this order reduces the position held now'),
        "nothing was sent. The 11 that were listed are not confirmed by the trader's own read of the position "
        "(compare `mmr positions`); with nothing held, an order for them would open the other side - it is not "
        "a trade to put through a proposal. The trader answered: no share of this order reduces the position "
        "held now"),
    'the order is not answered': (
        _not_answered,
        'UNKNOWN: close SELL 11 AMD: RPC place_order_simple timed out after 30s; the order MAY have been placed'),
}

ROWS_THAT_STATE_NO_SIZE = [(0.0, 'the portfolio row reads zero'), (NAN, 'the portfolio row states no size (nan)')]


def _desk_whose_close_ends_in(ending, summary, reported=11.0):
    desk = _desk(summary, reported)
    desk.place_order_simple = ENDINGS[ending][0]
    return desk


@pytest.mark.parametrize('ending', ENDINGS)
@pytest.mark.parametrize(('summary', 'row_said'), ROWS_THAT_STATE_NO_SIZE, ids=str)
def test_a_close_from_the_positions_read_that_fails_says_what_the_server_said_and_which_read_the_size_came_from(
        ending, summary, row_said, capsys):
    """With ``--json`` the reply is the only place the command can say that the
    SELL 11 it asked for was sized from the positions read, and a failed close
    is where it matters most: "the server finds no position" beside "the
    positions read reports 11" is the remembered position of state C4. The
    failure keeps the server's words (or the transport's) and adds the read."""
    mmr, rpc = sdk_over(_desk_whose_close_ends_in(ending, summary))

    run_cli(mmr, ['close', 'AMD', '--yes'])

    reply = json.loads(capsys.readouterr().out)                 # the whole of stdout: one document
    assert reply['success'] is False
    assert reply['message'].startswith('Close AMD: failed — ')
    assert ENDINGS[ending][1] in reply['message']
    assert (f'(AMD: {row_said}; side and size are taken from the positions read, which reports 11)'
            in reply['message'])
    assert _sent(rpc) == [(AMD.con_id, 'SELL', 11.0, True, None, None)]     # asked once, as a close that succeeds is


@pytest.mark.parametrize('ending', ENDINGS)
def test_a_failed_close_of_a_row_that_states_its_size_says_nothing_about_the_positions_read(ending, capsys):
    """The control: the failure's words are the server's alone when the size was
    the portfolio row's."""
    mmr, rpc = sdk_over(_desk_whose_close_ends_in(ending, 11.0, reported=-11.0))

    run_cli(mmr, ['close', 'AMD', '--yes'])

    reply = json.loads(capsys.readouterr().out)
    assert reply['success'] is False and ENDINGS[ending][1] in reply['message']
    assert 'positions read' not in reply['message'] and rpc.sent('get_positions') == []


@pytest.mark.parametrize('ending', ENDINGS)
@pytest.mark.parametrize(('summary', 'row_said'), ROWS_THAT_STATE_NO_SIZE, ids=str)
def test_on_a_screen_a_failed_close_says_which_read_the_size_came_from_once_before_the_failure(
        ending, summary, row_said, capsys):
    """Without ``--json`` the line is printed before the confirmation, so the
    failure that follows does not repeat it."""
    mmr, rpc = sdk_over(_desk_whose_close_ends_in(ending, summary))

    run_cli(mmr, ['close', 'AMD', '--yes'], json_mode=False)

    screen = ' '.join(capsys.readouterr().out.split())
    line = f'AMD: {row_said}; side and size are taken from the positions read, which reports 11'
    assert screen.count(line) == 1 and screen.count('positions read') == 1
    assert screen.index(line) < screen.index('Close AMD: failed — ')
    assert ENDINGS[ending][1] in screen
    assert len(rpc.changes()) == 1


@pytest.mark.parametrize(('summary', 'reported', 'ending', 'success'), [
    (0.0, 11.0, None, True),                                    # closed from the positions read
    (NAN, 11.0, None, True),
    (0.0, -40.0, None, True),
    (0.0, 11.0, 'the server defers it', False),                 # ... and the same close, refused
    (NAN, 11.0, 'the order is not answered', False),
    (0.0, None, None, False),                                   # neither read states a size
    (NAN, 0.0, None, False),
], ids=str)
def test_json_close_from_the_positions_read_says_it_once_inside_one_json_document(
        summary, reported, ending, success, capsys):
    """`mmr --json close` is read by a program. The line a screen gets before
    the confirmation ("... side and size are taken from the positions read")
    is not printed with ``--json`` - not on stdout, which is one JSON document
    and nothing else, and not on stderr either (where the dispatcher sends
    what the console prints under ``--json``): it is INSIDE the document, once
    - ``notes`` of a close that was sent, the message of one that failed."""
    desk = _desk(summary, reported)
    if ending is not None:
        desk.place_order_simple = ENDINGS[ending][0]
    mmr, _ = sdk_over(desk)

    run_cli(mmr, ['close', 'AMD', '--yes'])

    printed = capsys.readouterr()
    assert printed.out.lstrip().startswith('{'), printed.out
    reply = json.loads(printed.out)                             # raises on anything before or after the document
    assert reply['success'] is success
    assert 'positions read' not in ' '.join(printed.err.split()), printed.err      # (a console wraps its lines)
    said = json.dumps(reply).count('side and size are taken from the positions read')
    assert said == (1 if reported in (11.0, -40.0) else 0)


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


def test_quantity_zero_is_no_quantity_so_an_unreadable_short_is_closed_whole(capsys):
    """`--quantity 0` means the whole position, as it always did - and the
    whole position is what the positions read reports (decision 11)."""
    mmr, rpc = sdk_over(_desk(NAN, -40.0))

    run_cli(mmr, ['close', 'AMD', '--quantity', '0', '--yes'])

    assert _reply(capsys)['success'] is True
    assert _sent(rpc) == [(AMD.con_id, 'BUY', 40.0, True, None, None)]


# --------------------------------------------------------------------------- close-all-positions does not ask

@pytest.mark.parametrize('summary', [NAN, math.inf], ids=repr)
def test_close_all_sends_nothing_for_a_row_with_no_size_and_names_the_command_that_closes_it(summary, capsys):
    """The positions read reports a long of 11 behind the row. `close AMD`
    would close it; this command lists the row as unreadable, hands it to
    nobody and says how to close it. (SHOP, beside it, is closed.)"""
    mmr, rpc = sdk_over(_desk(summary, 11.0))

    run_cli(mmr, ['close-all-positions', '--yes'], json_mode=False)

    screen = ' '.join(capsys.readouterr().out.split())
    assert [(call.con_id, call['action'], call['quantity']) for call in rpc.sent('place_order_simple')] == [
        (SHOP.con_id, 'BUY', 40.0)]
    assert rpc.sent('get_positions') == []
    assert 'this command will not close it; close it with `mmr close AMD`' in screen
    assert 'no order was built for it - close it with `mmr close AMD`' in screen


def test_close_all_skips_a_zero_row_as_it_did_and_does_not_ask_the_positions_read(capsys):
    mmr, rpc = sdk_over(_desk(0.0, 11.0))

    run_cli(mmr, ['close-all-positions', '--yes'], json_mode=False)

    assert [(call.con_id, call['action'], call['quantity']) for call in rpc.sent('place_order_simple')] == [
        (SHOP.con_id, 'BUY', 40.0)]
    assert rpc.sent('get_positions') == []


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


@pytest.mark.parametrize('size, side', [(11, 'SELL'), (-11, 'BUY')])
@pytest.mark.parametrize('empty', [True, False])
@pytest.mark.parametrize('pin', [True, False])
def test_sdk_closes_position_before_first_portfolio_mark(size, side, empty, pin):
    mmr, rpc = sdk_over(_desk(size, size, in_summary=False))
    if empty:
        import pandas as pd
        mmr.portfolio = lambda: pd.DataFrame()
    reply = mmr.close_position('AMD', quantity=20, con_id=AMD.con_id if pin else None)
    assert reply.is_success(), reply.error
    assert _sent(rpc) == [(AMD.con_id, side, 11.0, True, None, None)]


def test_no_first_portfolio_mark_is_not_permission_to_guess_the_listing():
    import pandas as pd
    desk = Desk(holdings=[Holding(BHP_ASX, -340, 40.), Holding(BHP_ADR, 60, 55.)])
    mmr, rpc = sdk_over(desk)
    mmr.portfolio = lambda: pd.DataFrame()
    for pin in (None, AMD.con_id):
        refusal = mmr.close_position('BHP', con_id=pin)
        assert refusal.not_submitted and not refusal.is_success()
    assert _sent(rpc) == []
