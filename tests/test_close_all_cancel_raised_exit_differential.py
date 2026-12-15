"""`close-all-positions` and a cancel-all that RAISES (decision 5b, fix unit D77): the
differential of exits.

The owner's answer: "Go on and report: carry on to the closes, report the step that raised,
name orders left working". The question as it was put added that "orders that cancel left
working, resting opening orders included, stay working while the positions are closed".

The system's first rule is that an exit is never refusable, so this file sends exits - a plain
close, a partial close, a close beside a working stop, the reduction half of a position-crossing
`sell`, a strategy's holding closed through `close`, and `close-all-positions` over a long, a
short, a position with a working stop, a holding a strategy owns and a position beside a
resting opening order - in the state that stands still (the cancel-all ANSWERS) and in the two
states the change is about:

* ``never arrived`` - the cancel-all raised and the service never had the request: every
  working order still works;
* ``reply lost`` - the service cancelled every working order of this trader and the reply did
  not come back: the client's call raised all the same.

Through the real stack: the CLI parser and dispatcher, ``MMR``, the RPC handlers, ``Trader``
(durable intent journal, splitter, risk gate, chokepoint, reduction coordination, its own
cancel-all), the event store and ib_async's ``IB``. What reached the broker is every
``PlaceOrderRequest`` and every cancel written to the socket, each order with what the SERVER
called it (the ``exit_class`` stamp of its ``ORDER_SUBMITTED`` event):

    'MKT SELL 100 AUDIT DAY for global [exit]'      'cancel 0'  (of the first order placed)

``BEFORE`` is what the tree before the unit sends (recorded on df66fceb, the unit's base); this
file uses nothing the unit added and passes there against that column, cell for cell.
``DECIDED`` lists the cells that differ on a tree whose close-all goes on, each with the
sentence that accepts it. Passing on both trees is the differential; a difference that is not
listed fails here.

What the table says:

* No cell differs while the cancel-all answers, and none of `close` or `sell` in any state:
  they ask for no cancel-all.
* ``never arrived``: where nothing was sent, the close of every position is - and with it what
  a close always brings: the caller's own working stop on the instrument is displaced by the
  close (the server's reduction coordination, as for a plain `mmr close`), a strategy's holding
  is handed to its executor. A resting OPENING order is not touched: it stays working, and the
  command names it.
* ``reply lost``: before, the stop had been cancelled and NO close followed - the position was
  left open and unprotected. Now the close follows.
* No cell loses an order, and no cancel is added that the answered flow does not make.
"""
import asyncio
import contextlib
import io
import json
import os

import pytest

import trader.mmr_cli as cli
from command_harness import run_cli
from ib_boundary_harness import close_trader
from test_close_from_positions_read_exit_differential import A_STRATEGY_HOLDS_40, OUR_100, OUR_SHORT, _the_world
from test_open_order_count_and_exits import _traffic
from test_stale_portfolio_row_at_the_broker import LISTINGS, XOM, _LoopRpc, _sdk, _sent, _Service
from trader.common.ib_compat import new_limit_order

# Which tree is this? The one whose close-all names the orders left working.
DECIDED_TREE = hasattr(cli, '_report_orders_left_working')

ANSWERS, NEVER_ARRIVED, REPLY_LOST = 'the cancel-all answers', 'never arrived', 'reply lost'
STATES = (ANSWERS, NEVER_ARRIVED, REPLY_LOST)


class _CancelAll(_LoopRpc):
    """The client of one command, whose ``cancel_all`` call ends as ``how`` says."""

    def __init__(self, server, loop, how):
        super().__init__(server, loop)
        self.how = how

    def invoke(self, method, args, kwargs):
        if method == 'cancel_all' and self.how != ANSWERS:
            if self.how == REPLY_LOST:
                super().invoke(method, args, kwargs)        # the service did its work; the reply is lost
            raise TimeoutError('RPC cancel_all timed out after 5s; outcome UNKNOWN')
        return super().invoke(method, args, kwargs)


def _a_resting_opening_order(trader, ib, gateway):
    """A BUY limit for another instrument, placed by this trader's own API client and working:
    an OPENING order, which no close displaces."""
    trade = ib.placeOrder(XOM, new_limit_order('BUY', 10, 5.0, account=trader.ib_account, tif='GTC'))
    gateway.accept(trade.order.orderId, 'Submitted')


def _case(held, cache, steps, strategy_holdings=()):
    return dict(held=held, cache=cache, steps=steps, strategy_holdings=strategy_holdings)


CASES = {
    # ---- exits that ask for no cancel-all
    'a plain close': _case(100, [OUR_100], ['close AUDIT --yes']),
    'a partial close': _case(100, [OUR_100], ['close AUDIT --quantity 40 --yes']),
    'a close beside a working stop': _case(100, [OUR_100], ['protect AUDIT --stop 8', 'close AUDIT --yes']),
    'the reduction half of a position-crossing sell': _case(100, [OUR_100], ['sell AUDIT --quantity 150 --market']),
    'a close of which a strategy holds 40': _case(100, [OUR_100], ['close AUDIT --yes'], A_STRATEGY_HOLDS_40),
    # ---- the liquidation
    'close-all: a long': _case(100, [OUR_100], ['close-all-positions --yes']),
    'close-all: a short': _case(-50, [OUR_SHORT], ['close-all-positions --yes']),
    'close-all beside a working stop': _case(100, [OUR_100], ['protect AUDIT --stop 8', 'close-all-positions --yes']),
    'close-all of which a strategy holds 40': _case(100, [OUR_100], ['close-all-positions --yes'],
                                                    A_STRATEGY_HOLDS_40),
    'close-all beside a resting opening order': _case(
        100, [OUR_100], [_a_resting_opening_order, 'close-all-positions --yes']),
    'close-all beside a working stop and a resting opening order': _case(
        100, [OUR_100], ['protect AUDIT --stop 8', _a_resting_opening_order, 'close-all-positions --yes']),
}


async def _at_the_broker(directory, case, how, replies=None) -> dict:
    """``replies``: a list that receives each command's own JSON reply (None when it printed none)."""
    spec = CASES[case]
    trader, api, ib, gateway = await _the_world(directory, held=spec['held'], cache=spec['cache'])
    try:
        service = _Service(api, trader, LISTINGS, spec['strategy_holdings'])
        start = len(gateway.sent)
        for step in spec['steps']:
            if callable(step):
                step(trader, ib, gateway)
                for _ in range(3):
                    await asyncio.sleep(0)
                continue
            rpc = _CancelAll(service, asyncio.get_running_loop(), how)      # one command, one client
            rpc._has_read = step.startswith('sell')         # `sell` reads no position
            mmr = _sdk(rpc, directory)
            printed = io.StringIO()

            def run(argv=step, mmr=mmr, printed=printed):
                with contextlib.redirect_stdout(printed):
                    run_cli(mmr, argv.split())
            await asyncio.to_thread(run)
            if replies is not None:
                documents = [line for line in printed.getvalue().splitlines() if line.startswith('{')]
                replies.append(json.loads(documents[-1]) if documents else None)
            for _ in range(3):
                await asyncio.sleep(0)                      # let the gateway answer what was just sent
        return {'sent': _sent(trader, _traffic(gateway, start)),
                'handed': [list(pair) for pair in service.handed_to_a_strategy]}
    finally:
        close_trader(trader)


# --------------------------------------------------------------------------
# The table
# --------------------------------------------------------------------------

STOP = 'STP SELL 100 AUDIT stop 8 GTC [exit]'
CLOSE_100 = 'MKT SELL 100 AUDIT DAY for global [exit]'
SELL_40 = 'MKT SELL 40 AUDIT DAY for global [exit]'
SELL_60 = 'MKT SELL 60 AUDIT DAY for global [exit]'
COVER_50 = 'MKT BUY 50 AUDIT DAY for global [exit]'
OPENING_50 = 'MKT SELL 50 AUDIT DAY for global [opening]'
XOM_BID = 'LMT BUY 10 XOM GTC [no ORDER_SUBMITTED event]'      # placed at the broker directly: no MMR intent
ORB_X = [['orb_x', 100]]


def _cell(sent, handed=()):
    return {'sent': list(sent), 'handed': [list(pair) for pair in handed]}


def _in_every_state(sent, handed=()):
    return {how: _cell(sent, handed) for how in STATES}


# What the tree BEFORE the unit sends (recorded on df66fceb; this file passes there).
BEFORE = {
    'a plain close': _in_every_state([CLOSE_100]),
    'a partial close': _in_every_state([SELL_40]),
    'a close beside a working stop': _in_every_state([STOP, 'cancel 0', CLOSE_100]),
    'the reduction half of a position-crossing sell': _in_every_state([CLOSE_100, OPENING_50]),
    'a close of which a strategy holds 40': _in_every_state([SELL_60], ORB_X),
    'close-all: a long': {
        ANSWERS: _cell([CLOSE_100]), NEVER_ARRIVED: _cell([]), REPLY_LOST: _cell([])},
    'close-all: a short': {
        ANSWERS: _cell([COVER_50]), NEVER_ARRIVED: _cell([]), REPLY_LOST: _cell([])},
    'close-all beside a working stop': {
        ANSWERS: _cell([STOP, 'cancel 0', CLOSE_100]),
        NEVER_ARRIVED: _cell([STOP]),
        REPLY_LOST: _cell([STOP, 'cancel 0'])},              # the stop cancelled, and no close: open and unprotected
    'close-all of which a strategy holds 40': {
        ANSWERS: _cell([SELL_60], ORB_X), NEVER_ARRIVED: _cell([]), REPLY_LOST: _cell([])},
    'close-all beside a resting opening order': {
        ANSWERS: _cell([XOM_BID, 'cancel 0', CLOSE_100]),
        NEVER_ARRIVED: _cell([XOM_BID]),
        REPLY_LOST: _cell([XOM_BID, 'cancel 0'])},
    'close-all beside a working stop and a resting opening order': {
        ANSWERS: _cell([STOP, XOM_BID, 'cancel 0', 'cancel 1', CLOSE_100]),
        NEVER_ARRIVED: _cell([STOP, XOM_BID]),
        REPLY_LOST: _cell([STOP, XOM_BID, 'cancel 0', 'cancel 1'])},
}

GO_ON = '"carry on to the closes, report the step that raised"'
E1 = f'E1, the cancel-all raised but did cancel everything (its reply was lost): {GO_ON}'
E2 = (f'E2, the cancel-all raised having cancelled nothing: {GO_ON} - per instrument the server decides as for a '
      f'plain `mmr close`: the caller\'s own working exits are cancelled to make room and reported, a strategy\'s '
      f'holding is closed through its executor')
E3 = (f'E3, a resting opening order the cancel-all did not cancel: "orders that cancel left working, resting '
      f'opening orders included, stay working while the positions are closed" - and {GO_ON}')

# Every cell that differs once close-all goes on: (case, state) -> (sent, handed, why).
DECIDED = {
    ('close-all: a long', NEVER_ARRIVED): ([CLOSE_100], [], E2),
    ('close-all: a long', REPLY_LOST): ([CLOSE_100], [], E1),
    ('close-all: a short', NEVER_ARRIVED): ([COVER_50], [], E2),
    ('close-all: a short', REPLY_LOST): ([COVER_50], [], E1),
    ('close-all beside a working stop', NEVER_ARRIVED): ([STOP, 'cancel 0', CLOSE_100], [], E2),
    ('close-all beside a working stop', REPLY_LOST): ([STOP, 'cancel 0', CLOSE_100], [], E1),
    ('close-all of which a strategy holds 40', NEVER_ARRIVED): ([SELL_60], ORB_X, E2),
    ('close-all of which a strategy holds 40', REPLY_LOST): ([SELL_60], ORB_X, E1),
    ('close-all beside a resting opening order', NEVER_ARRIVED): ([XOM_BID, CLOSE_100], [], E3),
    ('close-all beside a resting opening order', REPLY_LOST): ([XOM_BID, 'cancel 0', CLOSE_100], [], E1),
    ('close-all beside a working stop and a resting opening order', NEVER_ARRIVED): (
        [STOP, XOM_BID, 'cancel 0', CLOSE_100], [], E3),
    ('close-all beside a working stop and a resting opening order', REPLY_LOST): (
        [STOP, XOM_BID, 'cancel 0', 'cancel 1', CLOSE_100], [], E1),
}


def _expected(case, how) -> dict:
    if DECIDED_TREE and (case, how) in DECIDED:
        sent, handed, _ = DECIDED[(case, how)]
        return _cell(sent, handed)
    return BEFORE[case][how]


@pytest.mark.asyncio
@pytest.mark.parametrize('how', STATES)
@pytest.mark.parametrize('case', sorted(CASES))
async def test_what_reaches_the_broker(tmp_path, case, how):
    seen = await _at_the_broker(tmp_path, case, how)
    dump = os.environ.get('MMR_EXIT_DIFFERENTIAL_DUMP')
    if dump:
        with open(dump, 'a') as out:
            out.write(json.dumps({'case': case, 'how': how, **seen}) + '\n')
    assert seen == _expected(case, how), (
        f'{case}, {how}: on the tree {"whose close-all goes on" if DECIDED_TREE else "before the unit"}')


def test_the_table_covers_every_case_in_every_state():
    assert set(BEFORE) == set(CASES)
    assert all(set(cells) == set(STATES) for cells in BEFORE.values())
    assert {case for case, _ in DECIDED} <= set(CASES)


def test_no_cell_differs_while_the_cancel_all_answers_and_none_of_a_close_or_a_sell():
    for case, how in DECIDED:
        assert how != ANSWERS and case.startswith('close-all'), (case, how)
    for case in CASES:
        if not case.startswith('close-all'):
            assert BEFORE[case][NEVER_ARRIVED] == BEFORE[case][REPLY_LOST] == BEFORE[case][ANSWERS], case


def test_every_difference_adds_the_closes_and_takes_no_order_away():
    """Over the table itself: in every cell that differs, everything that was sent before is
    still sent, in its order; what is added is ONE order the server stamps an exit and, where
    the caller's own stop still stood on the instrument, its displacement by that close.
    Nothing is added that the server calls an opening, and a resting opening order is never
    cancelled by a command whose cancel-all did not arrive."""
    for (case, how), (sent, handed, why) in DECIDED.items():
        before = BEFORE[case][how]
        assert sent != before['sent'], f'{case}, {how}: listed as a difference and is none'
        assert sent[:len(before['sent'])] == before['sent'], (case, how)
        added = sent[len(before['sent']):]
        closes = [line for line in added if not line.startswith('cancel')]
        assert len(closes) == 1 and closes[0].startswith('MKT ') and closes[0].endswith('[exit]'), (case, how)
        cancels = [line for line in added if line.startswith('cancel')]
        stop_still_stood = STOP in before['sent'] and how == NEVER_ARRIVED
        assert cancels == (['cancel 0'] if stop_still_stood else []), (case, how)
        assert handed == BEFORE[case][ANSWERS]['handed'], (case, how)
        assert why in (E1, E2, E3)


def test_what_goes_on_to_be_sent_is_what_the_answered_flow_sends_but_for_the_orders_it_did_not_cancel():
    """Each decided cell against the same case with an ANSWERING cancel-all: the same close,
    the same hand-over; the only frames missing are cancels of orders no close displaces."""
    for (case, how), (sent, handed, _) in DECIDED.items():
        answered = BEFORE[case][ANSWERS]
        assert [line for line in sent if not line.startswith('cancel')] == \
               [line for line in answered['sent'] if not line.startswith('cancel')], (case, how)
        assert len([line for line in sent if line.startswith('cancel')]) <= \
               len([line for line in answered['sent'] if line.startswith('cancel')]), (case, how)


@pytest.mark.asyncio
@pytest.mark.skipif(not DECIDED_TREE, reason='what close-all SAYS once it goes on after a cancel-all that raised')
async def test_the_resting_opening_order_stays_working_and_is_named_the_displaced_stop_and_the_close_are_not(tmp_path):
    """Through the real service's ``get_trades``: the stop the close displaced has ended, the
    close itself is working (its id came back in its reply) - neither is an order left working.
    The opening order is, and the command says so and exits 1."""
    replies: list = []
    case = 'close-all beside a working stop and a resting opening order'
    seen = await _at_the_broker(tmp_path, case, NEVER_ARRIVED, replies)

    assert seen['sent'] == [STOP, XOM_BID, 'cancel 0', CLOSE_100]
    reply = replies[-1]
    assert reply['success'] is False
    assert 'The cancel-all step raised (TimeoutError) and was not asked for again' in reply['message']
    assert '1 order(s) left working: order ' in reply['message']
    assert ': XOM BUY LMT 10 - Submitted, owner manual' in reply['message']
    assert 'AUDIT' not in reply['message'].split('left working:')[1]


@pytest.mark.asyncio
@pytest.mark.skipif(not DECIDED_TREE, reason='what close-all SAYS once it goes on after a cancel-all that raised')
async def test_when_the_reply_was_lost_nothing_is_left_working_and_the_command_still_exits_1(tmp_path):
    replies: list = []
    seen = await _at_the_broker(tmp_path, 'close-all beside a working stop', REPLY_LOST, replies)

    assert seen['sent'] == [STOP, 'cancel 0', CLOSE_100]
    assert replies[-1]['success'] is False and '0 order(s) left working.' in replies[-1]['message']
