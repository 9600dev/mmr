"""No exit changes because `close` and `close-all-positions` now say what was sent.
(BUG-239, BUG-238, BUG-236, BUG-358; fix unit C71)

The four repairs are reports: the size a close sent, a close's own words for "nothing is
held", a strategy executor's status in the liquidation, and the liquidation's JSON
document. They read the reply of ``MMR.close_position`` and print - on the path every
operator exit takes. So this file sends exits through the real stack - the real CLI
dispatcher, ``trader.sdk.MMR``, the real ``TraderServiceApi`` and ``Trader``, to a gateway
that records every frame - IN THE STATES THE REPAIRS NEWLY REPORT, and states what reaches
the broker: every order frame (type, side, size, time in force, owner, and what the server
called it), every cancel, every RPC call that can place, change or cancel an order, and
every holding handed to a strategy's executor.

The table was measured on the tree BEFORE the unit (f63e06b4) by running this very file
there; it passes unchanged on both. A difference here is a change to an exit, which this
unit must not make.

The exits: a plain close; a partial close; a close whose position shrank between the
command's read and the server's (the reduction half of what has become a position-crossing
order), with proposals required and not; a close beside its own working stop; a strategy's
close (handed to its executor) by `close` and by `close-all-positions`; the liquidation
of a book with a held position and a row that is no longer held, as text and as JSON; and
the close of a row that is no longer held, which sends nothing.
"""
import contextlib
import io

import pytest

from command_harness import run_cli
from test_stale_portfolio_row_at_the_broker import AIG, OUR_AUDIT, STALE_AIG, _observe, reported

LISTED_11 = dict(held=0, cache=[STALE_AIG])                 # 11 AIG listed; what the broker reports is the moment's
HELD_100 = dict(held=100, cache=[OUR_AUDIT])                # 100 AUDIT held and listed
HELD_AND_A_STALE_ROW = dict(held=100, cache=[OUR_AUDIT, STALE_AIG])
A_STRATEGYS = [dict(strategy='orb_audit', conid=100, quantity=100.0, protective_order_id=None)]


def _in_text(argv):
    """The command as a person runs it (no --json)."""
    def step(mmr):
        printed = io.StringIO()
        with contextlib.redirect_stdout(printed), contextlib.redirect_stderr(printed):
            run_cli(mmr, argv.split(), json_mode=False)
    step.__name__ = argv
    return step


def _required(state):
    return dict(state, requirement=True)


SELL_11 = 'MKT SELL 11 AIG DAY for global [exit]'
SELL_100 = 'MKT SELL 100 AUDIT DAY for global [exit]'

# name -> (state, steps, the moment, strategy holdings,
#          the frames at the broker, the order-changing calls, the holdings handed to an executor)
EXITS = {
    'a plain close': (
        LISTED_11, ['close AIG --yes'], reported(AIG, '11'), (),
        [SELL_11], [('place_order_simple', 'SELL', 11.0)], []),
    'a plain close, as text': (
        LISTED_11, [_in_text('close AIG --yes')], reported(AIG, '11'), (),
        [SELL_11], [('place_order_simple', 'SELL', 11.0)], []),
    'a plain close, proposals required': (
        _required(LISTED_11), ['close AIG --yes'], reported(AIG, '11'), (),
        [SELL_11], [('place_order_simple', 'SELL', 11.0)], []),
    'a partial close': (
        LISTED_11, ['close AIG --quantity 4 --yes'], reported(AIG, '11'), (),
        ['MKT SELL 4 AIG DAY for global [exit]'], [('place_order_simple', 'SELL', 4.0)], []),
    'a close whose position shrank to 5: the reduction half': (
        LISTED_11, ['close AIG --yes'], reported(AIG, '5'), (),
        ['MKT SELL 5 AIG DAY for global [exit]'], [('place_order_simple', 'SELL', 11.0)], []),
    'a close whose position shrank to 5, proposals required': (
        _required(LISTED_11), ['close AIG --yes'], reported(AIG, '5'), (),
        ['MKT SELL 5 AIG DAY for global [exit]'], [('place_order_simple', 'SELL', 11.0)], []),
    'a close whose position shrank to 5, as text': (
        LISTED_11, [_in_text('close AIG --yes')], reported(AIG, '5'), (),
        ['MKT SELL 5 AIG DAY for global [exit]'], [('place_order_simple', 'SELL', 11.0)], []),
    'a close beside its own working stop': (
        HELD_100, ['protect AUDIT --stop 8', 'close AUDIT --yes'], None, (),
        ['STP SELL 100 AUDIT stop 8 GTC [exit]', 'cancel 0', SELL_100],
        [('place_standalone_order', 'SELL', 100.0), ('place_order_simple', 'SELL', 100.0)], []),
    "a strategy's close": (
        HELD_100, ['close AUDIT --yes'], None, A_STRATEGYS,
        [], [('close_strategy_holding', None, None)], [('orb_audit', 100)]),
    "a strategy's close, in the liquidation": (
        HELD_100, ['close-all-positions --yes'], None, A_STRATEGYS,
        [], [('cancel_all', None, None), ('close_strategy_holding', None, None)], [('orb_audit', 100)]),
    "a strategy's close, in the liquidation, as text": (
        HELD_100, [_in_text('close-all-positions --yes')], None, A_STRATEGYS,
        [], [('cancel_all', None, None), ('close_strategy_holding', None, None)], [('orb_audit', 100)]),
    'the liquidation of a held position and a row that is not held, as JSON': (
        HELD_AND_A_STALE_ROW, ['close-all-positions --yes'], None, (),
        [SELL_100],
        [('cancel_all', None, None), ('place_order_simple', 'SELL', 100.0), ('place_order_simple', 'SELL', 11.0)], []),
    'the liquidation of a held position and a row that is not held, as text': (
        HELD_AND_A_STALE_ROW, [_in_text('close-all-positions --yes')], None, (),
        [SELL_100],
        [('cancel_all', None, None), ('place_order_simple', 'SELL', 100.0), ('place_order_simple', 'SELL', 11.0)], []),
    'the liquidation beside a working stop, proposals required': (
        _required(HELD_AND_A_STALE_ROW), ['protect AUDIT --stop 8', 'close-all-positions --yes'], None, (),
        ['STP SELL 100 AUDIT stop 8 GTC [exit]', 'cancel 0', SELL_100],
        [('place_standalone_order', 'SELL', 100.0), ('cancel_all', None, None),
         ('place_order_simple', 'SELL', 100.0), ('place_order_simple', 'SELL', 11.0)], []),
    'the close of a row that is not held sends nothing': (
        LISTED_11, ['close AIG --yes'], None, (),
        [], [('place_order_simple', 'SELL', 11.0)], []),
    'the close of a row that is not held, proposals required': (
        _required(LISTED_11), ['close AIG --yes'], None, (),
        [], [('place_order_simple', 'SELL', 11.0)], []),
}


@pytest.mark.asyncio
@pytest.mark.parametrize('name', list(EXITS))
async def test_the_exit_that_reaches_the_broker_is_the_one_it_was(tmp_path, name):
    state, steps, moment, strategy_holdings, sent, calls, handed = EXITS[name]
    seen = await _observe(tmp_path, state, steps, moment=moment, strategy_holdings=strategy_holdings)
    assert seen.sent == sent
    assert seen.calls == calls
    assert seen.handed == handed
