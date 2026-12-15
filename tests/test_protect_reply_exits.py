"""No exit changed when `protect` learned to say what the positions read lists (fix unit C72, BUG-288).

The change is in ONE branch of ``mmr_cli._handle_protect`` - the one that had no size to place and
returned after printing "no open position found". It now makes one more READ there and prints
another sentence; it sends nothing, as before. This file holds that at the broker, in the two
states the new sentence is said in:

    no row      100 AUDIT are held and in the positions read; the portfolio summary has no row
                for them (IB has reported the position and not yet valued it)
    a flat row  the same, and the summary still lists the last, zero, mark of an earlier AUDIT

In each, the exits an operator can send - a plain close, a partial close, a close beside a working
stop, the reduction half of an order that crosses the position, the close of a strategy's holding,
the stop itself with the size typed - are sent through the real stack (the CLI, ``MMR``,
``TraderServiceApi``, ``Trader`` with its journal, splitter, chokepoint and reduction coordination,
ib_async's ``IB``: tests/test_stale_portfolio_row_at_the_broker.py says what is real), each of them
alone and again AFTER a `protect` that took the changed branch. ``AT_THE_BROKER`` is what reached
the broker on the tree before the change (86d7be21: the same steps were run there, with that tree's
``mmr_cli.py``, and the two records were compared byte for byte); the test fails on any
difference - a frame, its order, what the server called it, what is left working.
"""
import pytest

from test_stale_portfolio_row_at_the_broker import AUDIT, ME, _observe

NO_ROW = dict(held=100, cache=[])
A_FLAT_ROW = dict(held=100, cache=[(ME, AUDIT, '0', 10.0)])
STATES = {'no row': NO_ROW, 'a flat row': A_FLAT_ROW}

THE_CHANGED_BRANCH = 'protect AUDIT --stop 8'               # no size in the summary, none typed
THE_STOP = 'protect AUDIT --stop 8 --quantity 100 --force'  # the command the new reply names

EXITS = {
    'a plain close': dict(steps=['close AUDIT --yes']),
    'a partial close': dict(steps=['close AUDIT --quantity 30 --yes']),
    'the stop, with its size typed': dict(steps=[THE_STOP]),
    'a close beside a working stop': dict(steps=[THE_STOP, 'close AUDIT --yes']),
    'the reduction half of a crossing order': dict(steps=['sell AUDIT --market --quantity 150']),
    "a strategy's close": dict(steps=['close AUDIT --yes'],
                               strategy_holdings=[{'strategy': 'orb_x', 'conid': AUDIT.conId, 'quantity': 100.0}]),
}

# What reached the broker, per state and exit, on the tree BEFORE the change: (frames with what
# the server called each, the order-changing RPC calls, holdings handed to a strategy, what is
# left working). The same whether or not `protect AUDIT --stop 8` was typed first.
_THE_STOP_WORKING = (['STP SELL 100 AUDIT stop 8 GTC [exit]'],
                     [('place_standalone_order', 'SELL', 100.0)], [],
                     [('AUDIT', 'STP', 'SELL', 100.0, 'Submitted')])
_THE_CROSSING_ORDER = (['MKT SELL 100 AUDIT DAY for global [exit]', 'MKT SELL 50 AUDIT DAY for global [opening]'],
                       [('place_order_simple', 'SELL', 150.0)], [],
                       [('AUDIT', 'MKT', 'SELL', 50.0, 'Submitted'), ('AUDIT', 'MKT', 'SELL', 100.0, 'Submitted')])
# Adapted at integration (batch 14). On C72's own base (86d7be21) `close AUDIT` beside a flat row
# found that row, answered "nothing to close" and sent nothing, and the four close cells of 'a
# flat row' below were ([], [], [], []) - "the summary's defect (BUG-23's family, decisions 6 and
# 11), recorded here as found, not endorsed". The trunk has that defect's repair, fix unit D64
# (decision 11; BUG-23, BUG-24): `close` takes its side and size from the positions read when
# the portfolio row reads zero. So beside a flat row each close is now the close it is with no
# row - sent - and the cells say so. What this file is for is unchanged and is asserted for
# every cell: a `protect` before the exit changes nothing of it.
AT_THE_BROKER = {
    'no row': {
        'a plain close': (['MKT SELL 100 AUDIT DAY for global [exit]'],
                          [('place_order_simple', 'SELL', 100.0)], [],
                          [('AUDIT', 'MKT', 'SELL', 100.0, 'Submitted')]),
        'a partial close': (['MKT SELL 30 AUDIT DAY for global [exit]'],
                            [('place_order_simple', 'SELL', 30.0)], [],
                            [('AUDIT', 'MKT', 'SELL', 30.0, 'Submitted')]),
        'the stop, with its size typed': _THE_STOP_WORKING,
        'a close beside a working stop': (
            ['STP SELL 100 AUDIT stop 8 GTC [exit]', 'cancel 0', 'MKT SELL 100 AUDIT DAY for global [exit]'],
            [('place_standalone_order', 'SELL', 100.0), ('place_order_simple', 'SELL', 100.0)], [],
            [('AUDIT', 'MKT', 'SELL', 100.0, 'Submitted')]),
        'the reduction half of a crossing order': _THE_CROSSING_ORDER,
        "a strategy's close": ([], [('close_strategy_holding', None, None)], [('orb_x', 100)], []),
    },
    'a flat row': {                                                 # the closes: as with no row (D64, above)
        'a plain close': (['MKT SELL 100 AUDIT DAY for global [exit]'],
                          [('place_order_simple', 'SELL', 100.0)], [],
                          [('AUDIT', 'MKT', 'SELL', 100.0, 'Submitted')]),
        'a partial close': (['MKT SELL 30 AUDIT DAY for global [exit]'],
                            [('place_order_simple', 'SELL', 30.0)], [],
                            [('AUDIT', 'MKT', 'SELL', 30.0, 'Submitted')]),
        'the stop, with its size typed': _THE_STOP_WORKING,
        'a close beside a working stop': (
            ['STP SELL 100 AUDIT stop 8 GTC [exit]', 'cancel 0', 'MKT SELL 100 AUDIT DAY for global [exit]'],
            [('place_standalone_order', 'SELL', 100.0), ('place_order_simple', 'SELL', 100.0)], [],
            [('AUDIT', 'MKT', 'SELL', 100.0, 'Submitted')]),
        'the reduction half of a crossing order': _THE_CROSSING_ORDER,
        "a strategy's close": ([], [('close_strategy_holding', None, None)], [('orb_x', 100)], []),
    },
}


def _at_the_broker(seen):
    return (seen.sent, seen.calls, seen.handed, seen.working)


@pytest.mark.asyncio
@pytest.mark.parametrize('exit_', list(EXITS))
@pytest.mark.parametrize('state', list(STATES))
async def test_the_exit_is_what_it_was_and_a_protect_before_it_changes_nothing(tmp_path, state, exit_):
    alone = await _observe(tmp_path / 'alone', STATES[state], **EXITS[exit_])
    steps = [THE_CHANGED_BRANCH] + EXITS[exit_]['steps']
    after = await _observe(tmp_path / 'after', STATES[state], **{**EXITS[exit_], 'steps': steps})

    assert alone.held == [('AUDIT', 100.0)]
    assert alone.listed == ([] if state == 'no row' else [(ME, 'AUDIT', 0.0)])
    # the `protect` that took the changed branch: nothing sent, a failure, and one more read
    assert after.replies[0]['success'] is False
    assert 'the positions read lists 100 AUDIT long (conId 100)' in after.replies[0]['message']
    assert after.read[:2] == ['get_portfolio_summary', 'get_positions']
    # ... and the exit after it is the exit without it
    assert _at_the_broker(after) == _at_the_broker(alone)
    assert _at_the_broker(alone) == AT_THE_BROKER[state][exit_]
    assert [reply['success'] for reply in after.replies[1:]] == [reply['success'] for reply in alone.replies]


@pytest.mark.asyncio
@pytest.mark.parametrize('state', list(STATES))
async def test_the_changed_branch_sends_nothing_and_cancels_nothing(tmp_path, state):
    """Beside a working stop as well: the stop is still working after a `protect` that had no size."""
    seen = await _observe(tmp_path, STATES[state], [THE_STOP, THE_CHANGED_BRANCH, THE_CHANGED_BRANCH + ' --force'])
    assert seen.sent == ['STP SELL 100 AUDIT stop 8 GTC [exit]']
    assert seen.calls == [('place_standalone_order', 'SELL', 100.0)]
    assert seen.working == [('AUDIT', 'STP', 'SELL', 100.0, 'Submitted')]
    assert [reply['success'] for reply in seen.replies] == [True, False, False]
