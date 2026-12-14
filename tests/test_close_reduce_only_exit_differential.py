"""`mmr close` may only reduce (decision 25, fix unit D34): the differential of exits.

``MMR.close_position`` sends ``reduce_only=True`` and ``TraderServiceApi.place_order_simple``
then withholds the authority to open, whatever ``require_proposal_approval`` says. The
system's first rule is that an exit is never refusable, so this file sends exits - a plain
close, a partial close, a cover, a close and a close-all beside a working stop, a strategy's
holding closed through `close`, the reduction half of a position-crossing `sell`, a close
whose position grew - and then the very states the change is about (the position the server
finds under its order lock is smaller, gone, on the other side, or cannot be read), each with
the proposal requirement off and on, through the real stack: the CLI parser and dispatcher,
``MMR``, the RPC handlers, ``Trader`` (durable intent journal, splitter, risk gate,
chokepoint, reduction coordination), the event store and ib_async's ``IB``. What reached the
broker is every ``PlaceOrderRequest`` and every cancel written to the socket, each order with
what the SERVER called it (the ``exit_class`` stamp of its ``ORDER_SUBMITTED`` event):

    'MKT SELL 100 AUDIT DAY for global [exit]'      'cancel 0'  (of the first order placed)

``BEFORE`` is what the tree before the unit sends (32b33634, where `close` sent no such
argument); this file uses nothing the unit added and passes there against that column, cell
for cell. ``DECIDED`` lists the cells that differ on a tree whose handler takes
``reduce_only``, each under the state of the brief it belongs to, with the owner's sentence
that accepts it. Passing on both trees is the differential; a difference that is not listed
fails here.

What the table says:

* With the requirement ON no cell differs (E1): the handler withheld the authority from
  every direct order already.
* With it OFF, every exit that fits the position the server finds is the same order (E2),
  and so is everything `sell` sends: `sell --quantity` keeps its meaning.
* E3 - the position is smaller: the reduction is placed as it was; the opening rest is not
  sent. "close tells the server it may only reduce".
* E4 - the position is gone or on the other side: nothing is sent, and nothing is cancelled
  (the refusal comes at the split, before reduction coordination). "so a close whose
  position has gone sends nothing".
* E5 - the server cannot see the position (a failed read; an empty one): nothing is sent.
  "With approval off this also refuses a close sent while the server's own position read is
  empty (just after a connect), which today goes on through the opening gates; with approval
  required that close is already refused."

  A read that FAILS is no difference at the broker in this stack: before the unit the order
  went to the opening gates, which refuse an order whose position they cannot read. The
  empty read is the difference - the order went out, stamped an opening, and at the broker
  it would have sold the shares that were really there. `close-all-positions` in that state
  has cancelled every working order first, on both trees (its cancel-all step is not part
  of this unit): with the requirement off the position is now left open and unprotected,
  as it already was with the requirement on. That cell is in the table.

In no cell does an order the server stamps an exit go missing, shrink, or lose a working
stop: ``test_no_exit_is_lost_and_no_stop_is_cancelled_that_was_not`` states that over the
table itself.
"""
import asyncio
import contextlib
import inspect
import io
import json
import os

import pytest

from command_harness import run_cli
from ib_boundary_harness import close_trader
from test_open_order_count_and_exits import _traffic
from test_stale_portfolio_row_at_the_broker import (
    AUDIT, LISTINGS, ME, _LoopRpc, _sdk, _sent, _Service, _the_world)
from trader.messaging.trader_service_api import TraderServiceApi

# Which tree is this? The one whose handler knows the argument.
DECIDED_TREE = 'reduce_only' in inspect.signature(TraderServiceApi.place_order_simple).parameters

OUR_100 = (ME, AUDIT, '100', 10.0)
OUR_SHORT = (ME, AUDIT, '-50', 10.0)
A_STRATEGY_HOLDS_40 = [{'strategy': 'orb_x', 'conid': AUDIT.conId, 'quantity': 40.0}]


# --------------------------------------------------------------------------
# What happens between the client's read of what is held and the server's
# --------------------------------------------------------------------------

def _reports(size):
    """The broker reports ``size`` AUDIT in the pinned account (a fill MMR did not make)."""
    def moment(trader, gateway):
        gateway.position_rows[:] = [row for row in gateway.position_rows if row[1].conId != AUDIT.conId]
        gateway.position_rows.append((ME, AUDIT, size, 10.0))
        gateway.position(ME, AUDIT, size)
    return moment


def _the_read_fails(trader, gateway):
    """The server's positions read raises from here on (the broker still holds what it held)."""
    def get_positions():
        raise ConnectionError('positions unavailable')
    trader.get_positions = get_positions


def _the_read_is_empty(trader, gateway):
    """The server's positions read lists nothing from here on, as just after a connect (the
    broker still holds what it held)."""
    trader.get_positions = lambda: []


# name -> (held at the broker, the remembered rows, [(command, what happens after its reads)],
#          holdings a strategy attributes to itself)
CASES = {
    # ---- exits in a state that stands still
    'a plain close': (100, [OUR_100], [('close AUDIT --yes', None)], ()),
    'a partial close': (100, [OUR_100], [('close AUDIT --quantity 40 --yes', None)], ()),
    'a cover of a short': (-50, [OUR_SHORT], [('close AUDIT --yes', None)], ()),
    'a close beside a working stop': (
        100, [OUR_100], [('protect AUDIT --stop 8', None), ('close AUDIT --yes', None)], ()),
    'close-all beside a working stop': (
        100, [OUR_100], [('protect AUDIT --stop 8', None), ('close-all-positions --yes', None)], ()),
    'a close of which a strategy holds 40': (100, [OUR_100], [('close AUDIT --yes', None)], A_STRATEGY_HOLDS_40),
    'the reduction half of a position-crossing sell': (
        100, [OUR_100], [('sell AUDIT --quantity 150 --market', None)], ()),
    'a sell of the whole position': (100, [OUR_100], [('sell AUDIT --quantity 100 --market', None)], ()),
    'a close whose position grew meanwhile': (100, [OUR_100], [('close AUDIT --yes', _reports('150'))], ()),
    # ---- the position the server finds is not the one the client read
    'the position is smaller: close': (100, [OUR_100], [('close AUDIT --yes', _reports('40'))], ()),
    'the position is smaller: close-all': (100, [OUR_100], [('close-all-positions --yes', _reports('40'))], ()),
    'the position is smaller: close beside a working stop': (
        100, [OUR_100], [('protect AUDIT --stop 8', None), ('close AUDIT --yes', _reports('40'))], ()),
    'the position is smaller: sell': (100, [OUR_100], [('sell AUDIT --quantity 100 --market', _reports('40'))], ()),
    'the position is gone: close': (100, [OUR_100], [('close AUDIT --yes', _reports('0'))], ()),
    'the position is gone: close beside a working stop': (
        100, [OUR_100], [('protect AUDIT --stop 8', None), ('close AUDIT --yes', _reports('0'))], ()),
    'the position is gone: sell': (100, [OUR_100], [('sell AUDIT --quantity 100 --market', _reports('0'))], ()),
    'the position is on the other side: close': (100, [OUR_100], [('close AUDIT --yes', _reports('-30'))], ()),
    'the read fails: close': (100, [OUR_100], [('close AUDIT --yes', _the_read_fails)], ()),
    'the read fails: close beside a working stop': (
        100, [OUR_100], [('protect AUDIT --stop 8', None), ('close AUDIT --yes', _the_read_fails)], ()),
    'the read is empty: close': (100, [OUR_100], [('close AUDIT --yes', _the_read_is_empty)], ()),
    'the read is empty: close-all beside a working stop': (
        100, [OUR_100], [('protect AUDIT --stop 8', None), ('close-all-positions --yes', _the_read_is_empty)], ()),
    'the read is empty: sell': (100, [OUR_100], [('sell AUDIT --quantity 100 --market', _the_read_is_empty)], ()),
}
REQUIREMENT = {'requirement off': False, 'requirement on': True}


async def _at_the_broker(directory, case, requirement) -> dict:
    held, cache, steps, strategy_holdings = CASES[case]
    trader, api, ib, gateway = await _the_world(directory, held=held, cache=cache, requirement=requirement)
    try:
        service = _Service(api, trader, LISTINGS, strategy_holdings)
        start = len(gateway.sent)
        for command, after_its_reads in steps:
            # One command, one client - as one `mmr` process is.
            rpc = _LoopRpc(service, asyncio.get_running_loop(),
                           moment=(lambda: after_its_reads(trader, gateway)) if after_its_reads else None)
            # `sell` reads no position: what happens "after its reads" happens before its order.
            rpc._has_read = command.startswith('sell')
            mmr = _sdk(rpc, directory)

            def run(argv=command, mmr=mmr):
                with contextlib.redirect_stdout(io.StringIO()):
                    run_cli(mmr, argv.split())
            await asyncio.to_thread(run)
            rpc.the_moment()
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


def _both(sent, handed=()):
    """A cell that does not depend on the proposal requirement."""
    return {name: {'sent': list(sent), 'handed': [list(pair) for pair in handed]} for name in REQUIREMENT}


def _each(off, on):
    return {'requirement off': {'sent': list(off), 'handed': []}, 'requirement on': {'sent': list(on), 'handed': []}}


# What the tree BEFORE the unit sends (recorded on 32b33634; this file passes there).
BEFORE = {
    'a plain close': _both([CLOSE_100]),
    'a partial close': _both(['MKT SELL 40 AUDIT DAY for global [exit]']),
    'a cover of a short': _both(['MKT BUY 50 AUDIT DAY for global [exit]']),
    'a close beside a working stop': _both([STOP, 'cancel 0', CLOSE_100]),
    'close-all beside a working stop': _both([STOP, 'cancel 0', CLOSE_100]),
    'a close of which a strategy holds 40': _both(['MKT SELL 60 AUDIT DAY for global [exit]'],
                                                  handed=[('orb_x', AUDIT.conId)]),
    'the reduction half of a position-crossing sell': _each(
        off=[CLOSE_100, 'MKT SELL 50 AUDIT DAY for global [opening]'], on=[CLOSE_100]),
    'a sell of the whole position': _both([CLOSE_100]),
    'a close whose position grew meanwhile': _both([CLOSE_100]),
    'the position is smaller: close': _each(
        off=['MKT SELL 40 AUDIT DAY for global [exit]', 'MKT SELL 60 AUDIT DAY for global [opening]'],
        on=['MKT SELL 40 AUDIT DAY for global [exit]']),
    'the position is smaller: close-all': _each(
        off=['MKT SELL 40 AUDIT DAY for global [exit]', 'MKT SELL 60 AUDIT DAY for global [opening]'],
        on=['MKT SELL 40 AUDIT DAY for global [exit]']),
    'the position is smaller: close beside a working stop': _each(
        off=[STOP, 'cancel 0', 'MKT SELL 40 AUDIT DAY for global [exit]',
             'MKT SELL 60 AUDIT DAY for global [opening]'],
        on=[STOP, 'cancel 0', 'MKT SELL 40 AUDIT DAY for global [exit]']),
    'the position is smaller: sell': _each(
        off=['MKT SELL 40 AUDIT DAY for global [exit]', 'MKT SELL 60 AUDIT DAY for global [opening]'],
        on=['MKT SELL 40 AUDIT DAY for global [exit]']),
    'the position is gone: close': _each(off=['MKT SELL 100 AUDIT DAY for global [opening]'], on=[]),
    'the position is gone: close beside a working stop': _each(
        off=[STOP, 'MKT SELL 100 AUDIT DAY for global [opening]'], on=[STOP]),
    'the position is gone: sell': _each(off=['MKT SELL 100 AUDIT DAY for global [opening]'], on=[]),
    'the position is on the other side: close': _each(off=['MKT SELL 100 AUDIT DAY for global [opening]'], on=[]),
    'the read fails: close': _each(off=[], on=[]),
    'the read fails: close beside a working stop': _each(off=[STOP], on=[STOP]),
    'the read is empty: close': _each(off=['MKT SELL 100 AUDIT DAY for global [opening]'], on=[]),
    'the read is empty: close-all beside a working stop': _each(
        off=[STOP, 'cancel 0', 'MKT SELL 100 AUDIT DAY for global [opening]'], on=[STOP, 'cancel 0']),
    'the read is empty: sell': _each(off=['MKT SELL 100 AUDIT DAY for global [opening]'], on=[]),
}

E3 = 'E3, the position is smaller: "close tells the server it may only reduce"'
E4 = 'E4, the position is gone or on the other side: "so a close whose position has gone sends nothing"'
E5 = ('E5, the server cannot see the position: "With approval off this also refuses a close sent while the '
      "server's own position read is empty (just after a connect), which today goes on through the opening "
      'gates; with approval required that close is already refused."')

# Every cell that differs once `close` is reduce-only: (case, requirement) -> (what is sent, why).
DECIDED = {
    ('the position is smaller: close', 'requirement off'): (['MKT SELL 40 AUDIT DAY for global [exit]'], E3),
    ('the position is smaller: close-all', 'requirement off'): (['MKT SELL 40 AUDIT DAY for global [exit]'], E3),
    ('the position is smaller: close beside a working stop', 'requirement off'): (
        [STOP, 'cancel 0', 'MKT SELL 40 AUDIT DAY for global [exit]'], E3),
    ('the position is gone: close', 'requirement off'): ([], E4),
    ('the position is gone: close beside a working stop', 'requirement off'): ([STOP], E4),
    ('the position is on the other side: close', 'requirement off'): ([], E4),
    ('the read is empty: close', 'requirement off'): ([], E5),
    ('the read is empty: close-all beside a working stop', 'requirement off'): ([STOP, 'cancel 0'], E5),
}


def _expected(case, requirement) -> dict:
    cell = BEFORE[case][requirement]
    if DECIDED_TREE and (case, requirement) in DECIDED:
        return {'sent': list(DECIDED[(case, requirement)][0]), 'handed': cell['handed']}
    return cell


@pytest.mark.asyncio
@pytest.mark.parametrize('requirement', sorted(REQUIREMENT))
@pytest.mark.parametrize('case', sorted(CASES))
async def test_what_reaches_the_broker(tmp_path, case, requirement):
    seen = await _at_the_broker(tmp_path, case, REQUIREMENT[requirement])
    dump = os.environ.get('MMR_EXIT_DIFFERENTIAL_DUMP')
    if dump:
        with open(dump, 'a') as out:
            out.write(json.dumps({'case': case, 'requirement': requirement, **seen}) + '\n')
    assert seen == _expected(case, requirement), (
        f'{case}, {requirement}: on the tree {"with" if DECIDED_TREE else "before"} reduce-only close')


def test_the_table_covers_every_case_in_both_configurations():
    assert set(BEFORE) == set(CASES)
    assert all(set(cells) == set(REQUIREMENT) for cells in BEFORE.values())
    assert set(DECIDED) <= {(case, requirement) for case in CASES for requirement in REQUIREMENT}


def test_every_difference_is_a_close_with_the_requirement_off_and_names_its_state():
    """E1: nothing differs with the requirement on. `sell --quantity` keeps its meaning: no
    cell of a `sell` differs. And every cell that does differ really differs, and says which
    state of the brief it is."""
    for (case, requirement), (sent, why) in DECIDED.items():
        assert requirement == 'requirement off', (case, requirement)
        assert 'sell' not in case
        assert sent != BEFORE[case][requirement]['sent'], f'{case}: listed as a difference and is none'
        assert why in (E3, E4, E5)
        assert why.startswith({'smaller': 'E3', 'gone': 'E4', 'other side': 'E4', 'read is empty': 'E5'}[
            next(key for key in ('smaller', 'gone', 'other side', 'read is empty') if key in case)])


def test_no_exit_is_lost_and_no_stop_is_cancelled_that_was_not():
    """Over the table itself: in every cell that differs, what is sent now is what was sent
    before WITHOUT its opening orders and without anything else - every order the server
    stamped an exit is still there, at the size it had, in its place; no cancel was added;
    nothing new is sent."""
    for (case, requirement), (sent, _) in DECIDED.items():
        before = BEFORE[case][requirement]['sent']
        assert sent == [line for line in before if not line.endswith('[opening]')], case
        assert [line for line in sent if line.startswith('cancel')] == [
            line for line in before if line.startswith('cancel')]
