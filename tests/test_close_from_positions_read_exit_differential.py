"""`close` and the positions read (decision 11, fix unit D64): the differential of exits.

The owner's answer: "exits keep the cache; `close` takes side and size from the positions read
when the cached row has no size or reads zero". The question as it was put added that this
"sends orders today's code does not and such a close cancels a stop that stays working today".

The system's first rule is that an exit is never refusable, so this file sends exits - a plain
close, a partial close, a cover, a close and a close-all beside a working stop, a strategy's
holding closed through `close`, the reduction half of a position-crossing `sell` - in the state
that stands still (the portfolio row states the size) and then in the very states the change
is about: the row the server's cache remembers reads ZERO, or has NO size, while the positions
read reports the position, reports nothing, or answers from its own cache before this
connection's positions sync. Each with the proposal requirement off and on, through the real
stack: the CLI parser and dispatcher, ``MMR``, the RPC handlers, ``Trader`` (durable intent
journal, splitter, risk gate, chokepoint, reduction coordination, ``get_positions`` and the
summary itself), the event store and ib_async's ``IB``. What reached the broker is every
``PlaceOrderRequest`` and every cancel written to the socket, each order with what the SERVER
called it (the ``exit_class`` stamp of its ``ORDER_SUBMITTED`` event):

    'MKT SELL 100 AUDIT DAY for global [exit]'      'cancel 0'  (of the first order placed)

``BEFORE`` is what the tree before the unit sends (recorded on cd0d6c3f, which has the BUG-24
repair and reduce-only `close`); this file uses nothing the unit added and passes there against
that column, cell for cell. ``DECIDED`` lists the cells that differ on a tree that has
``close_source``, each under the state of the brief it belongs to, with the sentence that
accepts it. Passing on both trees is the differential; a difference that is not listed fails
here.

What the table says:

* C1 - the portfolio row states a size: no cell differs, whatever the positions read says
  ("exits keep the cache"). That includes a row that remembers 100 while 40 are held.
* C2 - the row reads zero or has no size and the positions read reports the position: the
  close of that position is sent where nothing was ("`close` takes side and size from the
  positions read ..."), and with it what a close always brings - the caller's own working stop
  on the instrument is displaced, and a full close hands a strategy's holding to its executor.
  The one order that was already sent in this state (a stated quantity against a reported
  short, beside a row with no size) is the same order.
* C3 - neither read states a size: nothing is sent, as before.
* C4 - the positions read answered from its own cache (before the first sync): the close is
  sized from a remembered position and the server, which reads the same cache, stamps it an
  exit. Kept by "exits keep the cache", listed in the brief under "Sent that was not", and put
  to the owner as N20. Pinned here by name: a later bound turns this cell round.
* `sell` and `close-all-positions` differ in no cell: neither asks the positions read.

No cell loses an order: every difference ADDS a close (and the displacement of the caller's own
stop that comes with it) - ``test_every_difference_adds_a_close_and_takes_no_order_away``.
"""
import asyncio
import contextlib
import io
import json
import os

import pytest

import trader.trading.close_order as close_order_module
from command_harness import run_cli
from ib_boundary_harness import close_trader, feed_cache, real_ib
from test_open_order_count_and_exits import _traffic, _world
from test_stale_portfolio_row_at_the_broker import AIG, AUDIT, LISTINGS, ME, _LoopRpc, _sdk, _sent, _Service

# Which tree is this? The one that has the rule.
DECIDED_TREE = hasattr(close_order_module, 'close_source')

OUR_100 = (ME, AUDIT, '100', 10.0)          # a remembered portfolio row: (account, contract, size, price)
OUR_SHORT = (ME, AUDIT, '-50', 10.0)
ZERO_AUDIT = (ME, AUDIT, '0', 10.0)         # the last mark of a position closed earlier
NO_SIZE_AUDIT = (ME, AUDIT, None, 10.0)     # a row IB listed and did not size: the server reports NaN
ZERO_AIG = (ME, AIG, '0', 79.0)
A_STRATEGY_HOLDS_40 = [{'strategy': 'orb_x', 'conid': AUDIT.conId, 'quantity': 40.0}]


# --------------------------------------------------------------------------
# The stack
# --------------------------------------------------------------------------

def _an_earlier_connection_said(trader, rows=(), positions=()) -> None:
    """Portfolio updates (``rows``) and position messages (``positions``: (account, contract,
    size)) that a connection which has since dropped fed into the server's cache."""
    old, old_gateway = real_ib(account=trader.ib_account)
    feed_cache(trader, old)
    for account, contract, size, price in rows:
        old_gateway.portfolio(account, contract, size, price=price)
    for account, contract, size in positions:
        old_gateway.position(account, contract, size)
    old_gateway.drop_socket()


async def _the_world(directory, *, held, cache, remembered_positions=(), synced=True, requirement=False):
    """``held`` shares of AUDIT are at the broker and in the positions read; ``cache`` is what an
    earlier connection fed into the portfolio cache, which is what the summary is answered from
    (no portfolio update has arrived on this connection). ``remembered_positions`` are position
    messages of that earlier connection; with ``synced=False`` this connection has not completed
    its positions sync and the positions read answers from them."""
    trader, api, ib, gateway = await _world(directory, held=held, others=None)
    trader.ACCEPTANCE_TIMEOUT_S = 10.0
    trader.executioner._cancel_wait_timeout = 10.0
    trader.require_proposal_approval = requirement
    _an_earlier_connection_said(trader, cache, remembered_positions)
    if not synced:
        trader._positions_synced_ib = None
    return trader, api, ib, gateway


def _the_row_goes_to_zero(trader, gateway):
    """IB's last portfolio update for AUDIT, on a connection that has since dropped, said zero."""
    _an_earlier_connection_said(trader, [ZERO_AUDIT])


def _the_account_is_flat_at_the_servers_read(trader, gateway):
    """The broker reports 0 AUDIT after the client's reads (a fill MMR did not make)."""
    gateway.position_rows[:] = [row for row in gateway.position_rows if row[1].conId != AUDIT.conId]
    gateway.position_rows.append((ME, AUDIT, '0', 10.0))
    gateway.position(ME, AUDIT, '0')


# A step is a command line, or a change of the world made between two commands, or a pair
# (command, what happens after that command's reads of what is held).
def _case(held, cache, steps, strategy_holdings=(), **world):
    return dict(held=held, cache=cache, steps=steps, strategy_holdings=strategy_holdings, world=world)


CASES = {
    # ---- C1: the portfolio row states a size
    'C1 a plain close': _case(100, [OUR_100], ['close AUDIT --yes']),
    'C1 a partial close': _case(100, [OUR_100], ['close AUDIT --quantity 40 --yes']),
    'C1 a cover of a short': _case(-50, [OUR_SHORT], ['close AUDIT --yes']),
    'C1 a close beside a working stop': _case(100, [OUR_100], ['protect AUDIT --stop 8', 'close AUDIT --yes']),
    'C1 a partial close beside a working stop': _case(
        100, [OUR_100], ['protect AUDIT --stop 8', 'close AUDIT --quantity 40 --yes']),
    'C1 close-all beside a working stop': _case(
        100, [OUR_100], ['protect AUDIT --stop 8', 'close-all-positions --yes']),
    'C1 a close of which a strategy holds 40': _case(100, [OUR_100], ['close AUDIT --yes'], A_STRATEGY_HOLDS_40),
    'C1 the reduction half of a position-crossing sell': _case(
        100, [OUR_100], ['sell AUDIT --quantity 150 --market']),
    'C1 the row remembers 100 and 40 are held: close': _case(40, [OUR_100], ['close AUDIT --yes']),
    # ---- C2: the row reads zero, or has no size, and the positions read reports the position
    'C2 a zero row, 100 held: close': _case(100, [ZERO_AUDIT], ['close AUDIT --yes']),
    'C2 a zero row, 100 held: a partial close': _case(100, [ZERO_AUDIT], ['close AUDIT --quantity 40 --yes']),
    'C2 a zero row, a short of 50 held: close': _case(-50, [ZERO_AUDIT], ['close AUDIT --yes']),
    'C2 a zero row, 100 held: close beside a working stop': _case(
        100, [OUR_100], ['protect AUDIT --stop 8', _the_row_goes_to_zero, 'close AUDIT --yes']),
    'C2 a zero row, 100 held: a partial close beside a working stop': _case(
        100, [OUR_100], ['protect AUDIT --stop 8', _the_row_goes_to_zero, 'close AUDIT --quantity 40 --yes']),
    'C2 a zero row, 100 held, a strategy holds 40: close': _case(
        100, [ZERO_AUDIT], ['close AUDIT --yes'], A_STRATEGY_HOLDS_40),
    'C2 a zero row, 100 held: the reduction half of a position-crossing sell': _case(
        100, [ZERO_AUDIT], ['sell AUDIT --quantity 150 --market']),
    'C2 a zero row, 100 held: close-all beside a working stop': _case(
        100, [OUR_100], ['protect AUDIT --stop 8', _the_row_goes_to_zero, 'close-all-positions --yes']),
    'C2 a row with no size, 100 held: close': _case(100, [NO_SIZE_AUDIT], ['close AUDIT --yes']),
    'C2 a row with no size, 100 held: a partial close': _case(
        100, [NO_SIZE_AUDIT], ['close AUDIT --quantity 40 --yes']),
    'C2 a row with no size, a short of 50 held: close': _case(-50, [NO_SIZE_AUDIT], ['close AUDIT --yes']),
    'C2 a row with no size, a short of 50 held: a cover of 20': _case(
        -50, [NO_SIZE_AUDIT], ['close AUDIT --quantity 20 --yes']),
    'C2 a row with no size, a short of 50 held of which a strategy is said to hold 10: a cover of 50': _case(
        -50, [NO_SIZE_AUDIT], ['close AUDIT --quantity 50 --yes'],
        [{'strategy': 'orb_x', 'conid': AUDIT.conId, 'quantity': 10.0}]),
    # ---- the position is gone by the time the server reads it
    'C2 a zero row, 100 reported to the client and none to the server: close beside a working stop': _case(
        100, [OUR_100], ['protect AUDIT --stop 8', _the_row_goes_to_zero,
                         ('close AUDIT --yes', _the_account_is_flat_at_the_servers_read)]),
    # ---- C3: neither read states a size
    'C3 a zero row, nothing held: close': _case(0, [ZERO_AUDIT], ['close AUDIT --yes']),
    'C3 a row with no size, nothing held: close': _case(0, [NO_SIZE_AUDIT], ['close AUDIT --quantity 5 --yes']),
    # ---- C4: the positions read answers from its own cache
    'C4 a zero row, 11 remembered by the positions cache before the sync: close': _case(
        0, [ZERO_AIG], ['close AIG --yes'], remembered_positions=[(ME, AIG, '11')], synced=False),
}
REQUIREMENT = {'requirement off': False, 'requirement on': True}


async def _at_the_broker(directory, case, requirement, replies=None) -> dict:
    """``replies``: a list that receives each command's own JSON reply (None when it printed none)."""
    spec = CASES[case]
    trader, api, ib, gateway = await _the_world(
        directory, held=spec['held'], cache=spec['cache'], requirement=requirement, **spec['world'])
    try:
        service = _Service(api, trader, LISTINGS, spec['strategy_holdings'])
        start = len(gateway.sent)
        for step in spec['steps']:
            if callable(step):
                step(trader, gateway)
                continue
            command, after_its_reads = step if isinstance(step, tuple) else (step, None)
            # One command, one client - as one `mmr` process is.
            rpc = _LoopRpc(service, asyncio.get_running_loop(),
                           moment=(lambda: after_its_reads(trader, gateway)) if after_its_reads else None)
            rpc._has_read = command.startswith('sell')      # `sell` reads no position
            mmr = _sdk(rpc, directory)

            printed = io.StringIO()

            def run(argv=command, mmr=mmr, printed=printed):
                with contextlib.redirect_stdout(printed):
                    run_cli(mmr, argv.split())
            await asyncio.to_thread(run)
            if replies is not None:
                documents = [line for line in printed.getvalue().splitlines() if line.startswith('{')]
                replies.append(json.loads(documents[-1]) if documents else None)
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
SELL_40 = 'MKT SELL 40 AUDIT DAY for global [exit]'
SELL_60 = 'MKT SELL 60 AUDIT DAY for global [exit]'
COVER_50 = 'MKT BUY 50 AUDIT DAY for global [exit]'
COVER_20 = 'MKT BUY 20 AUDIT DAY for global [exit]'
ORB_X = [('orb_x', AUDIT.conId)]


def _both(sent, handed=()):
    """A cell that does not depend on the proposal requirement."""
    return {name: {'sent': list(sent), 'handed': [list(pair) for pair in handed]} for name in REQUIREMENT}


def _each(off, on):
    return {'requirement off': {'sent': list(off), 'handed': []}, 'requirement on': {'sent': list(on), 'handed': []}}


CROSSING_SELL = _each(off=[CLOSE_100, 'MKT SELL 50 AUDIT DAY for global [opening]'], on=[CLOSE_100])

# What the tree BEFORE the unit sends (recorded on cd0d6c3f; this file passes there).
BEFORE = {
    'C1 a plain close': _both([CLOSE_100]),
    'C1 a partial close': _both([SELL_40]),
    'C1 a cover of a short': _both([COVER_50]),
    'C1 a close beside a working stop': _both([STOP, 'cancel 0', CLOSE_100]),
    'C1 a partial close beside a working stop': _both([STOP, 'cancel 0', SELL_40]),
    'C1 close-all beside a working stop': _both([STOP, 'cancel 0', CLOSE_100]),
    'C1 a close of which a strategy holds 40': _both([SELL_60], handed=ORB_X),
    'C1 the reduction half of a position-crossing sell': CROSSING_SELL,
    'C1 the row remembers 100 and 40 are held: close': _both([SELL_40]),
    'C2 a zero row, 100 held: close': _both([]),
    'C2 a zero row, 100 held: a partial close': _both([]),
    'C2 a zero row, a short of 50 held: close': _both([]),
    'C2 a zero row, 100 held: close beside a working stop': _both([STOP]),
    'C2 a zero row, 100 held: a partial close beside a working stop': _both([STOP]),
    'C2 a zero row, 100 held, a strategy holds 40: close': _both([]),
    'C2 a zero row, 100 held: the reduction half of a position-crossing sell': CROSSING_SELL,
    'C2 a zero row, 100 held: close-all beside a working stop': _both([STOP]),
    'C2 a row with no size, 100 held: close': _both([]),
    'C2 a row with no size, 100 held: a partial close': _both([]),
    'C2 a row with no size, a short of 50 held: close': _both([]),
    'C2 a row with no size, a short of 50 held: a cover of 20': _both([COVER_20]),
    'C2 a row with no size, a short of 50 held of which a strategy is said to hold 10: a cover of 50':
        _both([COVER_50]),
    'C2 a zero row, 100 reported to the client and none to the server: close beside a working stop':
        _both([STOP]),
    'C3 a zero row, nothing held: close': _both([]),
    'C3 a row with no size, nothing held: close': _both([]),
    'C4 a zero row, 11 remembered by the positions cache before the sync: close': _both([]),
}

ANSWER = '"`close` takes side and size from the positions read when the cached row has no size or reads zero"'
C2 = f'C2, the positions read reports the position: {ANSWER}'
C2_STOP = (f'{C2} - and the question said that it "sends orders today\'s code does not and such a close '
           f'cancels a stop that stays working today"')
C4 = ('C4, the positions read answered from its own cache: "exits keep the cache" - listed in the brief under '
      '"Sent that was not"; bounding it is question N20')

# Every cell that differs once `close` asks the positions read: case -> (sent, handed, why). No cell
# depends on the proposal requirement.
DECIDED = {
    'C2 a zero row, 100 held: close': ([CLOSE_100], [], C2),
    'C2 a zero row, 100 held: a partial close': ([SELL_40], [], C2),
    'C2 a zero row, a short of 50 held: close': ([COVER_50], [], C2),
    'C2 a zero row, 100 held: close beside a working stop': ([STOP, 'cancel 0', CLOSE_100], [], C2_STOP),
    'C2 a zero row, 100 held: a partial close beside a working stop': ([STOP, 'cancel 0', SELL_40], [], C2_STOP),
    'C2 a zero row, 100 held, a strategy holds 40: close': ([SELL_60], ORB_X, C2),
    'C2 a row with no size, 100 held: close': ([CLOSE_100], [], C2),
    'C2 a row with no size, 100 held: a partial close': ([SELL_40], [], C2),
    'C2 a row with no size, a short of 50 held: close': ([COVER_50], [], C2),
    'C4 a zero row, 11 remembered by the positions cache before the sync: close': (
        ['MKT SELL 11 AIG DAY for global [exit]'], [], C4),
}


def _expected(case, requirement) -> dict:
    if DECIDED_TREE and case in DECIDED:
        sent, handed, _ = DECIDED[case]
        return {'sent': list(sent), 'handed': [list(pair) for pair in handed]}
    return BEFORE[case][requirement]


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
        f'{case}, {requirement}: on the tree {"with" if DECIDED_TREE else "before"} close_source')


def test_the_table_covers_every_case_in_both_configurations():
    assert set(BEFORE) == set(CASES)
    assert all(set(cells) == set(REQUIREMENT) for cells in BEFORE.values())
    assert set(DECIDED) <= set(CASES)


def test_no_cell_differs_where_the_row_states_a_size_or_neither_read_does_and_none_of_a_sell_or_a_close_all():
    """C1 and C3, and the commands that do not ask the positions read."""
    for case in DECIDED:
        assert case.startswith(('C2 ', 'C4 ')), case
        assert 'sell' not in case and 'close-all' not in case, case


def test_every_difference_adds_a_close_and_takes_no_order_away():
    """Over the table itself: in every cell that differs, everything that was sent before is
    still sent, in its order; what is added is ONE order the server stamps an exit - and, where
    the caller's own stop stood on the instrument, its displacement, which is what a close
    always brings. Nothing is added that the server calls an opening."""
    for case, (sent, handed, why) in DECIDED.items():
        for requirement in REQUIREMENT:
            before = BEFORE[case][requirement]
            assert sent != before['sent'], f'{case}: listed as a difference and is none'
            assert sent[:len(before['sent'])] == before['sent'], case
            added = sent[len(before['sent']):]
            closes = [line for line in added if not line.startswith('cancel')]
            assert len(closes) == 1 and closes[0].startswith('MKT ') and closes[0].endswith('[exit]'), case
            cancels = [line for line in added if line.startswith('cancel')]
            assert cancels == (['cancel 0'] if before['sent'] == [STOP] else []), case
            assert why in (C2, C2_STOP, C4)
            assert (why == C2_STOP) == bool(cancels), case


def test_the_one_order_that_was_already_sent_from_the_positions_read_is_the_same_order():
    """C3 of the brief: "U28's one guarded BUY (a short, with a quantity) is case C2 now and is
    the same order" - whole, and with no strategy's executor asked."""
    for case in ('C2 a row with no size, a short of 50 held: a cover of 20',
                 'C2 a row with no size, a short of 50 held of which a strategy is said to hold 10: a cover of 50'):
        assert case not in DECIDED
        assert all(cell['handed'] == [] and len(cell['sent']) == 1 for cell in BEFORE[case].values())


@pytest.mark.asyncio
@pytest.mark.skipif(not DECIDED_TREE, reason='what the close SAYS once it asks the positions read')
async def test_the_close_behind_a_zero_row_names_the_stop_it_displaced_and_the_read_its_size_came_from(tmp_path):
    replies: list = []
    seen = await _at_the_broker(tmp_path, 'C2 a zero row, 100 held: close beside a working stop', False, replies)

    assert seen['sent'] == [STOP, 'cancel 0', CLOSE_100]
    reply = replies[-1]
    assert reply['success'] is True and reply['quantity'] == 100.0
    assert len(reply['replaced']) == 1 and 'STP' in reply['replaced'][0]
    assert any('the portfolio row reads zero' in note and 'the positions read, which reports 100' in note
               for note in reply['notes']), reply['notes']


@pytest.mark.asyncio
@pytest.mark.skipif(not DECIDED_TREE, reason='what the close SAYS once it asks the positions read')
async def test_the_close_whose_position_is_gone_at_the_servers_read_sends_nothing_and_leaves_the_stop(tmp_path):
    """The client's two reads say: a zero row, 100 reported. By the time the server reads, the
    account is flat. `close` may only reduce (decision 25): nothing is sent, nothing is
    cancelled - the stop is still working - and the reply says that nothing was sent."""
    replies: list = []
    case = 'C2 a zero row, 100 reported to the client and none to the server: close beside a working stop'
    seen = await _at_the_broker(tmp_path, case, False, replies)

    assert seen['sent'] == [STOP]
    assert replies[-1]['success'] is False and 'nothing was sent' in replies[-1]['message']
