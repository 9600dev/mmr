"""`close-all-positions` and an output stream that is closed under it (decision 5a, fix unit
D78): the differential of exits.

The owner's answer: "Yes, explicit confirm (recommended): helpers place orders only with an
explicit confirmation argument, after the close-all repair (U28) lands"; the question as it was
put adds the condition "and close-all no longer dies at the helper's timeout". A helper-side
timeout ends the command's reader; the command then died at its next write - after the
cancel-all, before its closes.

The system's first rule is that an exit is never refusable, so this file sends exits - a plain
close, a partial close, a close beside a working stop, the reduction half of a position-crossing
`sell`, a strategy's holding closed through `close`, and `close-all-positions` over a long, a
short, a position with a working stop, a holding a strategy owns and a position beside a
resting opening order - in the state that stands still (somebody reads what the command
prints) and in the state the change is about:

* ``the reader goes`` - standard output is a real pipe, and its reader is closed while the
  service carries out the command's first request that changes something: the cancel-all of a
  liquidation, the order of a `close` or a `sell`. Everything the command prints after that
  cannot be written.

Through the real stack: the CLI parser and dispatcher, ``MMR``, the RPC handlers, ``Trader``
(durable intent journal, splitter, risk gate, chokepoint, reduction coordination, its own
cancel-all), the event store and ib_async's ``IB``. What reached the broker is every
``PlaceOrderRequest`` and every cancel written to the socket, each order with what the SERVER
called it (the ``exit_class`` stamp of its ``ORDER_SUBMITTED`` event).

``BEFORE`` is what the tree before the unit sends (recorded on 8fbfa1ac, the unit's base, with
this file as it is: it uses nothing the unit added and passes there against that column, cell
for cell). ``DECIDED`` lists the cells that differ on a tree whose close-all finishes, each
with the sentence that accepts it. Passing on both trees is the differential; a difference
that is not listed fails here.

What the table says:

* No cell differs while somebody reads, and none of `close` or `sell` in either state: their
  one order is with the service before anything is printed about it, and a command that then
  ends at its write has sent what it had to send - on both trees.
* ``the reader goes``, for a liquidation: before, the working orders were cancelled - the
  stop among them - and NO close followed. Now every close follows, and a strategy's holding
  is handed to its executor, as when somebody reads.
* No cell loses an order, and no cancel is added.
"""
import asyncio
import contextlib
import io
import json
import logging
import os
from unittest import mock

import pytest

import trader.mmr_cli as cli
from command_harness import run_cli
from ib_boundary_harness import close_trader
from test_close_all_cancel_raised_exit_differential import _a_resting_opening_order
from test_close_from_positions_read_exit_differential import A_STRATEGY_HOLDS_40, OUR_100, OUR_SHORT, _the_world
from test_open_order_count_and_exits import _traffic
from test_stale_portfolio_row_at_the_broker import LISTINGS, _LoopRpc, _sdk, _sent, _Service

# Which tree is this? The one whose close-all finishes when its output stream is closed.
DECIDED_TREE = hasattr(cli, '_finish_despite_closed_output')

SOMEBODY_READS, THE_READER_GOES = 'somebody reads', 'the reader goes'
STATES = (SOMEBODY_READS, THE_READER_GOES)

# The requests of a command that change something: the reader goes while the first is carried out.
_CHANGES = ('cancel_all', 'place_order_simple', 'close_strategy_holding', 'place_standalone_order',
            'place_expressive_order')


class _Pipe:
    def __init__(self):
        self.read_fd, write_fd = os.pipe()
        self.writer = os.fdopen(write_fd, 'w')
        self.reader_open = True

    def close_reader(self):
        if self.reader_open:
            os.close(self.read_fd)
            self.reader_open = False

    def done(self):
        self.close_reader()
        with contextlib.suppress(OSError):
            self.writer.close()


class _ReaderGoes(_LoopRpc):
    """The client of one command; with a pipe, its reader is closed when the service has carried
    out the command's first request that changes something."""

    def __init__(self, server, loop, pipe=None):
        super().__init__(server, loop)
        self.pipe = pipe

    def invoke(self, method, args, kwargs):
        try:
            return super().invoke(method, args, kwargs)
        finally:
            if self.pipe is not None and method in _CHANGES:
                self.pipe.close_reader()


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
    'close-all beside a working stop and a resting opening order': _case(
        100, [OUR_100], ['protect AUDIT --stop 8', _a_resting_opening_order, 'close-all-positions --yes']),
}


async def _at_the_broker(directory, case, how) -> dict:
    spec = CASES[case]
    trader, api, ib, gateway = await _the_world(directory, held=spec['held'], cache=spec['cache'])
    pipe = _Pipe()
    try:
        service = _Service(api, trader, LISTINGS, spec['strategy_holdings'])
        start = len(gateway.sent)
        for number, step in enumerate(spec['steps']):
            if callable(step):
                step(trader, ib, gateway)
                for _ in range(3):
                    await asyncio.sleep(0)
                continue
            # The LAST command is the exit this case is about: it prints into the pipe, in text mode.
            the_exit = number == len(spec['steps']) - 1
            rpc = _ReaderGoes(service, asyncio.get_running_loop(),
                              pipe if the_exit and how == THE_READER_GOES else None)
            rpc._has_read = step.startswith('sell')         # `sell` reads no position
            mmr = _sdk(rpc, directory)

            def run(argv=step, mmr=mmr, into=(pipe.writer if the_exit else io.StringIO()), text=the_exit):
                # The service is in this process and logs to the console: its records must not go
                # into the COMMAND's pipe (a real service is another process with its own streams).
                level = logging.root.manager.disable
                logging.disable(logging.CRITICAL)
                try:
                    with contextlib.redirect_stdout(into), mock.patch.object(cli.console, 'quiet', False):
                        with contextlib.suppress(SystemExit):   # a command that ends at a closed stream
                            run_cli(mmr, argv.split(), json_mode=not text)
                finally:
                    logging.disable(level)
            await asyncio.to_thread(run)
            for _ in range(3):
                await asyncio.sleep(0)                      # let the gateway answer what was just sent
        return {'sent': _sent(trader, _traffic(gateway, start)),
                'handed': [list(pair) for pair in service.handed_to_a_strategy]}
    finally:
        pipe.done()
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


# What the tree BEFORE the unit sends (recorded on 8fbfa1ac; this file passes there).
BEFORE = {
    'a plain close': _in_every_state([CLOSE_100]),
    'a partial close': _in_every_state([SELL_40]),
    'a close beside a working stop': _in_every_state([STOP, 'cancel 0', CLOSE_100]),
    'the reduction half of a position-crossing sell': _in_every_state([CLOSE_100, OPENING_50]),
    'a close of which a strategy holds 40': _in_every_state([SELL_60], ORB_X),
    'close-all: a long': {SOMEBODY_READS: _cell([CLOSE_100]), THE_READER_GOES: _cell([])},
    'close-all: a short': {SOMEBODY_READS: _cell([COVER_50]), THE_READER_GOES: _cell([])},
    'close-all beside a working stop': {
        SOMEBODY_READS: _cell([STOP, 'cancel 0', CLOSE_100]),
        THE_READER_GOES: _cell([STOP, 'cancel 0'])},         # the stop cancelled, and no close: open and unprotected
    'close-all of which a strategy holds 40': {
        SOMEBODY_READS: _cell([SELL_60], ORB_X), THE_READER_GOES: _cell([])},
    'close-all beside a working stop and a resting opening order': {
        SOMEBODY_READS: _cell([STOP, XOM_BID, 'cancel 0', 'cancel 1', CLOSE_100]),
        THE_READER_GOES: _cell([STOP, XOM_BID, 'cancel 0', 'cancel 1'])},
}

E3 = ('E3, the reader of the command is gone during a confirmed liquidation (the helper\'s budget expired): the '
      'condition in the question as put, "close-all no longer dies at the helper\'s timeout" - the command runs '
      'on and the closes are sent')

# Every cell that differs once close-all finishes: (case, state) -> (sent, handed, why).
DECIDED = {
    ('close-all: a long', THE_READER_GOES): ([CLOSE_100], [], E3),
    ('close-all: a short', THE_READER_GOES): ([COVER_50], [], E3),
    ('close-all beside a working stop', THE_READER_GOES): ([STOP, 'cancel 0', CLOSE_100], [], E3),
    ('close-all of which a strategy holds 40', THE_READER_GOES): ([SELL_60], ORB_X, E3),
    ('close-all beside a working stop and a resting opening order', THE_READER_GOES): (
        [STOP, XOM_BID, 'cancel 0', 'cancel 1', CLOSE_100], [], E3),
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
        f'{case}, {how}: on the tree {"whose close-all finishes" if DECIDED_TREE else "before the unit"}')


def test_the_table_covers_every_case_in_every_state():
    assert set(BEFORE) == set(CASES)
    assert all(set(cells) == set(STATES) for cells in BEFORE.values())
    assert {case for case, _ in DECIDED} <= set(CASES)


def test_no_cell_differs_while_somebody_reads_and_none_of_a_close_or_a_sell():
    for case, how in DECIDED:
        assert how == THE_READER_GOES and case.startswith('close-all'), (case, how)
    for case in CASES:
        if not case.startswith('close-all'):
            assert BEFORE[case][THE_READER_GOES] == BEFORE[case][SOMEBODY_READS], case


def test_every_difference_is_exactly_what_is_sent_when_somebody_reads():
    """Over the table itself: in every cell that differs, everything that was sent before is
    still sent, in its order; what is added is the close - ONE order the server stamps an exit
    - and nothing else: no cancel, no opening. The cell then reads as the same case does when
    somebody reads, hand-over to a strategy's executor included."""
    for (case, how), (sent, handed, why) in DECIDED.items():
        before = BEFORE[case][how]
        assert sent != before['sent'], f'{case}, {how}: listed as a difference and is none'
        assert sent[:len(before['sent'])] == before['sent'], (case, how)
        added = sent[len(before['sent']):]
        assert len(added) == 1 and added[0].startswith('MKT ') and added[0].endswith('[exit]'), (case, how)
        assert _cell(sent, handed) == BEFORE[case][SOMEBODY_READS], (case, how)
        assert why == E3
