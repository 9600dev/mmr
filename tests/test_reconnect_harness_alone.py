"""A test that builds its world in its own body and then reads the log does not
depend on what ran before it.

Found while a test was being added to ``tests/test_md_recovery_loop.py``: run
with its file it passed, selected alone it failed with nothing in ``caplog`` -
and so did one that was already there
(``test_streams_the_trader_publishes_are_recovered_and_their_ticks_go_out_once``).
The trader's logging set-up re-applies its whole configuration the first time
each trader module is imported, and that replaces the root logger's handlers.
``tests/reconnect_harness.py`` imported the trader inside ``Wire.__init__`` -
that is, inside the first test that built a world. When that test was also
one that read the log, pytest's capture handler was gone before the first
line was written: green in a full run (some earlier test had done the
importing), red alone, under ``-k``, or first in a shuffled order.

The property needs an interpreter in which the trader has not been imported,
and in this one it long has been. So it is checked in a child process: the
harness is imported the way a test module imports it; a handler is put on the
root logger, as pytest does when a test's call begins; a world is built in
that "call" and driven through an order, a reconnect and a minute of
heartbeats; the handler must still be on the root logger and must have heard
the trader.

Nor does it depend on the worlds that were built and closed before it: see
the second half of this file.
"""
import gc
import json
import os
import subprocess
import sys
import weakref
from types import SimpleNamespace

import backoff._sync
import pytest
from ib_async import IB, util

import reconnect_harness as harness
from ib3_harness import make_ready

TESTS = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(TESTS)
BHP = harness.stock(4036818, 'BHP', exchange='ASX', currency='AUD')
NVDA = harness.stock(4815747, 'NVDA')

IN_A_FRESH_INTERPRETER = r'''
import json, logging, pathlib, sys, tempfile
sys.path[:0] = [%(tests)r, %(root)r]
import pytest
import reconnect_harness as harness                 # what a test module does, at collection


class Capture(logging.Handler):
    def __init__(self):
        super().__init__(logging.INFO)
        self.heard = []

    def emit(self, record):
        self.heard.append(record.getMessage())


capture = Capture()
logging.getLogger().addHandler(capture)             # as pytest does when a test's call begins
BHP = harness.stock(4036818, 'BHP', exchange='ASX', currency='AUD')
with tempfile.TemporaryDirectory(prefix='harness-alone-') as directory, pytest.MonkeyPatch.context() as monkeypatch:
    world = harness.LinkWorld(pathlib.Path(directory), monkeypatch, order_path=True)
    try:
        world.hold(BHP, -40.0, 45.5)
        world.gateway.acknowledge_orders = True
        world.start()
        world.publish(harness.stock(4815747, 'NVDA'))
        cover = world.run(world.trader.place_expressive_order(BHP, 'BUY', 40, {'order_type': 'MARKET'},
                                                              client_intent_id='cover'))
        world.drop()
        world.reconnected()
        world.advance(61)
    finally:
        world.close()
print('REPORT ' + json.dumps({
    'handler still on the root logger': capture in logging.getLogger().handlers,
    'drop heard': sum(1 for line in capture.heard if line.startswith('IB Gateway disconnected')),
    'heartbeats heard': sum(1 for line in capture.heard if line.startswith('pulse ')),
    'order sent': bool(cover.is_success()),
    'connections': len(world.gateway.sessions)}))
'''


def test_a_world_built_inside_a_test_leaves_the_log_capture_of_that_test_in_place():
    child = subprocess.run(
        [sys.executable, '-c', IN_A_FRESH_INTERPRETER % {'tests': TESTS, 'root': ROOT}],
        capture_output=True, text=True, timeout=240, cwd=ROOT)
    reports = [line for line in child.stdout.splitlines() if line.startswith('REPORT ')]
    assert child.returncode == 0 and len(reports) == 1, child.stderr[-3000:]
    report = json.loads(reports[0][len('REPORT '):])
    # the scenario ran: one order on the first connection, then a second connection
    assert (report['order sent'], report['connections']) == (True, 2)
    assert report['handler still on the root logger'] is True, (
        'building or driving a world re-applied the logging configuration: a test that reads the log '
        'hears nothing when it is the first in its process to build one')
    # ... and it heard what such a test reads: the drop (a WARNING), and the two
    # heartbeats (INFO) of the minute after the reconnect
    assert (report['drop heard'], report['heartbeats heard']) == (1, 2)


# ----------------------------------------------- a world that was closed says nothing afterwards
#
# The second way a test here depended on what ran before it, found when a
# synchronous connect was first made to FAIL on purpose (the "client id in use"
# examples of tests/test_connect_async_replacement.py): it failed some other
# way, with "ConnectionError: Socket disconnect", in runs where an EARLIER test
# had failed - and nothing in either test had disconnected a socket.
#
# ``Wire.close()`` marked the gateway's connections closed and never told the
# client, so the world's last IB object went on believing it was connected.
# Such an object tears itself down when it is garbage-collected
# (``IB.__del__``), and ib_async announces every teardown on a process-wide
# event (``util.globalErrorEvent``) that cancels whatever SYNCHRONOUS ib_async
# call is in progress at that moment, in whichever IB object. A closed world is
# not collected at once either: it is kept alive, through its loop, until the
# next world's loop takes that loop's place - that is, until the next test is
# under way. So the last world of one test was torn down somewhere inside the
# next, where the collector happened to run; and when that was inside a
# synchronous connect, the connect was cancelled and made again.
#
# Nothing below leaves "when the collector runs" to chance: it is switched
# off, and run by hand at the instant the test names. And nothing below counts
# teardowns it did not cause: each IB object here says for itself when it
# tears a connection down, so what other tests of the process left behind -
# which is torn down at the same instants - is not mistaken for it.

def _note_its_teardown(ib, name, torn_down) -> None:
    """``torn_down`` gets ``name`` when this IB object tears a connection
    down: ``wrapper.connectionClosed``, the step that announces it to the
    whole process. (Its own events cannot say so when it is the collector
    that tears it down: their listeners are held weakly, and are gone by
    then.)"""
    tear_down = ib.wrapper.connectionClosed

    def noted():
        torn_down.append(name)
        tear_down()

    ib.wrapper.connectionClosed = noted


def _a_world_that_was_used_and_closed(tmp_path, kind, torn_down):
    """Built with a MonkeyPatch of its own, used, closed and let go of, as a
    test that has finished leaves it. A weak reference to its last IB object
    is all that is returned; ``torn_down`` gets an entry if that object tears
    its connection down AFTER the world was closed."""
    with pytest.MonkeyPatch.context() as patch:
        if kind == 'a wrapper alone':
            world = harness.Wire(patch)
            client = world.wrapper(client_id=41)
            world.run(client.connect_async())
        else:
            world = harness.LinkWorld(tmp_path, patch, client_id=41, order_path=True)
            world.hold(BHP, -40.0, 45.5)
            world.gateway.acknowledge_orders = True
            world.start()
            world.publish(NVDA)
            assert world.run(world.trader.place_expressive_order(
                BHP, 'BUY', 40, {'order_type': 'MARKET'}, client_intent_id='cover')).is_success()
            if kind == 'a trader that had reconnected':
                world.drop()
                world.reconnected()
            client = world.client
        assert client.ib.isConnected() is True
        last_ib = weakref.ref(client.ib)
        world.close()
        _note_its_teardown(client.ib, kind, torn_down)
    # What this world's own loop displaced (an earlier test's leftovers) is
    # collected here, where nothing is listening - not at the instant the
    # test is about. The world itself is still held, through its loop.
    gc.collect()
    if last_ib() is None:
        raise RuntimeError('the scenario did not take place: the closed world was collected at once')
    return last_ib


WORLDS = ['a wrapper alone', 'a trader with a working order', 'a trader that had reconnected']


@pytest.mark.parametrize('kind', WORLDS)
def test_the_ib_object_of_a_closed_world_tears_nothing_down_when_it_is_collected(tmp_path, monkeypatch, kind):
    torn_down = []
    with harness.collector_off():
        closed = _a_world_that_was_used_and_closed(tmp_path, kind, torn_down)
        later = harness.Wire(monkeypatch)                   # the next test's world
        try:
            client = later.wrapper(client_id=23)
            later.run(client.connect_async())               # its loop is in use: the closed world is garbage now
            gc.collect()
            if closed() is not None:
                raise RuntimeError('the scenario did not take place: the closed world was not collected')
            assert torn_down == [], (
                'a world that had been closed tore its connection down when it was collected - which ib_async '
                'announces on the event that cancels every synchronous ib_async call in progress')
            assert client.ib.isConnected() is True
        finally:
            later.close()


def _synchronous_retries_without_their_waits(monkeypatch) -> list:
    """A synchronous connect that is cancelled is made again after a random
    wait of up to a second (``backoff``). The wait is not slept; each one
    asked for is kept."""
    waits = []
    monkeypatch.setattr(backoff._sync, 'time', SimpleNamespace(sleep=waits.append))
    return waits


@pytest.mark.parametrize('kind', WORLDS)
def test_a_synchronous_connect_is_made_once_although_a_closed_world_is_collected_in_the_middle_of_it(
        tmp_path, monkeypatch, kind):
    """The harm itself. An earlier test's world is collected while this
    one's synchronous connect is waiting for the gateway's answer to its
    start-API message. The connect must be the one connection it asked for:
    not cancelled ("Socket disconnect"), retried, and made a second time."""
    waits = _synchronous_retries_without_their_waits(monkeypatch)
    torn_down = []
    with harness.collector_off():
        closed = _a_world_that_was_used_and_closed(tmp_path, kind, torn_down)
        wire = harness.Wire(monkeypatch)
        try:
            client = wire.wrapper(client_id=23)
            collected = []

            def collect_while_the_connect_is_in_progress():
                if not collected and wire.gateway.sessions and wire.gateway.session.names() == ['startApi']:
                    collected.append((closed() is not None, gc.collect(), closed() is not None))

            wire.gateway.observers.append(collect_while_the_connect_is_in_progress)

            assert client.connect() is client

            if [(before, after) for before, _found, after in collected] != [(True, False)]:
                raise RuntimeError(f'the scenario did not take place: the closed world was not collected during '
                                   f'the connect ({collected})')
            assert torn_down == [] and wire.connections() == [(harness.HOST, harness.PORT, 23, [harness.ACCOUNT])], (
                'the synchronous connect was cancelled by the teardown of a world closed before it began')
            assert waits == [] and client.ib.isConnected() is True
        finally:
            wire.close()


def _an_ib_object_left_connected(name, torn_down) -> weakref.ref:
    """What a test OUTSIDE this harness can leave behind: an IB object driven
    to its API-ready state (tests/ib3_harness.py) and dropped, connected.
    ``torn_down`` gets its name when it tears its connection down."""
    ib = IB()
    make_ready(ib, client_id=99, account='DU_ELSEWHERE')
    assert ib.isConnected() is True
    _note_its_teardown(ib, name, torn_down)
    return weakref.ref(ib)


def test_with_the_collector_off_an_ib_object_another_test_left_connected_cannot_cancel_a_synchronous_connect(
        monkeypatch):
    """The worlds of this harness disconnect what they opened; the IB objects
    other tests leave connected are not this harness's to close, and each of
    them announces its teardown whenever the collector finds it. A
    synchronous connect is therefore made inside ``collector_off()``: what
    is already garbage is torn down as the block opens, where it can cancel
    nothing, and what becomes garbage during the connect waits until the
    block has closed. Two such objects here, one dropped before the block
    and one in the middle of the connect; the connect is made once."""
    waits = _synchronous_retries_without_their_waits(monkeypatch)
    torn_down = []
    wire = harness.Wire(monkeypatch)
    try:
        client = wire.wrapper(client_id=23)
        dropped_during = []

        def drop_one_while_the_connect_is_in_progress():
            if not dropped_during and wire.gateway.sessions and wire.gateway.session.names() == ['startApi']:
                dropped_during.append(_an_ib_object_left_connected('dropped during the connect', torn_down))

        wire.gateway.observers.append(drop_one_while_the_connect_is_in_progress)
        assert gc.isenabled()
        with harness.collector_off():                       # (the scene is set with nothing collected meanwhile)
            _an_ib_object_left_connected('dropped before the block', torn_down)
            before_the_block = list(torn_down)
            with harness.collector_off():                   # the block a synchronous connect is made in
                as_the_block_opened = list(torn_down)
                collecting_inside = gc.isenabled()

                assert client.connect() is client

                after_the_connect = list(torn_down)
            collecting_between = gc.isenabled()
        collecting_after = gc.isenabled()
        gc.collect()
        if before_the_block or not dropped_during or torn_down != ['dropped before the block',
                                                                   'dropped during the connect']:
            raise RuntimeError(f'the scenario did not take place: {before_the_block}, {torn_down}')
        assert as_the_block_opened == ['dropped before the block'], 'what was garbage already was not collected first'
        assert after_the_connect == ['dropped before the block'], 'an IB object was torn down during the connect'
        # each block leaves the collector as it found it: off inside the outer one, on after it
        assert (collecting_inside, collecting_between, collecting_after) == (False, False, True)
        assert wire.connections() == [(harness.HOST, harness.PORT, 23, [harness.ACCOUNT])]
        assert waits == [] and client.ib.isConnected() is True
    finally:
        wire.close()


def test_without_it_the_same_object_collected_in_the_middle_of_a_synchronous_connect_cancels_it(monkeypatch):
    """The control for the test above, and the fact about ib_async it rests
    on: with nothing held back, an IB object that somebody left connected,
    collected while a synchronous connect is in progress, cancels that
    connect - which is then made a second time."""
    waits = _synchronous_retries_without_their_waits(monkeypatch)
    torn_down, announced = [], []
    wire = harness.Wire(monkeypatch)
    try:
        client = wire.wrapper(client_id=23)
        collected = []

        def collect_while_the_connect_is_in_progress():
            if not collected and wire.gateway.sessions and wire.gateway.session.names() == ['startApi']:
                util.globalErrorEvent.connect(announced.append)
                try:
                    collected.append(gc.collect())
                finally:
                    util.globalErrorEvent.disconnect(announced.append)

        wire.gateway.observers.append(collect_while_the_connect_is_in_progress)
        gc.collect()
        gc.disable()                                        # only the collection made by hand, at that instant
        try:
            _an_ib_object_left_connected('left connected', torn_down)
            assert client.connect() is client
        finally:
            gc.enable()
        assert collected and torn_down == ['left connected']
        # its teardown was announced to the whole process, as a socket that disconnected ...
        assert [(type(error), str(error)) for error in announced][:1] == [(ConnectionError, 'Socket disconnect')]
        # ... and the connect in progress - another IB object's - was cancelled, and made again
        cut_short = (harness.HOST, harness.PORT, 23, [])    # it had said who it was when it was cancelled
        assert wire.connections() == [cut_short, (harness.HOST, harness.PORT, 23, [harness.ACCOUNT])]
        assert len(waits) == 1
    finally:
        wire.close()

