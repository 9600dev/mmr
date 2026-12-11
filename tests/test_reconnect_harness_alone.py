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
"""
import json
import os
import subprocess
import sys

TESTS = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(TESTS)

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
