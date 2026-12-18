"""An order's notes about the position picture do not pass from one test to the next.

The trader keeps three notes per order while it decides whether the order waits for the
position picture (``trading_runtime._PICTURE_WAIT_ENDS``, ``_ROW_WITHOUT_SIZE``,
``_PICTURE_QUESTION_FAILED``). In the service every request is a task of its own and its
handler opens them afresh (``position_picture_wait_begins``). A test process is one thread:
without the autouse fixture in ``tests/conftest.py`` a note one test leaves is the next
test's, and a test that asks ``Trader._position_picture_behind`` for the same fixture conId
is answered "behind" for a row nobody read. The first whole run with the rule in the tree
showed it: 21 tests of ``tests/test_position_picture_after_a_restart.py`` passed alone and
failed after other files of their shard.

The two tests below are a pair, in this order: the first leaves every note as a test that
ended badly would, the second is the next test. Run alone, the second says nothing; run
after the first (the file as a whole), it fails without the fixture.
"""
from trader.trading import trading_runtime

CONID = 4391        # the conId most fixtures of this suite use


def test_a_test_that_leaves_every_note_behind():
    trading_runtime._ROW_WITHOUT_SIZE.set(CONID)
    trading_runtime._PICTURE_WAIT_ENDS.set(12.5)
    trading_runtime._PICTURE_QUESTION_FAILED.set(True)
    assert trading_runtime._ROW_WITHOUT_SIZE.get() == CONID


def test_the_next_test_starts_as_a_request_does():
    assert trading_runtime._ROW_WITHOUT_SIZE.get() is None
    assert trading_runtime._PICTURE_WAIT_ENDS.get() is None
    assert trading_runtime._PICTURE_QUESTION_FAILED.get() is False
