"""A refusal built by ``trader_exception`` is ONE line in the log (K4, found 2026-12-20).

An order refused while the API socket was down was logged as a multi-line ERROR whose first
line read only ``place_order()``, with the reason on the lines after it: 23 such entries for
the 23 requests asked during one two-second outage. The log line now carries the cause and
the two connection flags on one line. What the CALLER is answered - the error's own text,
several lines, which other tests hold - is unchanged.
"""
import datetime as dt
import logging
from types import SimpleNamespace

from trader.common.exceptions import TraderException, diagnosis_on_one_line, trader_exception

STARTED = dt.datetime(2026, 12, 20, 9, 0, 0)
CONNECTED = dt.datetime(2026, 12, 20, 9, 0, 5)


def _trader(*, link: bool, storage: bool = True):
    fields = dict(client=SimpleNamespace(is_connected=lambda: link), startup_time=STARTED,
                  last_connect_time=CONNECTED)
    if storage:
        fields['data'] = object()
    return SimpleNamespace(**fields)


def test_the_log_record_is_one_line_with_the_cause_and_the_flags(caplog):
    inner = ConnectionError('Not connected')
    with caplog.at_level(logging.DEBUG):
        error = trader_exception(_trader(link=False), TraderException, 'place_order()', inner)
    (logged,) = [record for record in caplog.records if record.levelno == logging.ERROR]
    line = logged.getMessage()
    assert '\n' not in line
    assert line.startswith('place_order(): ConnectionError: Not connected; ib_connected: False; '
                           'storage_connected: True; ')
    assert 'call_stack' not in line
    # ... and the call stack is kept, one level down
    assert [record for record in caplog.records
            if record.levelno == logging.DEBUG and 'call stack of the refusal above' in record.getMessage()]
    # What the caller is answered is the text it was: several lines, the flags each on its own.
    text = str(error)
    assert text.startswith('place_order()\nstartup_time: ') and 'ib_connected: False\n' in text
    assert 'call_stack:\n' in text and 'inner_exception:\n' in text


def test_a_cause_that_is_itself_several_lines_is_folded_into_the_one():
    error = TraderException('place_order()', True, False, STARTED, CONNECTED,
                            ValueError('first line\n  second line'), ['a', 'b'])
    assert diagnosis_on_one_line(error) == (
        'place_order(): ValueError: first line second line; ib_connected: False; storage_connected: True; '
        f'last_connect_time: {CONNECTED}; startup_time: {STARTED}')


def test_with_no_cause_the_line_is_the_message_and_the_flags():
    error = TraderException('subscribe failed', False, True, STARTED, CONNECTED)
    assert diagnosis_on_one_line(error).startswith('subscribe failed; ib_connected: True; storage_connected: False; ')
    assert diagnosis_on_one_line(RuntimeError('some\nother error')) == 'some other error'
