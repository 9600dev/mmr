"""The logging configuration is applied once per process (BUG-448).

``setup_logging`` used to read the YAML and run ``dictConfig`` again for every
logger name it had not seen: some thirty modules ask at import, several of them
are first imported inside a function, and each such first import closed and
rebuilt every handler and reset every configured level. Whatever a process had
set while running was undone at that moment: ``trader_service --debug`` lost its
verbose IB logging the first time it read a proposal (the proposal store is only
ever imported inside functions), a service started quiet stopped being quiet,
and a handler put on the root logger by hand was gone.

The property needs an interpreter in which the configuration has not been
applied, and in this one it long has been - so each case runs in a child
process (the pattern of tests/test_reconnect_harness_alone.py). The child
inherits the suite's scratch configuration and log directories.
"""
import json
import os
import subprocess
import sys

import pytest

TESTS = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(TESTS)

PRELUDE = r'''
import json, logging, sys
sys.path[:0] = [%(root)r]
from trader.common import logging_helper
from trader.common.logging_helper import LogLevels, set_all_log_level, setup_logging

IB = ('ib_async.client', 'ib_async.wrapper', 'ib_async.ib')


class ByHand(logging.Handler):
    def emit(self, record):
        pass


def state(by_hand):
    root = logging.getLogger()
    return {'by_hand_on_root': by_hand in root.handlers,
            'root_level': root.level,
            'ib_levels': sorted({logging.getLogger(name).level for name in IB}),
            'root_handlers': len(root.handlers)}


setup_logging(module_name='the_first_module')          # the first call in the process applies the configuration
configured = state(None)
by_hand = ByHand()
logging.getLogger().addHandler(by_hand)                # a debugging session, pytest's capture, a muted console
set_all_log_level(LogLevels.DEBUG)                     # what `trader_service --debug` does at start
'''

REPORT = r'''
print('REPORT ' + json.dumps({'configured': configured, 'after': state(by_hand)}))
'''


def _in_a_fresh_interpreter(body: str) -> dict:
    script = (PRELUDE % {'root': ROOT}) + body + REPORT
    done = subprocess.run([sys.executable, '-c', script], capture_output=True, text=True, timeout=300,
                          cwd=ROOT, env=dict(os.environ))
    assert done.returncode == 0, done.stderr[-4000:]
    (line,) = [line for line in done.stdout.splitlines() if line.startswith('REPORT ')]
    return json.loads(line[len('REPORT '):])


def test_a_second_modules_first_logger_leaves_what_was_set_at_run_time():
    """The entry's own case: after the first ``setup_logging`` a handler added by
    hand to the root logger and a level set with ``set_all_log_level`` both
    survive a second module's first ``setup_logging``. Both were undone."""
    report = _in_a_fresh_interpreter(r'''
logger = setup_logging(module_name='a_second_module')
assert logger is logging.getLogger('a_second_module')
''')
    # the configuration states the root at NOTSET and the IB loggers at WARNING: that is what a
    # second application puts back
    assert report['configured']['root_level'] == 0 and report['configured']['ib_levels'] == [30]
    assert report['after']['by_hand_on_root'] is True
    assert report['after']['root_level'] == 10
    assert report['after']['ib_levels'] == [10]


def test_a_module_first_imported_inside_a_function_leaves_it_too():
    """The real late import: the proposal store sets up its own logger and nothing
    imports it at module level, so a service first imports it while handling a
    proposal - long after it applied its run-time switches."""
    report = _in_a_fresh_interpreter(r'''
assert 'trader.data.proposal_store' not in sys.modules
import trader.data.proposal_store                      # as trader_service_api does inside a handler
assert 'proposal_store' in logging_helper.global_loggers or len(logging_helper.global_loggers) > 1
''')
    assert report['after']['by_hand_on_root'] is True
    assert report['after']['root_level'] == 10
    assert report['after']['ib_levels'] == [10]


def test_the_name_asked_first_is_handed_out_again_untouched():
    """Control: a name that was already seen never re-applied anything."""
    report = _in_a_fresh_interpreter(r'''
assert setup_logging(module_name='the_first_module') is logging.getLogger('the_first_module')
''')
    assert report['after']['by_hand_on_root'] is True and report['after']['root_level'] == 10


def test_applying_it_again_is_something_a_caller_asks_for():
    """A test of the logging set-up that replaced the configuration puts the
    session's back by asking: ``reapply=True`` reads and applies the file again,
    which resets the configured levels and rebuilds the root's handlers."""
    report = _in_a_fresh_interpreter(r'''
setup_logging(module_name='root', reapply=True)
''')
    assert report['after']['by_hand_on_root'] is False
    assert report['after']['root_level'] == 0
    assert report['after']['ib_levels'] == [30]
    assert report['after']['root_handlers'] == report['configured']['root_handlers']


@pytest.mark.parametrize('names', [('a', 'b', 'c', 'a', 'd')])
def test_every_name_gets_its_own_logger(names):
    """Handing out loggers is all a later call does - and it still does it."""
    from trader.common import logging_helper
    import logging

    for name in names:
        unique = f'applied_once_{name}'
        assert logging_helper.setup_logging(module_name=unique) is logging.getLogger(unique)
        assert logging_helper.global_loggers[unique] is logging.getLogger(unique)
