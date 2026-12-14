"""A command keeps its screen clean without throwing its log records away (BUG-447).

Unless ``--debug`` was given, every ``mmr`` command and the interactive prompt
switched Python's logging OFF for the whole process, to keep tables and the
``--json`` document clean. The switch discarded the records: the ERROR that
``approve`` logs when an order went out that the proposal ledger does not show
(fix unit U05), and the SDK's warnings, were written nowhere when an operator
typed the command.

Now: the screen is exactly what it was - no record reaches any handler while a
command runs, also not one attached in the middle of it - and what the command
or the prompt logs at WARNING or above is in ONE file of the command line's own
(``cli.log`` in the log directory), each line carrying the command's name and
the process id. The service-named files (``trader_service_*``,
``strategy_service_*``, ``data_service_*`` - what the three monitor scripts
select the newest non-empty one of) are not written by a command.

The entry point is run in a child interpreter where the process's own state is
the subject (the pattern of tests/test_reconnect_harness_alone.py), and in
process where a real SDK object is needed.
"""
import argparse
import json
import logging
import os
import re
import subprocess
import sys
import time

import pytest

from approve_pipeline_fakes import ES_FUTURE, RecordingRpc, make_sdk
from trader import mmr_cli as cli
from trader.common import logging_helper

TESTS = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(TESTS)

LEDGER_LINE = 'order(s) [7] were submitted, but the proposal is FAILED, not APPROVED'

# `mmr <argv>` with an SDK whose call logs what the real one logs. The loggers
# named `trading_runtime`, `strategy_runtime` and `ib_history` are the ones the
# configuration routes into trader_service_<stamp>.log, strategy_service_<stamp>.log
# and data_service_<stamp>.log, and a command's process is one the role filter
# lets through.
THE_ENTRY_POINT = r'''
import logging, sys
sys.path[:0] = [%(root)r]
from trader import mmr_cli as cli


def what_a_command_logs():
    logging.getLogger('trader.sdk').error(%(ledger)r)
    logging.getLogger('trading_runtime').error('TRADER-NAMED')
    logging.getLogger('strategy_runtime').warning('STRATEGY-NAMED')
    logging.getLogger('ib_history').warning('DATA-NAMED')
    logging.getLogger('trader.sdk').info('AN-INFO-LINE')
    # a module with its own logger, first imported inside a function
    assert 'trader.data.proposal_store' not in sys.modules
    import trader.data.proposal_store as late
    late.logging.warning('AFTER-A-LATE-IMPORT')
    # what the vendor's REST client does when it is first imported: a logger of
    # its own with a handler on standard output
    vendor = logging.getLogger('RESTClient')
    vendor.addHandler(logging.StreamHandler(sys.stdout))
    vendor.error('VENDOR-LINE')
    # configured not to propagate and given no handler: logging's last resort
    # (standard error) is what answers for it when logging is on
    logging.getLogger('urllib3').warning('NO-HANDLER-OF-ITS-OWN')


class Sdk:
    numeric_symbol_guard = False

    def connect(self, **kwargs):
        pass

    def close(self):
        pass

    def status(self):
        what_a_command_logs()
        return {'ok': True}


def at_the_prompt(mmr):
    logging.getLogger('trader.sdk').warning('AT-THE-PROMPT')
    logging.getLogger('trading_runtime').error('TRADER-NAMED')


def when_the_interpreter_exits():
    logging.getLogger('trader.sdk').error('FROM-AN-ATEXIT-HOOK')
    logging.getLogger('trading_runtime').error('FROM-AN-ATEXIT-HOOK')


cli.MMR = Sdk
cli.repl = at_the_prompt
sys.argv = ['mmr'] + %(argv)r
cli.main()
# The command is over and the process is not: a thread still running, an atexit
# hook, asyncio's 'Task was destroyed' at shutdown all log from here on. (The
# hook is registered after logging's own, so it runs BEFORE the handlers are
# closed: a record that is let through is written.)
import atexit
atexit.register(when_the_interpreter_exits)
logging.getLogger('trader.sdk').error('AFTER-MAIN-RETURNED')
logging.getLogger('trading_runtime').error('AFTER-MAIN-RETURNED')
logging.getLogger().critical('AFTER-MAIN-RETURNED')
'''
EVERY_LINE = [LEDGER_LINE, 'TRADER-NAMED', 'STRATEGY-NAMED', 'DATA-NAMED', 'AFTER-A-LATE-IMPORT', 'VENDOR-LINE',
              'NO-HANDLER-OF-ITS-OWN']
AFTER_THE_COMMAND = ['AFTER-MAIN-RETURNED', 'FROM-AN-ATEXIT-HOOK']


class Ran:
    def __init__(self, argv, log_dir):
        script = THE_ENTRY_POINT % {'root': ROOT, 'ledger': LEDGER_LINE, 'argv': list(argv)}
        environment = dict(os.environ, MMR_LOG_DIR=str(log_dir), MMR_NO_CONTAINER_PROXY='1', COLUMNS='400')
        environment.pop('MMR_ROLE', None)
        process = subprocess.Popen([sys.executable, '-c', script], stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                   text=True, cwd=ROOT, env=environment)
        self.out, self.err = process.communicate(timeout=300)
        self.pid, self.code, self.log_dir = process.pid, process.returncode, log_dir
        assert self.code == 0, self.err[-4000:]

    def no_record_on_standard_error(self) -> None:
        """Not `== ''`: an interpreter may say something of its own there (a
        deprecation warning of a library). No record, and no traceback."""
        for text in EVERY_LINE + AFTER_THE_COMMAND + ['AN-INFO-LINE', 'AT-THE-PROMPT', 'Traceback',
                                                      '--- Logging error ---']:
            assert text not in self.err, self.err[-2000:]

    def files(self) -> dict:
        return {name: os.path.getsize(os.path.join(self.log_dir, name)) for name in sorted(os.listdir(self.log_dir))}

    def command_line_log(self) -> list:
        path = os.path.join(self.log_dir, 'cli.log')
        if not os.path.exists(path):
            return []
        with open(path, encoding='utf8') as f:
            return f.read().splitlines()


# --------------------------------------------------------------------------
# the entry point, as a process
# --------------------------------------------------------------------------

def test_a_command_keeps_its_records_and_its_screen(tmp_path):
    """`mmr --json status` whose SDK call logs an ERROR: standard output is the
    one JSON document, standard error is empty, and the records at WARNING and
    above are in the command line's file - each with the command and the pid."""
    ran = Ran(['--json', 'status'], tmp_path)

    assert json.loads(ran.out) == {'data': {'ok': True}, 'title': 'Status'}
    ran.no_record_on_standard_error()

    lines = ran.command_line_log()
    for text in EVERY_LINE:
        (line,) = [line for line in lines if text in line]
        assert f'[mmr status pid={ran.pid}]' in line
    assert len(lines) == len(EVERY_LINE)                         # nothing below WARNING: no AN-INFO-LINE
    (ledger,) = [line for line in lines if LEDGER_LINE in line]
    assert '::trader.sdk::ERROR::' in ledger and re.match(r'\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}', ledger)


def test_a_command_writes_no_file_but_its_own(tmp_path):
    """The monitors follow the newest non-empty strategy_service_* /
    trader_service_* file; a command's process has its own stamped set of those
    names. It leaves none behind - also after a function-local import of a
    module with its own logger - and nothing else either: ONE file."""
    ran = Ran(['--json', 'status'], tmp_path)
    written = ran.files()
    assert [name for name in written if '_service_' in name] == []
    assert list(written) == ['cli.log'] and written['cli.log'] > 0


def test_a_table_command_shows_no_record_either(tmp_path):
    ran = Ran(['status'], tmp_path)
    for text in EVERY_LINE + ['AN-INFO-LINE']:
        assert text not in ran.out and text not in ran.err
    assert len(ran.command_line_log()) == len(EVERY_LINE)


def test_the_prompt_keeps_its_records_too(tmp_path):
    ran = Ran([], tmp_path)
    assert ran.out == ''
    ran.no_record_on_standard_error()
    lines = ran.command_line_log()
    assert len(lines) == 2 and all(f'[mmr (interactive) pid={ran.pid}]' in line for line in lines)
    assert 'AT-THE-PROMPT' in lines[0] and 'TRADER-NAMED' in lines[1]
    assert list(ran.files()) == ['cli.log']


@pytest.mark.parametrize('argv', [['--json', 'status'], ['status'], []], ids=['json', 'table', 'the prompt'])
def test_what_is_logged_once_the_command_is_over_reaches_no_screen_and_no_file(tmp_path, argv):
    """main() has returned and the process lives on for a moment: a thread that
    is still running, an atexit hook, asyncio's 'Task was destroyed' at
    shutdown. Logging used to be OFF for the whole process, so none of that
    was ever on the screen. It still is not: an ERROR logged after main()
    returned and one from an atexit hook are on neither stream, and `--json`
    is still ONE document. It is not put in a file either: the command line's
    file holds what the command logged, and what came after it makes no
    service-named file."""
    ran = Ran(argv, tmp_path)

    for text in AFTER_THE_COMMAND:
        assert text not in ran.out, ran.out[-2000:]
    ran.no_record_on_standard_error()
    if argv == ['--json', 'status']:
        assert json.loads(ran.out) == {'data': {'ok': True}, 'title': 'Status'}
    if not argv:
        assert ran.out == ''

    lines = ran.command_line_log()
    assert len(lines) == (len(EVERY_LINE) if argv else 2)
    assert [line for line in lines if any(text in line for text in AFTER_THE_COMMAND)] == []
    assert list(ran.files()) == ['cli.log']


def test_debug_shows_the_records_on_screen_as_before(tmp_path):
    """Control: `--debug` is what it was. The records are on the screen and the
    command line's file is not written."""
    ran = Ran(['--debug', '--json', 'status'], tmp_path)
    screen = ran.out + ran.err
    assert 'TRADER-NAMED' in screen and 'AN-INFO-LINE' in screen and 'VENDOR-LINE' in screen
    assert 'cli.log' not in ran.files()


# --------------------------------------------------------------------------
# the entry point, in this process
# --------------------------------------------------------------------------

@pytest.fixture
def entry_point(monkeypatch, tmp_path):
    """`main()` here, with logging left as this process has it when it returns:
    the process-wide threshold is not this process's to lose (as
    tests/agent_surface_harness.py arranges), and what main() switched on it
    switches off itself."""
    monkeypatch.setattr(logging_helper, 'MMR_LOG_DIR', str(tmp_path))
    monkeypatch.setattr(logging, 'disable', lambda *args, **kwargs: None)
    monkeypatch.setattr(cli, '_maybe_proxy_to_container', lambda cmd=None: None)
    monkeypatch.setattr(cli, '_exit_code', 0)
    monkeypatch.setattr(cli, '_json_mode', cli._json_mode)
    monkeypatch.delenv('MMR_ROLE', raising=False)

    def run(argv, sdk):
        monkeypatch.setattr(cli, 'MMR', lambda: sdk)
        monkeypatch.setattr(sys, 'argv', ['mmr', *argv])
        try:
            cli.main()
        except SystemExit as ex:
            return ex.code
        return 0

    run.log = tmp_path / 'cli.log'
    return run


def _lose_the_final_transition(store, proposal_id) -> None:
    """Another writer retires the claim while the order is in flight (what
    tests/test_approve_unrecorded_submission.py calls 'failed')."""
    real, done = store.try_transition, []

    def another_writer_wins(id, from_status, to_status, **kwargs):
        if (from_status, to_status) == ('APPROVED', 'EXECUTED') and not done:
            done.append(True)
            assert real(id, 'APPROVED', 'FAILED', rejection_reason='another writer')
        return real(id, from_status, to_status, **kwargs)

    store.try_transition = another_writer_wins


def test_approve_of_a_proposal_retired_in_flight_leaves_the_error_line_in_the_file(
        entry_point, tmp_duckdb_path, capsys):
    """With fix unit U05: `mmr approve N` whose proposal row is retired while the
    order is in flight. The ERROR 'order(s) ... were submitted, but the
    proposal is FAILED, not APPROVED' was logged by the SDK and reached nobody
    who typed the command; it is in the command line's file now. What the
    command ANSWERS is unchanged (and is the owner's: decision 115)."""
    rpc = RecordingRpc()
    sdk = make_sdk(tmp_duckdb_path, rpc, proposal_ttl_hours=24)
    sdk.connect, sdk.close = (lambda **kwargs: None), (lambda: None)
    proposal_id, _, _ = sdk.propose('ES', 'SELL', quantity=3.0, **ES_FUTURE.hints)
    _lose_the_final_transition(sdk._proposal_store(), proposal_id)
    capsys.readouterr()

    entry_point(['--json', 'approve', str(proposal_id)], sdk)

    (order,) = rpc.trader.orders_for(proposal_id)                       # the order went out, once
    out = capsys.readouterr().out
    assert 'were submitted, but the proposal is' not in out
    json.loads(out)                                                     # one document, as before
    (line,) = [line for line in run_log(entry_point) if '::ERROR::' in line]
    assert f"order(s) [{order['order_id']}] were submitted, but the proposal is FAILED, not APPROVED" in line
    assert f'::trader.sdk::ERROR::[mmr approve pid={os.getpid()}]' in line


def run_log(entry_point) -> list:
    return entry_point.log.read_text(encoding='utf8').splitlines() if entry_point.log.exists() else []


def test_the_label_is_the_commands_name_and_never_its_arguments(entry_point, monkeypatch):
    """`approve --approver-key` is a command line, and the file is on the shared
    log directory: a line names the command, not what was typed after it."""
    asked = []
    real = logging_helper.command_line_logging
    monkeypatch.setattr(logging_helper, 'command_line_logging',
                        lambda command, *args, **kwargs: asked.append((command, args, kwargs)) or real(command))
    monkeypatch.setattr(cli, 'dispatch', lambda mmr, args: logging.getLogger('trader.sdk').warning('A-WARNING'))
    sdk = argparse.Namespace(connect=lambda **kwargs: None, close=lambda: None)

    entry_point(['approve', '3', '--approver-key', 'k3y-0f-the-appr0ver'], sdk)

    assert asked == [('approve', (), {})]
    (line,) = run_log(entry_point)
    assert '[mmr approve pid=' in line and 'A-WARNING' in line and 'k3y' not in line


def test_main_leaves_this_process_as_it_found_it(entry_point):
    """What main() switches on while a command runs it switches off when the
    command is over: a caller that lives on (a test, an embedding) gets its
    loggers, its handlers and its logger class back."""
    class Hears(logging.Handler):
        heard: list = []

        def emit(self, record):
            self.heard.append(record.getMessage())

    hears, root = Hears(), logging.getLogger()
    root.addHandler(hears)
    before = (logging.getLoggerClass(), list(root.filters), list(logging.getLogger('trader.sdk').filters))
    try:
        sdk = argparse.Namespace(connect=lambda **kwargs: None, close=lambda: None, numeric_symbol_guard=False,
                                 status=lambda: logging.getLogger('trader.sdk').error('DURING') or {'ok': True})
        entry_point(['--json', 'status'], sdk)
        assert hears.heard == []                                         # during the command: no handler
        logging.getLogger('trader.sdk').error('AFTERWARDS')
        logging.getLogger('made_after_the_command').error('AFTERWARDS-TOO')
        assert hears.heard == ['AFTERWARDS', 'AFTERWARDS-TOO']
        assert (logging.getLoggerClass(), list(root.filters), list(logging.getLogger('trader.sdk').filters)) == before
        assert [line for line in run_log(entry_point) if 'AFTERWARDS' in line] == []
    finally:
        root.removeHandler(hears)
        if logging_helper._command_line_restore is not None:             # a failure here is not the next test's
            logging_helper._command_line_restore()


def test_the_prompt_leaves_this_process_as_it_found_it(entry_point, monkeypatch):
    """The same for the other branch of main(): `mmr` with no arguments. When
    the prompt is left, what main() switched on is switched off - the logger
    class, the filters on the root and on a logger that existed before, and a
    record logged afterwards reaches the handlers again and not the command
    line's file. And the process-wide threshold is asked for twice, in this
    order: nothing below WARNING while the prompt is up, nothing at all for
    what is left of the process once it is left."""
    class Hears(logging.Handler):
        heard: list = []

        def emit(self, record):
            self.heard.append(record.getMessage())

    thresholds = []
    monkeypatch.setattr(logging, 'disable', lambda level=logging.CRITICAL: thresholds.append(level))
    monkeypatch.setattr(cli, 'repl', lambda mmr: logging.getLogger('trader.sdk').warning('AT-THE-PROMPT'))
    hears, root = Hears(), logging.getLogger()
    root.addHandler(hears)
    before = (logging.getLoggerClass(), list(root.filters), list(logging.getLogger('trader.sdk').filters))
    try:
        sdk = argparse.Namespace(connect=lambda **kwargs: None, close=lambda: None)
        assert entry_point([], sdk) == 0
        assert hears.heard == []                                         # at the prompt: no handler
        (line,) = run_log(entry_point)
        assert f'[mmr (interactive) pid={os.getpid()}]' in line and 'AT-THE-PROMPT' in line
        logging.getLogger('trader.sdk').error('AFTERWARDS')
        logging.getLogger('made_after_the_prompt').error('AFTERWARDS-TOO')
        assert hears.heard == ['AFTERWARDS', 'AFTERWARDS-TOO']
        assert (logging.getLoggerClass(), list(root.filters), list(logging.getLogger('trader.sdk').filters)) == before
        assert [line for line in run_log(entry_point) if 'AFTERWARDS' in line] == []
        assert logging_helper._command_line_restore is None
        assert thresholds == [logging.INFO, logging.CRITICAL]
    finally:
        root.removeHandler(hears)
        if logging_helper._command_line_restore is not None:             # a failure here is not the next test's
            logging_helper._command_line_restore()


# --------------------------------------------------------------------------
# the mechanism
# --------------------------------------------------------------------------

@pytest.fixture
def command(tmp_path):
    restores = []

    def start(name='status', log_dir=None):
        restores.append(logging_helper.command_line_logging(name, log_dir=str(log_dir or tmp_path)))
        return restores[-1]

    start.log = tmp_path / 'cli.log'
    yield start
    for restore in reversed(restores):
        restore()
    assert logging_helper._command_line_restore is None


def test_a_logger_and_a_handler_that_appear_during_the_command_are_covered(command, capsys):
    """The vendor's REST client is imported in the middle of a command and puts a
    handler on standard output on a logger of its own: neither a logger made
    after the switch nor a handler attached after it reaches the screen."""
    known = logging.getLogger('known_before_the_command')
    command()
    late = logging.getLogger(f'made_during_the_command_{time.time_ns()}')
    late.addHandler(logging.StreamHandler(sys.stdout))
    known.addHandler(on_known := logging.StreamHandler(sys.stderr))
    try:
        late.error('FROM-A-LATE-LOGGER')
        known.error('TO-A-LATE-HANDLER')
        logging.getLogger().critical('ON-THE-ROOT')
    finally:
        known.removeHandler(on_known)
    screen = capsys.readouterr()
    assert screen.out == '' and screen.err == ''
    text = command.log.read_text(encoding='utf8')
    assert 'FROM-A-LATE-LOGGER' in text and 'TO-A-LATE-HANDLER' in text and 'ON-THE-ROOT' in text


def test_below_warning_nothing_is_kept(command):
    command()
    logging.getLogger('trader.sdk').info('AN-INFO')
    logging.getLogger('trader.sdk').debug('A-DEBUG')
    assert not command.log.exists()                                      # and a silent command leaves no file
    logging.getLogger('trader.sdk').warning('A-WARNING')
    assert command.log.read_text(encoding='utf8').count('\n') == 1


def test_a_file_that_cannot_be_written_costs_the_command_nothing(command, tmp_path, capsys):
    """The log directory is not there to be written (another uid's, a file in
    its place): the records are dropped as all of them used to be - no
    exception, and no traceback on the operator's screen."""
    in_the_way = tmp_path / 'not_a_directory'
    in_the_way.write_text('')
    restore = command(log_dir=in_the_way)
    logging.getLogger('trader.sdk').error('NOWHERE-TO-GO')
    restore()
    screen = capsys.readouterr()
    assert screen.out == '' and screen.err == ''
    assert in_the_way.read_text() == '' and not command.log.exists()


def test_a_record_that_cannot_be_formatted_is_dropped_without_a_traceback(command, capsys):
    command()
    logging.getLogger('trader.sdk').error('%d shares', 'not a number')
    logging.getLogger('trader.sdk').error('THE-NEXT-ONE')
    screen = capsys.readouterr()
    assert screen.out == '' and screen.err == ''
    assert 'THE-NEXT-ONE' in command.log.read_text(encoding='utf8')


def test_a_second_command_ends_the_first(command):
    first = command('status')
    command('orders')
    logging.getLogger('trader.sdk').warning('ONCE')
    first()                                                              # stale: changes nothing
    logging.getLogger('trader.sdk').warning('TWICE')
    lines = command.log.read_text(encoding='utf8').splitlines()
    assert len(lines) == 2 and all('[mmr orders pid=' in line for line in lines)


def test_log_retention_leaves_the_command_lines_file_alone(tmp_path):
    """It is not session-stamped: it rotates in place under its own bound, like
    debug.log, so retention - which removes stamped sessions - never takes it."""
    long_ago = time.time() - 400 * 86400
    names = ['cli.log', 'cli.log.1', 'trader_service_2020-01-01_00-00-00.log']
    for name in names:
        (tmp_path / name).write_text('x')
        os.utime(tmp_path / name, (long_ago, long_ago))
    deleted = logging_helper.prune_old_logs(str(tmp_path), max_age_days=14, logger=logging.getLogger('retention-test'))
    assert [os.path.basename(path) for path in deleted] == ['trader_service_2020-01-01_00-00-00.log']
    assert sorted(os.listdir(tmp_path)) == ['cli.log', 'cli.log.1']


def test_json_status_leaves_the_process_threshold_as_it_was(monkeypatch, capsys):
    """`--json status` used to switch logging off for the call and then fully
    ON - not back to what it was - so at the prompt one `status --json`
    undid the switch for the rest of the session."""
    monkeypatch.setattr(cli, '_json_mode', cli._json_mode)
    monkeypatch.setattr(cli, '_exit_code', 0)
    threshold = logging.root.manager.disable
    logging.disable(logging.INFO)
    try:
        sdk = argparse.Namespace(status=lambda: {'ok': True}, numeric_symbol_guard=False)
        cli.dispatch(sdk, cli.build_parser().parse_args(['--json', 'status']))
        assert logging.root.manager.disable == logging.INFO
    finally:
        logging.disable(threshold)
    assert json.loads(capsys.readouterr().out) == {'data': {'ok': True}, 'title': 'Status'}
