"""A service writes its log in a thread, not on its event loop.

Every record used to be written and flushed to three files and the console
before the next callback of the loop ran. The files are on a host bind mount;
while that mount stalled so did the loop, and with it order events, RPC replies
and exits. ``logging_helper.log_writes_in_a_thread`` queues the records of the
handlers logging.yaml declares; one thread writes them. Stated here:

  1. a handler that does not come back does not hold the thread that logs;
  2. what is written, and in which order, is what was written before;
  3. levels, filters (the one that keeps another service's records out) and a
     handler that is not the configuration's (pytest's caplog) work as before;
  4. a queue that is full takes nothing below ERROR, goes on taking errors, and
     what it did not take is counted and said;
  5. the end writes what is waiting, waits no longer than its bound, and gives
     the handlers back;
  6. each of the three services runs in it.
"""
import logging
import logging.handlers
import os
import subprocess
import sys
import textwrap
import threading
import time

import pytest

from trader.common import logging_helper
from trader.common.logging_helper import _LogWriter, log_writes_in_a_thread, ServiceRoleFilter


class _Held(logging.Handler):
    """A handler whose write does not come back until the test says so."""

    def __init__(self):
        super().__init__()
        self.go = threading.Event()
        self.written = []

    def emit(self, record):
        assert self.go.wait(30)
        self.written.append(self.format(record))


@pytest.fixture
def configured(monkeypatch):
    """A logger with one handler of the configuration, and only it: the session's own are left alone."""
    handler = _Held()
    logger = logging.getLogger('log_writer_under_test')
    logger.setLevel(logging.DEBUG)
    logger.propagate = False
    logger.addHandler(handler)
    monkeypatch.setattr(logging_helper, '_configured_handlers', lambda: [handler])
    yield logger, handler
    handler.go.set()
    logging_helper.finish_log_writes()
    logger.removeHandler(handler)
    logger.propagate = True


def test_a_write_that_does_not_come_back_does_not_hold_the_thread_that_logs(configured):
    logger, handler = configured
    with log_writes_in_a_thread():
        started = time.monotonic()
        for number in range(200):
            logger.info('line %d', number)
        took = time.monotonic() - started
        assert handler.written == [] and took < 5
        handler.go.set()
    assert handler.written == [f'line {number}' for number in range(200)]


def test_the_text_is_made_when_it_is_logged_not_when_it_is_written(configured):
    logger, handler = configured
    book = {'AMD': 100}
    with log_writes_in_a_thread():
        logger.info('held: %s', book)
        book['AMD'] = 0
        handler.go.set()
    assert handler.written == ["held: {'AMD': 100}"]


def _log_a_bit_of_everything(logger):
    logger.debug('plain')
    logger.info('with %s and %d', 'arguments', 3)
    logger.warning('100% of it, no arguments')
    logger.info('mapped %(a)s', {'a': 1})
    try:
        raise ValueError('inside')
    except ValueError:
        logger.exception('failed for %s', 'AMD')
    logger.error('where', stack_info=True)
    logger.info('unicode \u2014 \u20ac')


def test_the_file_is_the_one_a_direct_write_makes(tmp_path, monkeypatch):
    def written(path, threaded):
        handler = logging.handlers.RotatingFileHandler(path, encoding='utf8')
        handler.setFormatter(logging.Formatter('%(name)s::%(levelname)s::%(funcName)s::%(message)s'))
        logger = logging.getLogger('log_writer_same_text')
        logger.setLevel(logging.DEBUG)
        logger.propagate = False
        logger.addHandler(handler)
        monkeypatch.setattr(logging_helper, '_configured_handlers', lambda: [handler])
        try:
            if threaded:
                with log_writes_in_a_thread():
                    _log_a_bit_of_everything(logger)
            else:
                _log_a_bit_of_everything(logger)
        finally:
            logger.removeHandler(handler)
            handler.close()
        text = path.read_text(encoding='utf8')
        return text[:text.index('Stack (most recent call last)')], text[text.index('unicode') - 60:]

    assert written(tmp_path / 'thread.log', True) == written(tmp_path / 'direct.log', False)


def test_a_level_set_while_it_runs_and_the_other_services_filter_hold(configured):
    logger, handler = configured
    handler.go.set()
    with log_writes_in_a_thread():
        logger.setLevel(logging.WARNING)
        logger.info('below the logger')
        logger.setLevel(logging.DEBUG)
        handler.setLevel(logging.ERROR)
        logger.warning('below the handler')
        handler.setLevel(logging.DEBUG)
        handler.addFilter(ServiceRoleFilter(role='data_service', process_role='trader_service'))
        logger.error('of another service')
        handler.filters.clear()
        logger.info('kept')
    assert handler.written == ['kept']


def test_a_handler_that_is_not_the_configurations_is_written_at_once(configured, caplog):
    """caplog, and whatever a vendor client attaches to its own logger."""
    logger, _handler = configured
    logger.addHandler(caplog.handler)
    try:
        with log_writes_in_a_thread():
            logger.info('seen %s', 'at once')
            (record,) = [r for r in caplog.records if r.name == logger.name]
            assert (record.getMessage(), record.msg, record.args) == ('seen at once', 'seen %s', ('at once',))
            _handler.go.set()
    finally:
        logger.removeHandler(caplog.handler)


def test_a_full_queue_takes_errors_and_says_what_it_did_not_take(configured, monkeypatch):
    logger, handler = configured
    monkeypatch.setattr(_LogWriter, 'LIMIT', 10)
    monkeypatch.setattr(_LogWriter, 'ERROR_LIMIT', 20)
    with log_writes_in_a_thread():
        for number in range(50):
            logger.info('info %d', number)
        for number in range(5):
            logger.error('error %d', number)
        handler.go.set()
    lines = handler.written
    assert [line for line in lines if line.startswith('error')] == [f'error {number}' for number in range(5)]
    kept = [line for line in lines if line.startswith('info')]
    assert kept == [f'info {number}' for number in range(len(kept))] and 10 <= len(kept) <= 11
    (said,) = [line for line in lines if 'not written' in line]
    assert said.startswith(f'{50 - len(kept)} log records were not written (0 of them at ERROR or above)')


def test_an_error_beyond_the_last_bound_is_counted_as_one(configured, monkeypatch):
    logger, handler = configured
    monkeypatch.setattr(_LogWriter, 'LIMIT', 5)
    monkeypatch.setattr(_LogWriter, 'ERROR_LIMIT', 10)
    with log_writes_in_a_thread():
        for number in range(40):
            logger.error('error %d', number)
        handler.go.set()
    kept = [line for line in handler.written if line.startswith('error')]
    (said,) = [line for line in handler.written if 'not written' in line]
    missing = 40 - len(kept)
    assert missing >= 29 and said.startswith(
        f'{missing} log records were not written ({missing} of them at ERROR or above)')


def test_after_the_end_a_record_is_written_where_it_is_logged(configured):
    logger, handler = configured
    handler.go.set()
    with log_writes_in_a_thread():
        logger.info('queued')
    assert 'handle' not in vars(handler)
    logger.info('direct')
    assert handler.written == ['queued', 'direct']


def test_a_process_whose_log_write_never_ends_still_ends(tmp_path):
    """The bound of the end, on a process of its own: the write is stuck for good."""
    script = tmp_path / 'stuck.py'
    script.write_text(textwrap.dedent('''
        import logging, threading
        from trader.common import logging_helper
        class Stuck(logging.Handler):
            def emit(self, record):
                threading.Event().wait()
        handler = Stuck()
        logging_helper._configured_handlers = lambda: [handler]
        logging_helper._LogWriter.DRAIN_S = 0.5
        log = logging.getLogger('stuck'); log.addHandler(handler); log.propagate = False
        with logging_helper.log_writes_in_a_thread():
            log.error('first'); log.error('second')
        print('the end was reached')
    '''))
    ended = subprocess.run([sys.executable, str(script)], capture_output=True, text=True, timeout=60,
                           cwd=os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                           env={**os.environ, 'PYTHONPATH': os.path.dirname(os.path.dirname(os.path.abspath(__file__)))})
    assert ended.returncode == 0, ended.stderr
    assert 'the end was reached' in ended.stdout
    assert 'log record(s) were still waiting to be written' in ended.stderr


@pytest.mark.parametrize('service', ['trader_service', 'strategy_service', 'data_service'])
def test_each_service_runs_with_its_log_writes_in_a_thread(service, monkeypatch):
    import importlib
    module = importlib.import_module(f'trader.{service}')
    handler, seen = logging.NullHandler(), []
    monkeypatch.setattr(logging_helper, '_configured_handlers', lambda: [handler])
    monkeypatch.setattr(module, 'prune_old_logs', lambda **_: [])
    monkeypatch.setattr(sys, 'argv', [service])

    def create(_config):
        seen.append('handle' in vars(handler))
        raise RuntimeError('far enough')

    monkeypatch.setattr(module.Container, 'create', create)
    entry = getattr(module.main, 'callback', module.main)
    arguments = {} if entry is module.main else {'simulation': False, 'debug': False, 'config': ''}
    with pytest.raises(RuntimeError, match='far enough'):
        entry(**arguments)
    assert seen == [True], 'the service ran with its log written on its event loop'
    assert 'handle' not in vars(handler), 'the handler was not given back'


def test_the_handlers_taken_are_the_ones_the_configuration_declares(caplog):
    taken = logging_helper._configured_handlers()
    assert {'rich_console', 'file_handler', 'error_file_handler', 'debug_file_handler'} <= {h.name for h in taken}
    assert caplog.handler not in taken


def test_with_the_configuration_in_force_every_file_gets_what_it_got(tmp_path):
    """The template configuration in a process of its own: the service's file, the
    catch-all, the error file and debug.log, and nothing in another service's."""
    script = tmp_path / 'trader_service.py'                 # the name decides the process's role
    script.write_text(textwrap.dedent('''
        import logging
        from trader.common.logging_helper import log_writes_in_a_thread, setup_logging
        service = setup_logging(module_name='trading_runtime')
        with log_writes_in_a_thread():
            for number in range(300):
                service.info('pulse %d', number)
            service.debug('only in the detailed files')
            service.error('went wrong')
            logging.getLogger('strategy_runtime').info('of the other service')
    '''))
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    logs = tmp_path / 'logs'
    ended = subprocess.run([sys.executable, str(script)], capture_output=True, text=True, timeout=120, cwd=root,
                           env={**os.environ, 'PYTHONPATH': root, 'MMR_LOG_DIR': str(logs)})
    assert ended.returncode == 0, ended.stderr
    files = {path.name.split('_20')[0].removesuffix('.log'): path.read_text().splitlines() for path in logs.iterdir()}
    assert sorted(files) == ['debug', 'errors', 'trader', 'trader_service']
    pulses = [f'pulse {number}' for number in range(300)]

    def said(name):
        return [line.split('::', 3)[-1] for line in files[name]]

    assert said('trader_service') == pulses + ['only in the detailed files', 'went wrong']
    assert said('debug') == pulses + ['only in the detailed files', 'went wrong', 'of the other service']
    assert said('trader') == pulses + ['went wrong', 'of the other service']
    assert len(files['errors']) == 1 and files['errors'][0].endswith('went wrong')
    assert ended.stdout.count('pulse ') == 300
