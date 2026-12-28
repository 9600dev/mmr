"""debug.log is one file for every process: when it is full it rolls once, and everybody follows.

The stock handler decides by the size of the file it has open. When one process
rolled the file each of the others still had the full one open and rolled again
at its own next line. Every roll shifts the backups by one, so with four writers
and three backups the full file - 64 MB of history - fell off the end within
seconds. And a process that had not rolled went on writing to the renamed file,
so the "complete single-file triage log" was split by process.

A handler here stands for a process: each has the file open for itself, which is
all that the processes shared. The race between real processes is the last test.
"""
import logging
import logging.handlers
import os
import subprocess
import sys
import textwrap

import pytest

from trader.common import logging_helper

LIMIT = 4000
BACKUPS = 3


def _writers(path, count):
    config = {'version': 1, 'handlers': {'debug_file_handler': {
        'class': 'logging.handlers.RotatingFileHandler', 'filename': str(path), 'maxBytes': LIMIT,
        'backupCount': BACKUPS, 'encoding': 'utf8', 'delay': True}}}
    logging_helper._share_unstamped_logs(config)
    named = config['handlers']['debug_file_handler'].pop('class')
    module, _, name = named.rpartition('.')
    make = getattr(sys.modules[module], name)
    return [make(**config['handlers']['debug_file_handler']) for _ in range(count)]


def _say(handler, text):
    handler.handle(logging.LogRecord('any', logging.INFO, __file__, 1, text, None, None))


def _lines(path):
    return path.read_text(encoding='utf8').splitlines() if path.exists() else []


@pytest.fixture
def path(tmp_path):
    return tmp_path / 'debug.log'


@pytest.mark.parametrize('count', [2, 4, 6])
def test_one_overflow_is_one_roll_however_many_processes_have_the_file_open(path, count):
    writers = _writers(path, count)
    for writer in writers:
        _say(writer, 'open')
    history = []
    while not (path.parent / 'debug.log.1').exists():
        history.append(f'history {len(history)}')
        _say(writers[0], history[-1])
    for round_ in range(3):
        for number, writer in enumerate(writers):
            _say(writer, f'after the roll, writer {number}, line {round_}')
    for writer in writers:
        writer.close()

    assert sorted(p.name for p in path.parent.iterdir()) == ['debug.log', 'debug.log.1'], 'it rolled more than once'
    assert [line for line in _lines(path.parent / 'debug.log.1') if line.startswith('history')] == history[:-1]


def test_after_a_roll_every_process_writes_to_the_new_file(path):
    first, second = writers = _writers(path, 2)
    _say(second, 'open')
    while not (path.parent / 'debug.log.1').exists():
        _say(first, 'x' * 99)
    for number in range(5):
        _say(second, f'second, line {number}, ' + 'y' * 99)
    for writer in writers:
        writer.close()
    assert [line.split(',')[1] for line in _lines(path) if line.startswith('second')] == [
        f' line {number}' for number in range(5)]


def test_a_file_that_is_removed_is_made_again(path):
    (writer,) = _writers(path, 1)
    while path.stat().st_size < LIMIT - 200 if path.exists() else True:
        _say(writer, 'x' * 99)
    path.unlink()
    for _ in range(5):
        _say(writer, 'y' * 99)
    writer.close()
    assert set(_lines(path)) == {'y' * 99}


def test_it_still_rolls_where_the_file_system_does_not_tell_two_files_apart(path, monkeypatch):
    """A share that answers another number for the same file at every question
    must not make the log grow without an end."""
    (writer,) = _writers(path, 1)
    monkeypatch.setattr(type(writer), '_path_names_another_file', lambda self: self.stream is not None)
    for number in range(3 * LIMIT // 100):
        _say(writer, 'x' * 99)
    writer.close()
    assert (path.parent / 'debug.log.2').exists() and path.stat().st_size <= LIMIT


def test_only_the_shared_log_is_changed():
    def handler(name):
        return {'class': 'logging.handlers.RotatingFileHandler', 'filename': f'~/.local/share/mmr/logs/{name}.log'}

    config = {'handlers': {name: handler(name) for name in ('debug', 'trader', 'errors')}}
    logging_helper._share_unstamped_logs(config)
    assert {name: h['class'] for name, h in config['handlers'].items()} == {
        'debug': 'trader.common.logging_helper.SharedRotatingFileHandler',
        'trader': 'logging.handlers.RotatingFileHandler', 'errors': 'logging.handlers.RotatingFileHandler'}


def test_the_configuration_in_force_uses_it():
    """Asked of a process of its own. The handlers are of the whole process, and a test file that puts a configuration of
    its own in their place, which some have to, made this one red whenever it ran before it (twice on 2026-12-27)."""
    script = textwrap.dedent('''
        import logging, logging.handlers
        from trader.common import logging_helper
        logging_helper.setup_logging(module_name='any')
        handler = logging.getHandlerByName('debug_file_handler')
        assert type(handler) is logging_helper.SharedRotatingFileHandler, type(handler)
        assert isinstance(handler, logging.handlers.RotatingFileHandler)
    ''')
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    done = subprocess.run([sys.executable, '-c', script], cwd=root, env={**os.environ, 'PYTHONPATH': root}, capture_output=True, text=True, timeout=50)
    assert done.returncode == 0, done.stderr[-2000:]


def test_processes_that_fill_it_at_the_same_time_lose_no_line_and_leave_no_empty_backup(path):
    script = textwrap.dedent('''
        import logging, sys
        from trader.common.logging_helper import SharedRotatingFileHandler
        handler = SharedRotatingFileHandler(sys.argv[1], maxBytes=20000, backupCount=60, encoding='utf8', delay=True)
        sys.stdin.readline()
        for number in range(1500):
            handler.handle(logging.LogRecord('any', logging.INFO, '', 1, f'{sys.argv[2]} {number:06d} ' + 'x' * 60, None, None))
    ''')
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    processes = [subprocess.Popen([sys.executable, '-c', script, str(path), f'writer{n}'], stdin=subprocess.PIPE,
                                  text=True, cwd=root, env={**os.environ, 'PYTHONPATH': root}) for n in range(4)]
    for process in processes:
        process.stdin.write('go\n')
        process.stdin.flush()
    for process in processes:
        process.stdin.close()
        assert process.wait(90) == 0
    files = [path.parent / name for name in os.listdir(path.parent)]
    lines = [line for each in files for line in _lines(each)]
    assert len(lines) == len(set(lines)) == 4 * 1500, 'lines were lost'
    backups = [each.stat().st_size for each in files if each != path]
    assert min(backups) > 18000, f'a backup that was not full: {sorted(backups)[:5]}'
