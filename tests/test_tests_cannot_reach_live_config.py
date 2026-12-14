"""A test run neither reads nor writes the operator's live configuration directory (BUG-452).

``~/.config/mmr`` holds the strategy roster, the sizing rules, the trading filter and the
risk limits of the running stack. Importing the trading code used to create it, fill it
with the bundled templates and read ``logging.yaml`` and ``trader.yaml`` there, in every
host pytest run; what kept a test from WRITING there was each test's own patching.

Three things are held here:

1. the override - under pytest the directory in force is the scratch one
   ``tests/conftest.py`` names, in this process and in a child it starts, and every
   default of that directory in the code follows it;
2. the limit of the override - it is honoured ONLY under the suite's own switch
   (``MMR_PYTEST`` exactly ``'1'``). Anywhere else the directory is the default one, the
   defaults read as they always did, and the process says once that it ignored the
   variable. A deployed service cannot be moved to other policy files by it;
3. the guard - a session at whose end anything under the guarded directory appeared,
   changed or went away fails and names it (shown on a scratch stand-in; the real
   directory is never written by this file).

The child processes of (2) run with a scratch HOME, so "the default directory" there is
a directory of the test's own.
"""
import os
import subprocess
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace

import pytest

import config_dir_guard as guard
from trader import container

REPO = Path(__file__).resolve().parent.parent


def _under(path: Path, directory: Path) -> bool:
    path, directory = Path(path).resolve(), Path(directory).resolve()
    return path == directory or directory in path.parents


# ── 1. the override ──────────────────────────────────────────────────────────

def test_the_directory_in_force_under_pytest_is_the_sessions_scratch_one():
    scratch = Path(os.environ[guard.CONFIG_DIR_ENV])
    live = Path(guard.guarded_directory())
    assert live == Path(os.environ[guard.GUARDED_ENV])
    assert container.MMR_CONFIG_DIR == scratch
    assert not _under(container.MMR_CONFIG_DIR, live)
    assert not _under(scratch, live) and not _under(live, scratch)
    if not _under(Path(tempfile.gettempdir()), Path.home()):
        assert not _under(container.MMR_CONFIG_DIR, Path.home())


def test_every_default_of_the_directory_is_under_the_scratch_one(monkeypatch):
    from trader.config import MMRConfig, PycronConfig, StrategyRuntimeConfig
    from trader.trading import position_sizing, trading_filter

    scratch = Path(os.environ[guard.CONFIG_DIR_ENV])
    live = Path(guard.guarded_directory())
    monkeypatch.delenv('TRADER_CONFIG', raising=False)
    defaults = {
        'ensure_config_dir': container.ensure_config_dir(),
        'default_config_path': Path(container.default_config_path()),
        'MMRConfig.config_file': Path(MMRConfig().config_file),
        'PycronConfig.config_file': Path(PycronConfig().config_file),
        'MMRConfig.pycron.config_file': Path(MMRConfig().pycron.config_file),
        'StrategyRuntimeConfig.config_file': Path(StrategyRuntimeConfig().config_file),
        'MMRConfig.strategy.config_file': Path(MMRConfig().strategy.config_file),
        'position_sizing': position_sizing._default_path(),
        'trading_filter': trading_filter._default_path(),
    }
    for name, path in defaults.items():
        assert _under(path, scratch), (name, path)
        assert not _under(path, live), (name, path)
    assert defaults['default_config_path'] == scratch / 'trader.yaml'
    assert defaults['MMRConfig.config_file'] == scratch / 'trader.yaml'
    assert defaults['PycronConfig.config_file'] == scratch / 'pycron.yaml'
    assert defaults['StrategyRuntimeConfig.config_file'] == scratch / 'strategy_runtime.yaml'


def test_the_command_lines_defaults_are_derived_from_the_same_place(tmp_path, monkeypatch):
    """Three defaults the command line carried as text of its own: trader.yaml behind
    TRADER_CONFIG (twice) and data_refresh.yaml behind DATA_REFRESH_CONFIG. Moved together
    by the one text they are derived from.

    NOT among them: the roster file ``_strategy_config_path`` falls back on when the
    configuration names none. It still reads ``~/.config/mmr/strategy_runtime.yaml`` under
    the home directory of the moment, because landed tests move HOME and require exactly
    that (tests/test_unreadable_universe_not_replaced.py); the guard is what covers it."""
    import trader.mmr_cli as cli

    monkeypatch.setattr(container, '_CONFIG_DIR_TEXT', str(tmp_path))
    for variable in ('TRADER_CONFIG', 'DATA_REFRESH_CONFIG', 'MMR_DEFAULT_DATA_SOURCE',
                     'MMR_EQUITY_DECIMATION'):
        monkeypatch.delenv(variable, raising=False)

    assert container.config_file_default('trader.yaml') == f'{tmp_path}/trader.yaml'

    (tmp_path / 'trader.yaml').write_text('default_data_source: a_source_of_this_test\n'
                                          'equity_decimation: 7\n')
    assert cli._load_default_data_source() == 'a_source_of_this_test'
    assert cli._load_equity_decimation() == '7'

    with pytest.raises(FileNotFoundError, match='data_refresh.yaml not found at') as refused:
        cli._load_data_refresh_yaml()
    assert str(tmp_path / 'data_refresh.yaml') in str(refused.value)
    (tmp_path / 'data_refresh.yaml').write_text('jobs: {}\n')
    assert cli._load_data_refresh_yaml() == {'jobs': {}}


_CHILD = '''
import sys
from trader import container
from trader.config import MMRConfig, PycronConfig, StrategyRuntimeConfig
print('DIR=' + str(container.MMR_CONFIG_DIR))
print('TRADER=' + MMRConfig().config_file)
print('PYCRON=' + PycronConfig().config_file)
print('ROSTER=' + StrategyRuntimeConfig().config_file)
'''


def _child(tmp_path, **environment):
    """Import the container module in a new process with a scratch HOME. ``None`` removes
    a variable. Returns (the printed values, stderr)."""
    home = tmp_path / 'home'
    home.mkdir(exist_ok=True)
    env = {**os.environ, 'HOME': str(home), 'MMR_LOG_DIR': str(tmp_path / 'logs')}
    env.pop('TRADER_CONFIG', None)
    for name, value in environment.items():
        if value is None:
            env.pop(name, None)
        else:
            env[name] = value
    done = subprocess.run([sys.executable, '-c', _CHILD], capture_output=True, text=True,
                          timeout=300, env=env, cwd=str(REPO))
    assert done.returncode == 0, done.stderr
    printed = dict(line.split('=', 1) for line in done.stdout.splitlines() if '=' in line)
    return home, printed, done.stderr


def test_a_child_process_of_the_run_is_in_the_scratch_directory_too(tmp_path):
    """A subprocess a test starts (a one-shot CLI, a helper script) inherits both the
    variable and the switch - and not the home directory's."""
    scratch = os.environ[guard.CONFIG_DIR_ENV]
    home, printed, stderr = _child(tmp_path)
    assert printed['DIR'] == scratch
    assert printed['TRADER'] == f'{scratch}/trader.yaml'
    assert printed['PYCRON'] == f'{scratch}/pycron.yaml'
    assert printed['ROSTER'] == f'{scratch}/strategy_runtime.yaml'
    assert 'IGNORED' not in stderr
    assert not (home / '.config').exists()


# ── 2. the limit of the override ─────────────────────────────────────────────

@pytest.mark.parametrize('switch', [None, '', '0', 'true', 'yes', '1 ', ' 1', '11'])
def test_outside_a_test_run_the_variable_is_ignored_and_the_process_says_so(tmp_path, switch):
    """The variable set and the suite's switch absent - or anything but exactly '1': the
    directory in force is the default one, every default reads as it always did, and the
    process says once which directory it reads. Nothing is created where the variable
    pointed."""
    elsewhere = tmp_path / 'elsewhere'
    home, printed, stderr = _child(tmp_path, MMR_CONFIG_DIR=str(elsewhere), MMR_PYTEST=switch)
    default = home / '.config' / 'mmr'
    assert Path(printed['DIR']) == default
    assert printed['TRADER'] == '~/.config/mmr/trader.yaml'
    assert printed['PYCRON'] == '~/.config/mmr/pycron.yaml'
    assert printed['ROSTER'] == '~/.config/mmr/strategy_runtime.yaml'
    assert not elsewhere.exists()
    said = [line for line in stderr.splitlines() if 'MMR_CONFIG_DIR' in line]
    assert said == [container.ignored_config_dir_notice(str(elsewhere), default)]
    assert 'IGNORED' in said[0] and str(elsewhere) in said[0] and str(default) in said[0]
    assert 'MMR_PYTEST=1' in said[0]


def test_with_no_variable_the_defaults_are_what_they_always_were_and_nothing_is_said(tmp_path):
    """Control (true before the override existed): a deployed process."""
    home, printed, stderr = _child(tmp_path, MMR_CONFIG_DIR=None, MMR_PYTEST=None)
    assert Path(printed['DIR']) == home / '.config' / 'mmr'
    assert printed['TRADER'] == '~/.config/mmr/trader.yaml'
    assert printed['PYCRON'] == '~/.config/mmr/pycron.yaml'
    assert printed['ROSTER'] == '~/.config/mmr/strategy_runtime.yaml'
    assert 'MMR_CONFIG_DIR' not in stderr


def test_the_test_switch_alone_moves_nothing(tmp_path):
    home, printed, stderr = _child(tmp_path, MMR_CONFIG_DIR=None, MMR_PYTEST='1')
    assert Path(printed['DIR']) == home / '.config' / 'mmr'
    assert printed['TRADER'] == '~/.config/mmr/trader.yaml'
    assert 'MMR_CONFIG_DIR' not in stderr


_CLI_CHILD = '''
import trader.mmr_cli as cli
print('SOURCE=' + cli._load_default_data_source())
print('DECIMATION=' + cli._load_equity_decimation())
print('AT_IMPORT=' + cli._EQUITY_DECIMATION)
try:
    cli._load_data_refresh_yaml()
except ValueError as refused:
    print('REFRESH=' + str(refused))
'''


def test_the_command_lines_defaults_without_the_variable_are_the_home_directorys(tmp_path):
    """Control (true before the override existed): the command line of a deployed process
    reads trader.yaml and data_refresh.yaml in ~/.config/mmr - here a scratch home's."""
    home = tmp_path / 'home'
    config = home / '.config' / 'mmr'
    config.mkdir(parents=True)
    (config / 'trader.yaml').write_text('default_data_source: a_source_of_this_test\n'
                                        'equity_decimation: 7\n')
    (config / 'data_refresh.yaml').write_text('not_jobs: 1\n')
    env = {**os.environ, 'HOME': str(home), 'MMR_LOG_DIR': str(tmp_path / 'logs')}
    for name in (guard.CONFIG_DIR_ENV, 'TRADER_CONFIG', 'DATA_REFRESH_CONFIG',
                 'MMR_DEFAULT_DATA_SOURCE', 'MMR_EQUITY_DECIMATION'):
        env.pop(name, None)
    done = subprocess.run([sys.executable, '-c', _CLI_CHILD], capture_output=True, text=True,
                          timeout=300, env=env, cwd=str(REPO))
    assert done.returncode == 0, done.stderr
    printed = dict(line.split('=', 1) for line in done.stdout.splitlines() if '=' in line)
    assert printed['SOURCE'] == 'a_source_of_this_test'
    assert printed['DECIMATION'] == printed['AT_IMPORT'] == '7'
    assert printed['REFRESH'].startswith(f"{config / 'data_refresh.yaml'}: missing top-level")


@pytest.mark.parametrize('environ, expected', [
    ({}, ('~/.config/mmr', '')),
    ({'MMR_PYTEST': '1'}, ('~/.config/mmr', '')),
    ({'MMR_CONFIG_DIR': '', 'MMR_PYTEST': '1'}, ('~/.config/mmr', '')),
    ({'MMR_CONFIG_DIR': '   ', 'MMR_PYTEST': '1'}, ('~/.config/mmr', '')),
    ({'MMR_CONFIG_DIR': '/scratch/x', 'MMR_PYTEST': '1'}, ('/scratch/x', '')),
    ({'MMR_CONFIG_DIR': '/scratch/x'}, ('~/.config/mmr', '/scratch/x')),
    ({'MMR_CONFIG_DIR': '/scratch/x', 'MMR_PYTEST': ''}, ('~/.config/mmr', '/scratch/x')),
    ({'MMR_CONFIG_DIR': '/scratch/x', 'MMR_PYTEST': '0'}, ('~/.config/mmr', '/scratch/x')),
    ({'MMR_CONFIG_DIR': '/scratch/x', 'MMR_PYTEST': 'true'}, ('~/.config/mmr', '/scratch/x')),
    ({'MMR_CONFIG_DIR': '/scratch/x', 'MMR_PYTEST': '1 '}, ('~/.config/mmr', '/scratch/x')),
    ({'MMR_CONFIG_DIR': '/scratch/x', 'MMR_ALLOW_LIVE_PORTS': '1'}, ('~/.config/mmr', '/scratch/x')),
])
def test_which_directory_is_in_force(environ, expected):
    assert container.config_dir_in_force(environ) == expected


# ── 3. the guard ─────────────────────────────────────────────────────────────

def test_the_real_directory_is_watched_from_before_the_first_trader_import():
    assert guard.guarded_directory() == os.environ[guard.GUARDED_ENV]
    assert guard.guarded_directory() != os.environ[guard.CONFIG_DIR_ENV]
    assert Path(guard.guarded_directory()).name == 'mmr'
    assert Path(guard.guarded_directory()).parent.name == '.config'


def _stand_in(tmp_path) -> Path:
    directory = tmp_path / 'config'
    (directory / 'backups').mkdir(parents=True)
    (directory / 'trader.yaml').write_text('trading_mode: paper\n')
    (directory / 'position_sizing.yaml').write_text('base_position_usd: 5000.0\n')
    (directory / 'backups' / 'trader.yaml.bak').write_text('old\n')
    return directory


def _later(path: Path) -> None:
    """Move a file's modification time on, as a write a second later would."""
    info = path.stat()
    os.utime(path, ns=(info.st_atime_ns, info.st_mtime_ns + 1_000_000_000))


def test_a_directory_left_as_it_was_found_is_no_finding(tmp_path, monkeypatch):
    directory = _stand_in(tmp_path)
    monkeypatch.setattr(guard, '_WATCH', {'directory': '', 'before': {}})
    assert guard.changes() == []                                   # nothing watched
    guard.watch(str(directory))
    assert guard.changes() == []
    (directory / 'trader.yaml').read_text()                        # a read is not a change
    assert guard.changes() == []
    assert set(guard.snapshot(str(directory))) == {
        '.', 'backups/', 'trader.yaml', 'position_sizing.yaml', 'backups/trader.yaml.bak'}


def test_a_file_created_changed_or_removed_is_named(tmp_path, monkeypatch):
    directory = _stand_in(tmp_path)
    monkeypatch.setattr(guard, '_WATCH', {'directory': '', 'before': {}})
    guard.watch(str(directory))

    (directory / 'a_new_template.yaml').write_text('x: 1\n')
    assert guard.changes() == ['appeared: a_new_template.yaml']

    _later(directory / 'position_sizing.yaml')
    assert guard.changes() == ['appeared: a_new_template.yaml', 'changed: position_sizing.yaml']

    (directory / 'backups' / 'trader.yaml.bak').unlink()
    (directory / 'made').mkdir()
    assert guard.changes() == [                                   # in name order
        'appeared: a_new_template.yaml', 'removed: backups/trader.yaml.bak',
        'appeared: made/', 'changed: position_sizing.yaml']


def test_a_file_rewritten_with_the_same_bytes_is_a_change(tmp_path, monkeypatch):
    """Times, not contents: the guard opens no file."""
    directory = _stand_in(tmp_path)
    monkeypatch.setattr(guard, '_WATCH', {'directory': '', 'before': {}})
    guard.watch(str(directory))
    text = (directory / 'trader.yaml').read_text()
    (directory / 'trader.yaml').write_text(text)
    _later(directory / 'trader.yaml')
    assert guard.changes() == ['changed: trader.yaml']


def test_a_directory_that_was_missing_and_now_exists_is_named(tmp_path, monkeypatch):
    """A fresh machine: importing the trading code used to create it and fill it."""
    directory = tmp_path / 'not_there_yet'
    monkeypatch.setattr(guard, '_WATCH', {'directory': '', 'before': {}})
    guard.watch(str(directory))
    assert guard.snapshot(str(directory)) == {} and guard.changes() == []
    directory.mkdir()
    (directory / 'trader.yaml').write_text('x: 1\n')
    assert guard.changes() == ['appeared: .', 'appeared: trader.yaml']


def _root_conftest(request):
    path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'conftest.py')
    for plugin in request.config.pluginmanager.get_plugins():
        if os.path.abspath(getattr(plugin, '__file__', '') or '') == path:
            return plugin
    pytest.fail(f'{path} is not a registered plugin')


class _Reporter:
    def __init__(self):
        self.sections, self.lines = [], []

    def section(self, title, **style):
        self.sections.append(title)

    def write_line(self, line, **style):
        self.lines.append(line)


def test_a_run_that_changed_the_guarded_directory_is_failed_and_names_the_file(
        request, tmp_path, monkeypatch):
    conftest = _root_conftest(request)
    directory = _stand_in(tmp_path)
    monkeypatch.setattr(guard, '_WATCH', {'directory': '', 'before': {}})
    guard.watch(str(directory))

    clean, reporter = SimpleNamespace(exitstatus=0), _Reporter()
    conftest.pytest_sessionfinish(clean, 0)
    conftest.pytest_terminal_summary(reporter, 0, request.config)
    assert clean.exitstatus == 0
    assert 'live configuration directory changed' not in reporter.sections

    _later(directory / 'position_sizing.yaml')                    # what a save through the default path does
    (directory / 'no_docker_pycron.yaml').write_text('jobs: []\n')  # what a new template's first run does

    changed = SimpleNamespace(exitstatus=0)
    conftest.pytest_sessionfinish(changed, 0)
    conftest.pytest_terminal_summary(reporter, 0, request.config)
    assert changed.exitstatus == 1
    assert reporter.sections.count('live configuration directory changed') == 1
    report = reporter.lines[-1]
    assert report.startswith(
        f'2 name(s) under the live configuration directory {directory} are not as they were')
    assert '    appeared: no_docker_pycron.yaml' in report
    assert '    changed: position_sizing.yaml' in report
    assert 'do not remove this guard' in report


def test_a_run_that_failed_anyway_keeps_its_own_status(request, tmp_path, monkeypatch):
    conftest = _root_conftest(request)
    directory = _stand_in(tmp_path)
    monkeypatch.setattr(guard, '_WATCH', {'directory': '', 'before': {}})
    guard.watch(str(directory))
    (directory / 'trader.yaml').unlink()
    interrupted = SimpleNamespace(exitstatus=2)
    conftest.pytest_sessionfinish(interrupted, 2)
    assert interrupted.exitstatus == 2


def test_a_long_list_is_cut_and_says_so(monkeypatch):
    monkeypatch.setattr(guard, '_WATCH', {'directory': '/somewhere/.config/mmr', 'before': {}})
    report = guard.failure_report([f'appeared: file_{n:02d}.yaml' for n in range(25)])
    assert report.startswith('25 name(s) under the live configuration directory /somewhere/.config/mmr')
    assert '    appeared: file_19.yaml' in report
    assert 'file_20.yaml' not in report and '... and 5 more' in report


def test_installing_keeps_the_real_directory_when_a_nested_session_has_another_home(
        tmp_path, monkeypatch):
    """A pytest started by a test that moved HOME still guards the directory the outer
    session fixed, and gets a scratch directory of its own."""
    monkeypatch.setattr(guard, '_WATCH', {'directory': '', 'before': {}})
    outer_live, outer_scratch = os.environ[guard.GUARDED_ENV], os.environ[guard.CONFIG_DIR_ENV]
    monkeypatch.setenv('HOME', str(tmp_path))
    monkeypatch.setenv(guard.CONFIG_DIR_ENV, outer_scratch)       # restored when the test ends
    monkeypatch.setenv(guard.GUARDED_ENV, outer_live)
    try:
        scratch = guard.install()
        assert guard.guarded_directory() == outer_live == os.environ[guard.GUARDED_ENV]
        assert os.environ[guard.CONFIG_DIR_ENV] == scratch != outer_scratch
        assert os.path.isdir(scratch) and os.listdir(scratch) == []
    finally:
        guard._remove_scratch(scratch, os.getpid())
    assert not os.path.exists(scratch)
