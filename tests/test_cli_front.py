"""The front door of the `mmr` command (trader/cli_front.py).

On the host of a Docker install a command that reads the database is re-run in
the container. Until 2026-12-22 the host imported the whole CLI (0.6 s) and
built its parser to find that out: `mmr --json proposals` took 1.95 s, 0.9 s of
it the host deciding to hand over. The front door decides without importing
the CLI - and only where the whole CLI's answer cannot be another one.

What these hold:

* it loads none of the heavy modules, and the two ways the CLI is started
  (the console script, `python -m trader.mmr_cli`) both pass through it;
* it hands over exactly the plain case, and every clause that makes the case
  not plain leaves the decision to the whole CLI - a role above all, because
  the role gate is asked before anything reaches the container (BUG-74);
* the command it reads off an argv is the command the parser reads;
* the texts it repeats (the marker's name, the default configuration file)
  are the ones the modules it must not import define.
"""
import ast
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from trader import cli_front, mmr_cli
from trader import container as trader_container
from trader.data import duckdb_store

REPO = Path(__file__).resolve().parent.parent


# --------------------------------------------------------------------------- what it must not load

def test_the_front_door_loads_none_of_what_the_cli_loads():
    heavy = ['pandas', 'numpy', 'ib_async', 'duckdb', 'pyarrow', 'rich', 'zmq',
             'trader.sdk', 'trader.mmr_cli', 'trader.container', 'trader.data.duckdb_store', 'yaml']
    code = ('import sys, trader.cli_front\n'
            f'print(",".join(m for m in {heavy!r} if m in sys.modules))')
    env = {k: v for k, v in os.environ.items()
           if k not in ('VIRTUAL_ENV', 'UV_PROJECT_ENVIRONMENT', 'UV_RUN_RECURSION_DEPTH', 'CONDA_PREFIX')}
    done = subprocess.run([sys.executable, '-c', code], capture_output=True, text=True,
                          cwd=str(REPO), env=env, timeout=120)
    assert done.returncode == 0, done.stderr
    assert done.stdout.strip() == ''


def test_the_console_script_enters_through_the_front_door():
    text = (REPO / 'pyproject.toml').read_text()
    assert 'mmr = "trader.cli_front:main"' in text
    assert 'trader.mmr_cli:main' not in text


def test_run_as_a_program_the_cli_module_asks_the_front_door_before_its_imports():
    tree = ast.parse((REPO / 'trader' / 'mmr_cli.py').read_text())
    body = [node for node in tree.body if not (isinstance(node, ast.Expr) and isinstance(node.value, ast.Constant))]
    first = body[0]
    assert isinstance(first, ast.If) and ast.unparse(first.test) == "__name__ == '__main__'"
    assert 'trader.cli_front' in ast.unparse(first) and '_hand_over_if_plain()' in ast.unparse(first)
    # ... and nothing is imported before it
    assert not any(isinstance(node, (ast.Import, ast.ImportFrom)) for node in tree.body[:tree.body.index(first)])


# --------------------------------------------------------------------------- one definition of each rule

def test_the_command_set_is_the_clis_own():
    assert mmr_cli._DB_BACKED_COMMANDS is cli_front.DB_BACKED_COMMANDS
    assert mmr_cli._LOCAL_ONLY_COMMANDS - {'market-hours', 'mh'} <= cli_front.DB_BACKED_COMMANDS
    assert not {'market-hours', 'mh'} & cli_front.DB_BACKED_COMMANDS
    assert mmr_cli._run_proxied is cli_front._run_proxied
    assert mmr_cli._forwarded_role_args is cli_front._forwarded_role_args


def test_the_texts_it_repeats_are_the_ones_the_heavy_modules_define():
    assert cli_front.SHADOWED_DB_MARKER == duckdb_store.SHADOWED_DB_MARKER
    assert cli_front.DEFAULT_TRADER_YAML == f'{trader_container.DEFAULT_CONFIG_DIR}/trader.yaml'


def test_the_global_options_are_the_parsers():
    parser = mmr_cli.build_parser()
    stated = set()
    for action in parser._actions:
        if action.dest in ('help', 'command'):
            continue
        stated.update(action.option_strings)
    assert stated == set(cli_front._GLOBAL_OPTIONS)


# --------------------------------------------------------------------------- the command it reads

def _every_command():
    parser = mmr_cli.build_parser()
    for action in parser._actions:
        if getattr(action, 'choices', None) and action.dest == 'command':
            return sorted(action.choices)
    raise AssertionError('the parser has no commands')


@pytest.mark.parametrize('leading', [[], ['--json'], ['--debug'], ['-d', '--json']])
def test_the_command_read_off_an_argv_is_the_one_the_parser_names(leading):
    for command in _every_command():
        assert cli_front.command_of([*leading, command]) == command
    # and the parser agrees for a command that needs no further argument
    args = mmr_cli.build_parser().parse_args([*leading, 'proposals'])
    assert args.command == cli_front.command_of([*leading, 'proposals'])


@pytest.mark.parametrize('argv', [
    [], ['--json'], ['-h'], ['--help'], ['proposals', '--help'], ['data', 'query', '-h'],
    ['--jso', 'proposals'], ['--config', 'x', 'proposals'], ['-x', 'proposals'],
])
def test_an_argv_the_parser_has_to_judge_names_no_command(argv):
    assert cli_front.command_of(argv) is None


# --------------------------------------------------------------------------- the plain case, and each clause that ends it

@pytest.fixture
def docker_host(tmp_path, monkeypatch):
    """A host as a Docker install leaves it: the default trader.yaml, a data
    directory with the stack's marker, a runtime on the path, the container up."""
    home = tmp_path / 'home'
    (home / '.config' / 'mmr').mkdir(parents=True)
    data = home / 'data'
    data.mkdir()
    (data / cli_front.SHADOWED_DB_MARKER).write_text('')
    (home / '.config' / 'mmr' / 'trader.yaml').write_text(f'duckdb_path: {data}/mmr.duckdb\nzmq_rpc_server_port: 42001\n')
    monkeypatch.setenv('HOME', str(home))
    asked = []

    def run(argv, **kwargs):
        asked.append(list(argv))
        return SimpleNamespace(stdout='abc123\n', returncode=0)

    import shutil
    monkeypatch.setattr(shutil, 'which', lambda name: '/stub/docker' if name == 'docker' else None)
    monkeypatch.setattr(subprocess, 'run', run)
    return SimpleNamespace(home=home, data=data, asked=asked,
                           yaml=home / '.config' / 'mmr' / 'trader.yaml')


def test_a_database_command_on_a_docker_host_is_handed_over(docker_host):
    assert cli_front.hand_over_to(['--json', 'proposals'], {}) == ('/stub/docker', 'mmr-mmr-1')
    assert docker_host.asked == [['/stub/docker', 'ps', '-q', '-f', 'name=^mmr-mmr-1$']]
    assert cli_front.hand_over_to(['data', 'summary'], {'MMR_CONTAINER': 'other'}) == ('/stub/docker', 'other')


@pytest.mark.parametrize('variable', ['MMR_ROLE', 'MMR_PYTEST', 'MMR_CONFIG_DIR', 'TRADER_CONFIG'])
@pytest.mark.parametrize('value', ['proposer', '', '1'])
def test_a_variable_that_changes_who_or_which_files_leaves_it_to_the_whole_cli(docker_host, variable, value):
    assert cli_front.hand_over_to(['approve', '3'], {variable: value}) is None
    assert docker_host.asked == []


@pytest.mark.parametrize('environ', [{'MMR_ALLOW_HOST_DB': '1'}, {'MMR_NO_CONTAINER_PROXY': '1'}])
def test_the_two_opt_outs_are_honoured(docker_host, environ):
    assert cli_front.hand_over_to(['proposals'], environ) is None
    assert docker_host.asked == []


@pytest.mark.parametrize('argv', [
    ['status'], ['portfolio'], ['market-hours'], ['mh'], ['buy', 'AMD', '--market', '--quantity', '1'],
    ['close', 'AMD'], ['proposals', '--help'], [], ['nope'],
])
def test_a_command_that_is_not_the_databases_is_not_handed_over(docker_host, argv):
    assert cli_front.hand_over_to(argv, {}) is None
    assert docker_host.asked == []


def test_a_host_whose_database_is_the_live_one_is_not_handed_over(docker_host):
    (docker_host.data / cli_front.SHADOWED_DB_MARKER).unlink()
    assert cli_front.hand_over_to(['proposals'], {}) is None
    assert docker_host.asked == []


@pytest.mark.parametrize('document', ['', '- a\n- b\n', 'duckdb_path:\n', 'duckdb_path: 7\n', 'other: 1\n'])
def test_a_trader_yaml_that_names_no_path_leaves_it_to_the_whole_cli(docker_host, document):
    docker_host.yaml.write_text(document)
    assert cli_front.hand_over_to(['proposals'], {}) is None


def test_no_trader_yaml_leaves_it_to_the_whole_cli(docker_host):
    docker_host.yaml.unlink()
    assert cli_front.hand_over_to(['proposals'], {}) is None


def test_no_runtime_or_no_running_container_leaves_it_to_the_whole_cli(docker_host, monkeypatch):
    monkeypatch.setattr(subprocess, 'run', lambda argv, **kw: SimpleNamespace(stdout='\n', returncode=0))
    assert cli_front.hand_over_to(['proposals'], {}) is None
    import shutil
    monkeypatch.setattr(shutil, 'which', lambda name: None)
    assert cli_front.hand_over_to(['proposals'], {}) is None


# --------------------------------------------------------------------------- what is done with the answer

def test_handed_over_on_a_pipe_the_process_ends_with_the_containers_status(monkeypatch):
    monkeypatch.setattr(cli_front, 'hand_over_to', lambda argv, environ: ('/stub/docker', 'mmr-mmr-1'))
    ran = []
    monkeypatch.setattr(cli_front, '_run_proxied', lambda d, n, a: ran.append((d, n, list(a))) or 3)
    monkeypatch.setattr(sys, 'stdin', SimpleNamespace(isatty=lambda: False))
    with pytest.raises(SystemExit) as ended:
        cli_front.hand_over_if_plain(['--json', 'proposals', 'show', '3'])
    assert ended.value.code == 3
    assert ran == [('/stub/docker', 'mmr-mmr-1', ['--json', 'proposals', 'show', '3'])]


def test_handed_over_on_a_terminal_the_process_becomes_the_containers(monkeypatch):
    monkeypatch.setattr(cli_front, 'hand_over_to', lambda argv, environ: ('/stub/docker', 'mmr-mmr-1'))
    monkeypatch.delenv('MMR_ROLE', raising=False)
    monkeypatch.setattr(sys, 'stdin', SimpleNamespace(isatty=lambda: True))
    monkeypatch.setattr(sys, 'stdout', SimpleNamespace(isatty=lambda: True, write=lambda s: None, flush=lambda: None))
    became = []
    monkeypatch.setattr(os, 'execvp', lambda file, argv: became.append((file, list(argv))))
    cli_front.hand_over_if_plain(['proposals'])
    assert became == [('/stub/docker', ['/stub/docker', 'exec', '-i', '-t', '-u', 'trader', '-w', '/home/trader/mmr',
                                        'mmr-mmr-1', 'mmr', 'proposals'])]


def test_not_plain_or_unable_to_tell_it_returns_and_the_whole_cli_runs(monkeypatch):
    monkeypatch.setattr(cli_front, 'hand_over_to', lambda argv, environ: None)
    assert cli_front.hand_over_if_plain(['proposals']) is None

    def cannot_tell(argv, environ):
        raise OSError('the configuration cannot be read')
    monkeypatch.setattr(cli_front, 'hand_over_to', cannot_tell)
    assert cli_front.hand_over_if_plain(['proposals']) is None

    called = []
    monkeypatch.setattr(mmr_cli, 'main', lambda: called.append('whole') or 'answer')
    monkeypatch.setenv('COLUMNS', '80')          # main() sets it for the process when nobody has
    assert cli_front.main() == 'answer'
    assert called == ['whole']


def test_under_a_test_run_the_front_door_never_hands_over():
    """The suite's own guard (MMR_PYTEST, tests/conftest.py): whatever this
    machine is, a test that starts the CLI is the whole CLI's."""
    assert os.environ.get('MMR_PYTEST') == '1'
    assert cli_front.hand_over_to(['proposals'], os.environ) is None
