"""No test starts a container runtime (tests/container_runtime_guard.py).

2026-12-11: a mutation run removed the CLI proxy's ``MMR_NO_CONTAINER_PROXY``
opt-out and ran the CLI tests on a host with the stack up. Every DuckDB-backed
command those tests issue was executed in the live paper container.

The guard pinned here does not live in the code under test: ``docker`` and
``podman`` are refusing stubs for the whole session, so the worst a test can do
is run a stub - and a session that did fails.

Nothing in this file runs a real container runtime. The tests that drive the
proxy put a PRIVATE pair of stubs first on ``PATH``, so the session's own record
stays empty (a call recorded there would fail the run, which is the point).
"""
import os
import shutil
import subprocess
import sys
from types import SimpleNamespace

import pytest

import container_runtime_guard as guard
import trader.mmr_cli as cli


# ── the session ──────────────────────────────────────────────────────────────

def test_docker_and_podman_resolve_to_this_sessions_stubs():
    stubs = guard.stub_directory()
    assert stubs and os.path.isdir(stubs)
    assert os.environ['PATH'].split(os.pathsep)[0] == stubs
    for name in guard.RUNTIMES:
        assert shutil.which(name) == os.path.join(stubs, name)


def test_a_child_process_resolves_the_stubs_too():
    """A subprocess a test starts (a one-shot CLI, a helper script) inherits them."""
    child = subprocess.run(
        [sys.executable, '-c',
         "import shutil; print(shutil.which('docker')); print(shutil.which('podman'))"],
        capture_output=True, text=True, timeout=120)
    assert child.stdout.split() == [os.path.join(guard.stub_directory(), name) for name in guard.RUNTIMES]


def test_the_proxy_opt_out_is_set_for_the_session():
    """The ordinary case never gets as far as a stub."""
    assert os.environ.get('MMR_NO_CONTAINER_PROXY') == '1'


def test_installing_again_keeps_one_stub_directory_first_on_path():
    before, record = guard.stub_directory(), os.environ[guard.CALLS_ENV]
    assert guard.install() == before
    entries = os.environ['PATH'].split(os.pathsep)
    assert entries[0] == before and entries.count(before) == 1
    assert os.environ[guard.CALLS_ENV] == record


def test_a_session_leaves_nothing_behind_unless_a_stub_was_called():
    """One stub directory per user, shared and never removed; what is per session is
    the record, and that file does not exist until a stub writes to it. (A directory
    per session left 2,664 of them behind in five hours of agent runs.)"""
    record = os.environ[guard.CALLS_ENV]
    assert os.path.dirname(record) == guard.stub_directory()
    assert not os.path.exists(record)
    assert sorted(name for name in os.listdir(guard.stub_directory())
                  if not name.startswith('calls')) == sorted(guard.RUNTIMES)


def test_another_session_shares_the_directory_and_has_a_record_of_its_own():
    """A pytest started from a shell (neither variable inherited) uses the same stubs
    and records elsewhere."""
    environment = {key: value for key, value in os.environ.items()
                   if key not in (guard.STUB_DIR_ENV, guard.CALLS_ENV)}
    other = subprocess.run(
        [sys.executable, '-c',
         'import os, container_runtime_guard as guard\n'
         'print(guard.install()); print(os.environ[guard.CALLS_ENV])'],
        capture_output=True, text=True, timeout=120, env=environment,
        cwd=os.path.dirname(os.path.abspath(__file__)))
    directory, record = other.stdout.split()
    assert directory == guard.stub_directory()
    assert record != os.environ[guard.CALLS_ENV] and os.path.dirname(record) == directory
    assert not os.path.exists(record)


@pytest.mark.parametrize('named', [True, False])
def test_a_session_stub_records_where_the_variable_says_or_beside_itself(tmp_path, named):
    """The variable names the session's record; a child that lost it still leaves one."""
    stub = tmp_path / 'docker'
    stub.write_text(guard.session_stub('docker', str(tmp_path)))
    stub.chmod(0o755)
    environment = {key: value for key, value in os.environ.items() if key != guard.CALLS_ENV}
    if named:
        environment[guard.CALLS_ENV] = str(tmp_path / 'session.log')
    done = subprocess.run([str(stub), 'ps', '-q'], capture_output=True, text=True, timeout=120,
                          env=environment)
    assert done.returncode == guard.STUB_EXIT
    written = tmp_path / ('session.log' if named else guard.CALLS_FILE)
    assert written.read_text() == 'docker ps -q\n'
    assert not (tmp_path / (guard.CALLS_FILE if named else 'session.log')).exists()


# ── a stub ───────────────────────────────────────────────────────────────────

@pytest.mark.parametrize('name', guard.RUNTIMES)
def test_a_stub_records_its_arguments_and_fails(tmp_path, name):
    guard.write_stubs(str(tmp_path))
    done = subprocess.run(
        [str(tmp_path / name), 'exec', '-u', 'trader', 'mmr-mmr-1', 'mmr', 'approve', '42'],
        capture_output=True, text=True, timeout=120)
    assert done.returncode == guard.STUB_EXIT == 97
    assert done.stdout == ''                    # `docker ps -q` answers "no such container"
    assert f'tests may not run {name}' in done.stderr
    assert guard.recorded_calls(str(tmp_path)) == [f'{name} exec -u trader mmr-mmr-1 mmr approve 42']


def test_no_record_means_no_calls(tmp_path):
    assert guard.recorded_calls(str(tmp_path)) == []


# ── the incident, by construction ────────────────────────────────────────────

def _private_stubs(tmp_path, monkeypatch, *, container_running: bool) -> str:
    """A private ``docker`` / ``podman`` first on PATH. With ``container_running`` the
    ``ps`` question is answered with a container id, as the real runtime did on
    2026-12-11; everything else is refused exactly as the session's stubs refuse it."""
    stubs = tmp_path / 'bin'
    stubs.mkdir()
    log = guard.write_stubs(str(stubs))
    if container_running:
        for name in guard.RUNTIMES:
            (stubs / name).write_text(
                '#!/bin/sh\n'
                f'printf \'%s %s\\n\' "{name}" "$*" >> "{log}"\n'
                'if [ "$1" = "ps" ]; then echo abc123; exit 0; fi\n'
                f'exit {guard.STUB_EXIT}\n')
    monkeypatch.setenv('PATH', str(stubs) + os.pathsep + os.environ['PATH'])
    return str(stubs)


@pytest.fixture
def host_with_no_opt_out(tmp_path, monkeypatch):
    """A Docker host as the CLI sees it once BOTH opt-outs are gone - the state a mutant
    of the proxy's early return leaves every test in. ``shutil.which``, ``subprocess.run``
    and ``subprocess.Popen`` are the real ones: only what is on PATH decides what runs."""
    data = tmp_path / 'data'
    data.mkdir()
    (data / '.db_in_container_volume').write_text('marker')
    config = {'duckdb_path': str(data / 'mmr.duckdb')}
    from trader import container as container_module
    monkeypatch.setattr(container_module.Container, 'instance',
                        classmethod(lambda cls: SimpleNamespace(config=lambda: config)))
    monkeypatch.delenv('MMR_ALLOW_HOST_DB', raising=False)
    monkeypatch.delenv('MMR_NO_CONTAINER_PROXY', raising=False)
    monkeypatch.setattr(os.path, 'exists',
                        lambda p, _orig=os.path.exists: False if p == '/.dockerenv' else _orig(p))
    # With a terminal on both ends the proxy REPLACES the process (os.execvp); a test
    # must never get there, whatever `pytest -s` makes of stdin.
    monkeypatch.setattr(cli.sys.stdin, 'isatty', lambda: False, raising=False)
    monkeypatch.setattr(os, 'execvp', lambda *args: pytest.fail(f'os.execvp{args!r}'))
    monkeypatch.setattr(sys, 'argv', ['mmr', 'approve', '42'])


def test_with_the_opt_outs_gone_a_db_backed_command_asks_a_stub_and_stays_on_the_host(
        host_with_no_opt_out, tmp_path, monkeypatch):
    """What a session's stubs make of the incident: the proxy asks `docker ps`, the stub
    refuses, the proxy concludes there is no container and the command stays here."""
    session_before = guard.recorded_calls()
    stubs = _private_stubs(tmp_path, monkeypatch, container_running=False)

    assert cli._maybe_proxy_to_container('approve') is None

    assert guard.recorded_calls(stubs) == ['docker ps -q -f name=^mmr-mmr-1$']
    assert guard.recorded_calls() == session_before


def test_even_told_the_container_is_running_the_command_is_handed_to_a_stub(
        host_with_no_opt_out, tmp_path, monkeypatch):
    """The whole of 2026-12-11 with a stub in the runtime's place: `approve 42` goes to
    `docker exec ... mmr approve 42`, the stub refuses it, the CLI exits with the stub's
    status. The same argv ran in the live container that day."""
    session_before = guard.recorded_calls()
    stubs = _private_stubs(tmp_path, monkeypatch, container_running=True)

    with pytest.raises(SystemExit) as stopped:
        cli._maybe_proxy_to_container('approve')

    assert stopped.value.code == guard.STUB_EXIT
    asked, proxied, cleanup = guard.recorded_calls(stubs)
    assert asked == 'docker ps -q -f name=^mmr-mmr-1$'
    assert proxied.startswith('docker exec -i -u trader -w /home/trader/mmr mmr-mmr-1 sh -c ')
    assert proxied.endswith(' mmr approve 42')
    assert cleanup.startswith('docker exec -u trader -w /home/trader/mmr mmr-mmr-1 rm -f /tmp/mmr-proxy-')
    assert guard.recorded_calls() == session_before


# ── a session that reached a runtime fails ───────────────────────────────────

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


def test_a_run_that_reached_a_runtime_is_failed_and_names_the_commands(request, tmp_path, monkeypatch):
    conftest = _root_conftest(request)
    monkeypatch.setenv(guard.CALLS_ENV, guard.write_stubs(str(tmp_path)))      # a record of its own

    clean, reporter = SimpleNamespace(exitstatus=0), _Reporter()
    conftest.pytest_sessionfinish(clean, 0)
    conftest.pytest_terminal_summary(reporter, 0, request.config)
    assert clean.exitstatus == 0 and reporter.sections == [] and reporter.lines == []

    subprocess.run([str(tmp_path / 'docker'), 'exec', '-u', 'trader', 'mmr-mmr-1', 'mmr', 'approve', '42'],
                   capture_output=True, timeout=120)

    reached = SimpleNamespace(exitstatus=0)
    conftest.pytest_sessionfinish(reached, 0)
    conftest.pytest_terminal_summary(reporter, 0, request.config)
    assert reached.exitstatus == 1
    assert reporter.sections == ['container runtime reached']
    (report,) = reporter.lines
    assert report.startswith('1 container-runtime command(s) were started by this test run')
    assert '    docker exec -u trader mmr-mmr-1 mmr approve 42' in report
    assert 'do not remove the stub' in report


def test_a_run_that_failed_anyway_keeps_its_own_status(request, tmp_path, monkeypatch):
    conftest = _root_conftest(request)
    monkeypatch.setenv(guard.CALLS_ENV, guard.write_stubs(str(tmp_path)))
    subprocess.run([str(tmp_path / 'podman'), 'ps'], capture_output=True, timeout=120)
    interrupted = SimpleNamespace(exitstatus=2)
    conftest.pytest_sessionfinish(interrupted, 2)
    assert interrupted.exitstatus == 2


def test_a_long_record_is_cut_and_says_so():
    report = guard.failure_report([f'docker exec mmr-mmr-1 mmr approve {n}' for n in range(25)])
    assert report.startswith('25 container-runtime command(s)')
    assert '    docker exec mmr-mmr-1 mmr approve 19' in report
    assert 'approve 20' not in report and '... and 5 more' in report
