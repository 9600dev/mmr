"""docker.sh and an account number that does not fit the trading mode.

A fresh install on 2026-12-22: the setup asked for the account number before the mode, a live
number was typed, the mode was left at paper, and nothing compared the two. trader_service
refused the pair on every start, as it should; docker.sh waited 300 s, said ``NOT healthy``
and named no reason.

Now the setup asks for the mode first and does not take a number that does not fit it, an
``.env`` that names such a pair is refused before anything is built or stopped, and when
trader_service refuses its account the wait ends and its own words are shown, with every
account number cut short.

Nothing here reaches docker: the functions are lifted out of docker.sh and run with a shell
function for ``$RUNTIME``; the whole script runs in a scratch directory with a recorder on PATH.
"""
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from trader.trading.trading_runtime import AccountNotPinnedError, Trader

ROOT = Path(__file__).resolve().parents[1]
DOCKER_SH = ROOT / 'docker.sh'
RUN_SH = ROOT / 'run.sh'
PAPER, LIVE = 'DU1234567', 'U12345678'

pytestmark = pytest.mark.skipif(sys.platform == 'win32' or shutil.which('bash') is None, reason='bash scripts')

HARNESS = r'''
set -o errexit -o pipefail -o noclobber -o nounset
SRC="$1"; BUILDDIR="$2"; shift 2
RUNTIME=fake_runtime
fake_runtime() {
    case "$1" in
        inspect) echo "${FAKE_HEALTH:-starting}" ;;
        logs) cat "$BUILDDIR/container.log" ;;
        *) echo "unexpected: $*" >&2; return 9 ;;
    esac
}
sleep() { :; }
extract() { sed -n "/^$1() {/,/^}\$/p" "$SRC"; }
for fn in account_mode_problem mask_accounts check_account setup_credentials trader_startup_error \
          wait_for_healthy verify_stack print_go_next_steps env_trading_mode env_account_problem; do
    body="$(extract "$fn")"
    if [ -n "$body" ]; then eval "$body"; fi
done
MMR_DIR="$BUILDDIR"
eval "$(grep -E '^TRADER_REFUSED=' "$SRC" || true)"
'''


@pytest.fixture
def bash(tmp_path):
    def run(script, source=DOCKER_SH, stdin='', env=None):
        harness = tmp_path / 'harness.sh'
        harness.write_text(HARNESS + script)
        clean = {k: v for k, v in os.environ.items() if k not in ('TRADING_MODE', 'IB_ACCOUNT', 'MMR_VERIFY_CMD')}
        return subprocess.run(['bash', str(harness), str(source), str(tmp_path)], input=stdin, text=True, timeout=30,
                              stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env={**clean, **(env or {})})
    return run


def _trader_refuses(mode, account):
    trader = Trader.__new__(Trader)
    trader.paper_trading, trader.ib_account = mode == 'paper', account
    try:
        trader._assert_account_pinned([account])
    except AccountNotPinnedError:
        return True
    return False


# ── the rule is trader_service's ─────────────────────────────────────────────

@pytest.mark.parametrize('mode', ['paper', 'live'])
@pytest.mark.parametrize('account', [PAPER, LIVE, 'DUM123456', 'DF1234567', 'F1234567', 'du1234567', 'I1234567'])
def test_the_scripts_refuse_exactly_the_pairs_the_trader_refuses(bash, tmp_path, mode, account):
    refused = _trader_refuses(mode, account)
    said = bash(f'account_mode_problem {mode} {account}')
    assert said.returncode == 0 and bool(said.stdout.strip()) is refused, said.stdout
    (tmp_path / '.env').write_text(f'TRADING_MODE={mode}\nIB_ACCOUNT={account}\n')
    doctor = bash('env_account_problem', source=RUN_SH)
    assert doctor.returncode == 0 and bool(doctor.stdout.strip()) is refused, doctor.stdout


# ── the first-time setup ─────────────────────────────────────────────────────

def _env(tmp_path):
    return dict(line.split('=', 1) for line in (tmp_path / '.env').read_text().splitlines()
                if '=' in line and not line.startswith('#'))


@pytest.mark.parametrize('mode_answer, typed, mode, kept', [
    ('', [PAPER], 'paper', PAPER),
    ('', [LIVE, PAPER], 'paper', PAPER),              # what happened on 2026-12-22, and the way out of it
    ('1', ['', LIVE, f' {PAPER.lower()} '], 'paper', PAPER),
    ('2', [LIVE], 'live', LIVE),
    ('live', [PAPER, LIVE], 'live', LIVE),
])
def test_the_setup_keeps_asking_until_the_number_fits_the_mode(bash, tmp_path, mode_answer, typed, mode, kept):
    answers = [mode_answer, 'someone', 'secret', *typed, '', '']
    run = bash('setup_credentials', stdin='\n'.join(answers) + '\n')
    assert run.returncode == 0, run.stdout
    written = _env(tmp_path)
    assert (written['TRADING_MODE'], written['IB_ACCOUNT']) == (mode, kept)
    assert (written['TWS_USERID'], written['TWS_PASSWORD']) == ('someone', 'secret')
    assert run.stdout.count('Not saved:') == sum(1 for number in typed if number and _trader_refuses(mode, number.strip().upper()))
    assert (tmp_path / '.env').stat().st_mode & 0o777 == 0o600


def test_the_setup_ends_with_its_input_and_writes_nothing(bash, tmp_path):
    run = bash('setup_credentials', stdin=f'\nsomeone\nsecret\n{LIVE}\n')
    assert run.returncode != 0
    assert not (tmp_path / '.env').exists()


# ── an .env that is already there ────────────────────────────────────────────

@pytest.fixture
def whole_script(tmp_path):
    """docker.sh itself, in a scratch checkout, with a ``docker`` that only writes down its calls."""
    app, bin_dir, home, calls = tmp_path / 'app', tmp_path / 'bin', tmp_path / 'home', tmp_path / 'calls'
    for directory in (app / 'scripts', bin_dir, home):
        directory.mkdir(parents=True)
    shutil.copy(DOCKER_SH, app / 'docker.sh')
    for name in ('docker', 'podman', 'uv', 'python3'):
        stub = bin_dir / name
        stub.write_text(f'#!/bin/bash\necho "{name} $*" >> "{calls}"\nexit 0\n')
        stub.chmod(0o755)

    def run(flag, env_file):
        (app / '.env').write_text(env_file)
        result = subprocess.run(['bash', str(app / 'docker.sh'), flag], text=True, timeout=60, stdin=subprocess.DEVNULL,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                env={'PATH': f'{bin_dir}:/usr/bin:/bin', 'HOME': str(home), 'MMR_CONTAINER_RUNTIME': 'docker'})
        return result, calls.read_text().splitlines() if calls.exists() else []
    return run


@pytest.mark.parametrize('flag', ['-u', '-g', '--start', '-r'])
@pytest.mark.parametrize('mode, account', [('paper', LIVE), ('live', PAPER), (' Paper ', LIVE), ('both', PAPER)])
def test_a_start_on_a_pair_that_cannot_run_is_refused_before_anything_is_touched(whole_script, flag, mode, account):
    result, calls = whole_script(flag, f'TWS_USERID=u\nTWS_PASSWORD=p\nTRADING_MODE="{mode}"\nIB_ACCOUNT={account}\n')
    assert result.returncode == 1, result.stdout
    assert 'MMR cannot start with this .env' in result.stdout and 'Nothing was built, started or stopped' in result.stdout
    assert account not in result.stdout, 'an account number was printed'
    changing = [call for call in calls if re.search(r'\b(build|up|down|stop|rm|pull|create|kill|restart)\b', call)]
    assert changing == [], calls


@pytest.mark.parametrize('flag', ['-d', '-l'])
def test_a_stop_and_the_logs_ask_nothing_about_the_account(whole_script, flag):
    result, _ = whole_script(flag, f'TWS_USERID=u\nTWS_PASSWORD=p\nTRADING_MODE=paper\nIB_ACCOUNT={LIVE}\n')
    assert 'MMR cannot start with this .env' not in result.stdout


@pytest.mark.parametrize('env_file', [
    f'TRADING_MODE=paper\nIB_ACCOUNT={PAPER}\n', f'TRADING_MODE=live\nIB_ACCOUNT={LIVE}\n', f'IB_ACCOUNT={PAPER}\n',
    'TRADING_MODE=paper\nIB_ACCOUNT=\n',              # trader.yaml may state it
    'TRADING_MODE=paper\n', None])
def test_every_other_env_file_goes_on(bash, tmp_path, env_file):
    if env_file is not None:
        (tmp_path / '.env').write_text(env_file)
    run = bash('check_account; echo went on')
    assert (run.returncode, run.stdout) == (0, 'went on\n')


# ── trader_service refuses the account it was given ──────────────────────────

ERROR = 'trader.trading.trading_runtime.AccountNotPinnedError: SAFETY: '
NOT_MANAGED = f'{ERROR}configured ib_account "{LIVE}" is not among IB managed accounts [\'{PAPER}\']. Refusing to continue.\n'
NOTHING_MANAGED = f'{ERROR}IB returned no managed accounts; cannot verify ib_account "{PAPER}". Refusing to continue.\n'
EXITED = '[supervise] trader_service exited rc=1 after 1s — restart #1 in 5s\n'
VERIFIED = '[12/22/26 17:20:01] INFO     [trading_runtime] trading mode verified: paper,\n'
AFTER_THE_WAIT = 'ok=0; wait_for_healthy || ok=1; verify_stack || ok=1; print_go_next_steps "$ok"; exit "$ok"'


def test_a_refused_account_ends_the_wait_and_is_shown_in_the_traders_words(bash, tmp_path):
    (tmp_path / 'container.log').write_text('Traceback (most recent call last):\n' + NOT_MANAGED + EXITED)
    run = bash(AFTER_THE_WAIT, env={'MMR_VERIFY_CMD': 'echo VERIFY-RAN'})
    assert run.returncode == 1
    assert 'not waiting any longer' in run.stdout and 'NOT healthy after' not in run.stdout
    assert 'configured ib_account "U..." is not among IB managed accounts [\'DU...\']' in run.stdout
    assert PAPER not in run.stdout and LIVE not in run.stdout, 'an account number was printed'
    assert './run.sh stop && ./run.sh start' in run.stdout
    assert 'VERIFY-RAN' not in run.stdout and 'Triage' not in run.stdout


@pytest.mark.parametrize('log, shown', [
    (NOTHING_MANAGED + EXITED, 'IB returned no managed accounts'),        # the login may be on its way: waited for
    ('RuntimeError: the disk is full\n' + EXITED, 'RuntimeError: the disk is full'),
    (NOT_MANAGED + EXITED + VERIFIED, None),                              # it has come up since
    ('RuntimeError: of another service\n', None),                         # trader_service did not stop
    ('', None),
])
def test_anything_else_is_waited_for_and_the_last_error_is_named(bash, tmp_path, log, shown):
    (tmp_path / 'container.log').write_text(log)
    run = bash(AFTER_THE_WAIT, env={'MMR_VERIFY_CMD': 'false', 'MMR_GO_HEALTH_TIMEOUT': '10'})
    assert run.returncode == 1 and 'NOT healthy after 10s' in run.stdout and 'Triage, in order' in run.stdout
    assert ('trader_service last stopped with:' in run.stdout) is (shown is not None), run.stdout
    assert shown is None or shown in run.stdout
    assert PAPER not in run.stdout and LIVE not in run.stdout


def test_a_healthy_stack_is_not_asked_about_old_errors(bash, tmp_path):
    (tmp_path / 'container.log').write_text(NOT_MANAGED + EXITED)
    run = bash(AFTER_THE_WAIT, env={'FAKE_HEALTH': 'healthy', 'MMR_VERIFY_CMD': 'true'})
    assert run.returncode == 0 and 'trade-ready' in run.stdout


# ── the template ─────────────────────────────────────────────────────────────

def test_the_template_names_the_account_variable_the_container_is_given():
    """It named IB_PAPER_ACCOUNT and IB_LIVE_ACCOUNT, which compose does not pass on."""
    template = (ROOT / '.env.example').read_text()
    named = set(re.findall(r'^(IB_\w*ACCOUNT)=', template, re.M))
    assert named == {'IB_ACCOUNT'}
    assert 'IB_ACCOUNT: ${IB_ACCOUNT:-}' in (ROOT / 'docker-compose.yml').read_text()
