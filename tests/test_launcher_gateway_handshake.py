"""start_services.sh starts the services only once the gateway's API has CONNECTED, and waits as long as it says.

The probe prints CONNECTED or NOT_CONNECTED. The script looked for the first word anywhere in
the output, so the second was taken for it. And its limit of 180 s was counted at 5 s an
attempt whatever an attempt took, which came to about 500 s for a gateway that is slow to log
in (2026-12-22).

Run in the sandbox of tests/launch_mode_sandbox.py; the probe (`uv run python -c ...`) is the
only thing replaced here.
"""
import re
import sys
import time

import pytest

from launch_mode_sandbox import AVAILABLE, SERVICES, START_SERVICES, Sandbox, services_are_up

pytestmark = pytest.mark.skipif(not AVAILABLE, reason='bash scripts')

# What the old count gave a gateway that lets every attempt run into its time-out: 35 attempts
# of 8 s, a second of interpreter and the 5 s pause, after the first 8 s.
REALLY_GOT = 8 + 35 * (8 + 1 + 5)


@pytest.fixture
def box(tmp_path):
    sandbox = Sandbox(tmp_path)
    sandbox.write_yaml('trading_mode: paper')
    return sandbox


def the_probe_says(box, *answers):
    """The n-th handshake probe prints the n-th answer, and every later one the last."""
    box._executable(box.root / 'the-rest', box._recorder('uv'))
    (box.root / 'answers').write_text('\n'.join(answers) + '\n')
    box._executable(box.bin / 'uv', f'''#!{sys.executable} -IS
import os, sys
root = {str(box.root)!r}
if sys.argv[1:4] != ['run', 'python', '-c']:
    os.execv(root + '/the-rest', [root + '/the-rest', *sys.argv[1:]])
asked = os.path.join(root, 'asked')
n = os.path.getsize(asked) if os.path.exists(asked) else 0
open(asked, 'a').write('.')
answers = open(root + '/answers').read().splitlines()
print(answers[min(n, len(answers) - 1)])
''')


def with_a_limit_of(box, seconds):
    text = box.launcher.read_text()
    stated = [int(number) for number in re.findall(r'^TIMEOUT=(\d+)$', text, re.M)]
    assert len(stated) == 2, 'the wait for the port, and the wait for the API'
    box.launcher.write_text(text.replace(f'TIMEOUT={stated[1]}\n', f'TIMEOUT={seconds}\n'))


def test_not_connected_is_not_connected(box):
    the_probe_says(box, 'NOT_CONNECTED', 'FAILED: TimeoutError()', 'CONNECTED')
    run = box.run(box.launcher, until=services_are_up)
    assert run.returncode is None and set(run.services()) == set(SERVICES), run.output
    assert (box.root / 'asked').read_text() == '...', 'the services were started on NOT_CONNECTED'


def test_a_gateway_whose_api_never_connects_starts_nothing_when_the_stated_time_is_up(box):
    the_probe_says(box, 'NOT_CONNECTED')
    with_a_limit_of(box, 3)
    began = time.monotonic()
    run = box.run(box.launcher)
    assert run.returncode == 1 and run.launches() == {}, run.output
    assert time.monotonic() - began >= 2, 'bash counts whole seconds; the wait was not measured'
    assert len((box.root / 'asked').read_text()) > 1, 'it was asked again until the time was up'
    assert 'IB Gateway API not reachable after 3s' in run.output and 'Last output: NOT_CONNECTED' in run.output


def test_a_slow_login_gets_no_less_time_than_it_really_got():
    limit = [int(number) for number in re.findall(r'^TIMEOUT=(\d+)$', START_SERVICES.read_text(), re.M)][1]
    assert limit >= REALLY_GOT
