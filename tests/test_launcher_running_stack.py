"""start_services.sh on the HOST beside the Docker stack: a start that finds the gateway's port
closed does not remove the running MMR container.

WHY THIS FILE EXISTS (second triage pass, defect BUG-199; fix unit C89)

    `./scripts/start_services.sh` without `--docker` or `--cli` is the launcher for running the services
    on the host beside a gateway container. With no flag or `--paper` it looks for the
    gateway's paper port, with `--live` for the live one, and when that port does not accept
    a connection it hands over to `./docker.sh -i` - which stops and REMOVES every container
    named mmr-mmr / mmr_mmr before it recreates the gateway. Typed by mistake on the machine
    where the Docker stack is trading, at a moment when the gateway container is down or
    being restarted (its watchdog restarts it; an operator may), that took the trading
    services down - the strategy executor with them, so no strategy exit, time exit or stop
    repair until someone started the stack again - and on the live account the recreated
    gateway waits for a phone approval.

WHAT IS STATED

    1. A host start (no flag, `--paper`, `--live`) that finds the gateway's port closed
       while an MMR container is RUNNING calls `./docker.sh` not at all, ends with status 1,
       launches nothing, and says why: the container by name and the commands that fit -
       `./docker.sh -u` or `./docker.sh -r` to work on the Docker stack, `./docker.sh -d`
       first to switch to running the services on the host. The runtime is only READ.
    2. With no MMR container running - none at all, a STOPPED left-over one (removing it is
       what `-i` is there for), or only other containers, the gateway's among them - the
       start hands over to `./docker.sh -i` exactly as before, and the question is asked
       BEFORE the hand-over.
    3. With no container runtime that answers, it hands over as before and lists nothing.
    4. `-g` keeps its meaning: its own `./docker.sh -d`, then `./docker.sh -i`.
    5. With the gateway's port open nothing is asked: no container command beyond the
       runtime detection, running MMR container or not.

    The same hand-over with NO runtime in the sandbox - `docker info` the only direct docker
    call - is tests/test_launcher_mode.py::TestTheReadinessPort::
    test_a_gateway_that_does_not_answer_is_started_through_docker_sh_and_never_through_docker;
    it is unchanged. With a runtime that answers, the read-only listing joins that list
    (statement 2 here).

HOW

    The repository's start_services.sh, whole, in the sandbox of tests/launch_mode_sandbox.py. That
    sandbox's `docker` and `podman` are recorders that always fail ("no runtime"), so the
    launcher never gets as far as asking one anything. Here one of them is replaced by a
    STAND-IN RUNTIME: it records every call exactly as the recorders do, answers `info`, and
    answers `ps` from a list of containers this file writes - honouring `-a`, `-q`,
    `--filter name=<regex>` / `status=` and `--format`, as docker and podman do, so that a
    script asking a different question (every container, the gateway's name) gets a
    different answer. Anything else it is asked - `rm`, `stop`, `compose up` - it records
    and fails; "every container untouched" is read from that record. No test starts a
    container runtime, and `./docker.sh` is the sandbox's recorder.
"""
import json
import shlex
import sys

import pytest

from launch_mode_sandbox import AVAILABLE, SERVICES, Sandbox, services_are_up

pytestmark = pytest.mark.skipif(not AVAILABLE, reason='bash scripts')

HOST_PORT = {'paper': '7497', 'live': '7496'}
MODE_OF = {(): 'paper', ('--paper',): 'paper', ('--live',): 'live'}
READ_ONLY = {'info', 'ps'}                  # what a runtime may be asked without anything changing

_RUNTIME = r'''
import json, os, re, sys
name, args = sys.argv[1], sys.argv[2:]
root = os.path.dirname(os.path.abspath(__file__))
line = json.dumps({'cmd': name, 'argv': args, 'env': dict(os.environ), 'cwd': os.getcwd()}) + '\n'
fd = os.open(os.path.join(root, 'calls.jsonl'), os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o644)
os.write(fd, line.encode())
os.close(fd)

def refuse(why):
    sys.stderr.write('stand-in ' + name + ': ' + why + '\n')
    sys.exit(125)

if args[:1] == ['info'] or args[:2] == ['compose', 'version']:
    sys.exit(0)
if args[:1] != ['ps']:
    refuse('not a read: ' + ' '.join(args))

everything = quiet = False
filters, template = [], None
rest = args[1:]
at = 0
def value_after(flag):
    global at
    if at + 1 >= len(rest):
        refuse(flag + ' needs a value')
    at += 1
    return rest[at]
while at < len(rest):
    word = rest[at]
    if word in ('--all',):
        everything = True
    elif word in ('--quiet',):
        quiet = True
    elif word == '--filter':
        filters.append(value_after(word))
    elif word.startswith('--filter='):
        filters.append(word[len('--filter='):])
    elif word == '--format':
        template = value_after(word)
    elif word.startswith('--format='):
        template = word[len('--format='):]
    elif word.startswith('-') and not word.startswith('--') and len(word) > 1:
        letters = word[1:]
        for number, letter in enumerate(letters):
            if letter == 'a':
                everything = True
            elif letter == 'q':
                quiet = True
            elif letter == 'f':
                filters.append(letters[number + 1:] or value_after('-f'))
                break
            else:
                refuse('ps: unknown flag ' + word)
    else:
        refuse('ps: unknown argument ' + word)
    at += 1

containers = json.load(open(os.path.join(root, 'containers.json')))
shown = [c for c in containers if everything or c['running']]
for wanted in filters:
    key, _, value = wanted.partition('=')
    if key == 'name':
        shown = [c for c in shown if re.search(value, c['name'])]
    elif key == 'status':
        shown = [c for c in shown if ('running' if c['running'] else 'exited') == value]
    else:
        refuse('ps: a filter this stand-in does not model: ' + wanted)
for c in shown:
    status = 'Up 3 hours' if c['running'] else 'Exited (0) 2 hours ago'
    if quiet:
        print(c['id'])
    elif template is not None:
        print(template.replace('{{.Names}}', c['name']).replace('{{.ID}}', c['id']).replace('{{.Status}}', status))
    else:
        print(c['id'] + '   ' + c['name'] + '   ' + status)
sys.exit(0)
'''


def container(name: str, running: bool) -> dict:
    return {'name': name, 'id': f'{abs(hash(name)) % 16 ** 12:012x}', 'running': running}


MMR_UP = container('mmr-mmr-1', True)
MMR_STOPPED = container('mmr-mmr-1', False)
GATEWAY_UP = container('mmr-ib-gateway-1', True)
GATEWAY_STOPPED = container('mmr-ib-gateway-1', False)
SOMETHING_ELSE = container('scraper-news-1', True)


def give_a_runtime(box, containers, runtime: str = 'docker') -> None:
    """``runtime`` (docker or podman) answers in this sandbox, and holds ``containers``."""
    (box.root / 'runtime.py').write_text(_RUNTIME)
    (box.root / 'containers.json').write_text(json.dumps(list(containers)))
    box._executable(box.bin / runtime, (
        f'#!/bin/sh\nexec {shlex.quote(sys.executable)} -IS '
        f'{shlex.quote(str(box.root / "runtime.py"))} {shlex.quote(runtime)} "$@"\n'))


def handed_over(so_far) -> bool:
    return bool(so_far.commands('docker.sh')) or services_are_up(so_far)


def subcommands(run, runtime: str = 'docker') -> list:
    return [call['argv'][0] for call in run.commands(runtime)]


def listings(run, runtime: str = 'docker') -> list:
    return [call['argv'] for call in run.commands(runtime) if call['argv'][:1] == ['ps']]


def position(run, cmd: str, first_word: str) -> int:
    """Where in the run's record the first ``cmd <first_word> ...`` stands."""
    return next(number for number, call in enumerate(run.calls)
                if call['cmd'] == cmd and call['argv'][:1] == [first_word])


@pytest.fixture
def box(tmp_path):
    sandbox = Sandbox(tmp_path)
    sandbox.write_yaml('trading_mode: paper')
    return sandbox


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 1. The MMR container is running and the gateway's port is closed: nothing is handed over
# ═════════════════════════════════════════════════════════════════════════════════════════════

FLAGS = [pytest.param((), id='no flag'), pytest.param(('--paper',), id='--paper'), pytest.param(('--live',), id='--live')]
RUNNING_STACKS = [
    pytest.param([MMR_UP, GATEWAY_STOPPED], 'mmr-mmr-1', id='the gateway container is down'),
    pytest.param([MMR_UP], 'mmr-mmr-1', id='the gateway container is gone (being recreated)'),
    pytest.param([MMR_UP, GATEWAY_UP], 'mmr-mmr-1', id='the gateway container is up and its port does not answer'),
    pytest.param([container('mmr_mmr_1', True), GATEWAY_STOPPED, SOMETHING_ELSE], 'mmr_mmr_1',
                 id='named with underscores, beside a container that is not ours'),
]


def refused_beside(box, containers, flags, runtime: str = 'docker'):
    give_a_runtime(box, containers, runtime)
    box.close_ports(HOST_PORT[MODE_OF[tuple(flags)]])
    return box.run(box.launcher, *flags, until=handed_over)


class TestAHostStartBesideARunningStackWhoseGatewayDoesNotAnswer:
    @pytest.mark.parametrize('flags', FLAGS)
    @pytest.mark.parametrize('containers, name', RUNNING_STACKS)
    def test_docker_sh_is_not_called_and_the_start_ends_with_status_1(self, box, containers, name, flags):
        run = refused_beside(box, containers, flags)
        assert run.commands('docker.sh') == [], run.output
        assert run.returncode == 1, run.output

    @pytest.mark.parametrize('flags', FLAGS)
    def test_nothing_is_launched_and_the_gateway_is_looked_for_once_on_the_port_of_that_mode(self, box, flags):
        run = refused_beside(box, [MMR_UP, GATEWAY_STOPPED], flags)
        assert run.returncode == 1 and run.launches() == {}, run.output
        assert run.probes() == [('127.0.0.1', HOST_PORT[MODE_OF[tuple(flags)]])]         # no wait for a gateway

    @pytest.mark.parametrize('flags', FLAGS)
    @pytest.mark.parametrize('containers, name', RUNNING_STACKS)
    def test_the_message_names_the_container_and_the_three_commands_that_fit(self, box, containers, name, flags):
        run = refused_beside(box, containers, flags)
        assert name in run.output, run.output
        for command in ('./docker.sh -u', './docker.sh -r', './docker.sh -d'):
            assert command in run.output, run.output
        assert 'Starting IB Gateway container' not in run.output        # it never said it was handing over

    @pytest.mark.parametrize('flags', FLAGS)
    @pytest.mark.parametrize('containers, name', RUNNING_STACKS)
    def test_every_container_is_untouched_the_runtime_was_only_read(self, box, containers, name, flags):
        run = refused_beside(box, containers, flags)
        assert set(subcommands(run)) == READ_ONLY, run.commands('docker')
        assert run.commands('podman') == []               # docker answered: nothing else is asked
        assert json.loads((box.root / 'containers.json').read_text()) == containers

    def test_two_running_mmr_containers_are_both_named_on_one_line(self, box):
        run = refused_beside(box, [MMR_UP, container('mmr_mmr_run_7', True), GATEWAY_STOPPED], ())
        assert run.commands('docker.sh') == [] and run.returncode == 1, run.output
        assert any('mmr-mmr-1 mmr_mmr_run_7' in line for line in run.output.splitlines()), run.output

    def test_the_runtime_asked_is_the_one_that_was_detected(self, box):
        """docker does not answer on this machine (the sandbox's recorder), podman does."""
        run = refused_beside(box, [container('mmr_mmr_1', True)], ('--live',), runtime='podman')
        assert run.commands('docker.sh') == [] and run.returncode == 1, run.output
        assert 'mmr_mmr_1' in run.output
        assert [call['argv'] for call in run.commands('docker')] == [['info']]
        assert listings(run, 'podman') and set(subcommands(run, 'podman')) <= READ_ONLY | {'compose'}


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 2. No MMR container is running: `./docker.sh -i`, as before - and asked before, not after
# ═════════════════════════════════════════════════════════════════════════════════════════════

NO_RUNNING_MMR = [
    pytest.param([], id='no container at all'),
    pytest.param([MMR_STOPPED], id='a stopped left-over MMR container'),
    pytest.param([MMR_STOPPED, GATEWAY_STOPPED], id='the whole stack stopped'),
    pytest.param([GATEWAY_UP], id='the gateway container up (its port not answering) and no MMR container'),
    pytest.param([GATEWAY_UP, SOMETHING_ELSE, MMR_STOPPED], id='other containers up, the MMR one stopped'),
]


class TestAHostStartWithNoMMRContainerRunning:
    @pytest.mark.parametrize('flags', FLAGS)
    @pytest.mark.parametrize('containers', NO_RUNNING_MMR)
    def test_the_gateway_is_started_through_docker_sh_i_exactly_once(self, box, containers, flags):
        give_a_runtime(box, containers)
        box.close_ports(HOST_PORT[MODE_OF[tuple(flags)]])
        run = box.run(box.launcher, *flags, until=handed_over)
        assert [call['argv'] for call in run.commands('docker.sh')] == [['-i']], run.output
        assert run.services() == {}                       # no service before the gateway answers

    @pytest.mark.parametrize('containers', NO_RUNNING_MMR)
    def test_the_running_containers_were_asked_for_before_the_hand_over_and_only_read(self, box, containers):
        give_a_runtime(box, containers)
        box.close_ports(7497)
        run = box.run(box.launcher, until=handed_over)
        assert len(listings(run)) == 1, run.commands('docker')
        assert position(run, 'docker', 'ps') < position(run, 'docker.sh', '-i')
        assert subcommands(run) == ['info', 'ps']         # `docker info` and the listing: the only direct calls

    def test_the_whole_start_goes_on_to_wait_for_the_gateway_it_asked_for(self, box):
        """Not torn down at the hand-over: `-i` once, then the wait for the port (which stays
        closed here, so the launcher gives up by itself) - and no second question."""
        give_a_runtime(box, [MMR_STOPPED])
        box.close_ports(7497)
        run = box.run(box.launcher, until=services_are_up)
        assert [call['argv'] for call in run.commands('docker.sh')] == [['-i']]
        assert len(listings(run)) == 1 and len(run.probes()) > 1
        assert run.returncode == 1 and 'did not open port' in run.output, run.output


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 3. No runtime answers: the hand-over as before, and nothing is listed
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestAHostStartWithNoRuntimeThatAnswers:
    def test_with_the_sandboxes_own_recorders_nothing_is_listed_and_docker_sh_i_is_called(self, box):
        box.close_ports(7497)
        run = box.run(box.launcher, until=handed_over)
        assert [call['argv'] for call in run.commands('docker.sh')] == [['-i']]
        assert [call['argv'] for call in run.commands('docker')] == [['info']]
        assert [call['argv'] for call in run.commands('podman')] == [['info']]


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 4. -g: its own teardown, then the gateway - whatever is running
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestRestartAll:
    @pytest.mark.parametrize('flags', [('-g',), ('-g', '--live'), ('--restart-all',)])
    @pytest.mark.parametrize('containers', [[MMR_UP, GATEWAY_STOPPED], [MMR_STOPPED], []])
    def test_g_stops_the_stack_itself_and_then_starts_the_gateway(self, box, containers, flags):
        """The sandbox's `./docker.sh -d` is a recorder: the containers are as they were when
        the gateway block is reached. `-g` is the operator asking for exactly this."""
        give_a_runtime(box, containers)
        box.close_ports(HOST_PORT['live' if '--live' in flags else 'paper'])
        run = box.run(box.launcher, *flags, until=lambda so_far: len(so_far.commands('docker.sh')) >= 2
                      or services_are_up(so_far))
        assert [call['argv'] for call in run.commands('docker.sh')] == [['-d'], ['-i']], run.output


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 5. The port is open: nothing is asked
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestAHostStartWhoseGatewayAnswers:
    @pytest.mark.parametrize('containers', [[MMR_UP, GATEWAY_UP], [GATEWAY_UP], []])
    def test_no_container_command_beyond_the_runtime_detection(self, box, containers):
        give_a_runtime(box, containers)
        run = box.run(box.launcher, '--live', until=services_are_up)
        assert run.returncode is None and set(run.services()) == set(SERVICES), run.output
        assert run.commands('docker.sh') == []
        assert [call['argv'] for call in run.commands('docker')] == [['info']]
        assert run.commands('podman') == []


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The stand-in runtime answers as a runtime does
# ═════════════════════════════════════════════════════════════════════════════════════════════
# Every statement above is read from what the stand-in answered. If it listed stopped
# containers without `-a`, or ignored the name it was asked for, a launcher asking the wrong
# question would get the right answer.

class TestTheStandInRuntime:
    STACK = [MMR_UP, GATEWAY_STOPPED, SOMETHING_ELSE, container('mmr_mmr_run_1', False)]

    def ask(self, box, *args) -> tuple:
        import subprocess
        give_a_runtime(box, self.STACK)
        done = subprocess.run([str(box.bin / 'docker'), *args], capture_output=True, text=True,
                              env={'PATH': str(box.bin), 'HOME': str(box.home)})
        return done.returncode, done.stdout.split()

    @pytest.mark.parametrize('args, names', [
        (('ps', '--format', '{{.Names}}'), ['mmr-mmr-1', 'scraper-news-1']),
        (('ps', '-a', '--format', '{{.Names}}'), ['mmr-mmr-1', 'mmr-ib-gateway-1', 'scraper-news-1', 'mmr_mmr_run_1']),
        (('ps', '--filter', 'name=mmr[-_]mmr', '--format', '{{.Names}}'), ['mmr-mmr-1']),
        (('ps', '-a', '--filter', 'name=mmr[-_]mmr', '--format', '{{.Names}}'), ['mmr-mmr-1', 'mmr_mmr_run_1']),
        (('ps', '--filter', 'name=mmr[-_]ib-gateway', '--format', '{{.Names}}'), []),
        (('ps', '-a', '--filter', 'name=mmr[-_]ib-gateway', '--format', '{{.Names}}'), ['mmr-ib-gateway-1']),
        (('ps', '-a', '--filter', 'status=running', '--filter', 'name=mmr', '--format', '{{.Names}}'), ['mmr-mmr-1']),
    ])
    def test_ps_lists_running_containers_unless_asked_for_all_and_matches_the_name_as_a_pattern(self, box, args, names):
        assert self.ask(box, *args) == (0, names)

    def test_q_prints_ids_in_every_spelling_docker_sh_uses(self, box):
        ids = [MMR_UP['id'], self.STACK[3]['id']]
        assert self.ask(box, 'ps', '-aq', '--filter', 'name=mmr[-_]mmr') == (0, ids)
        assert self.ask(box, 'ps', '-a', '-q', '--filter', 'name=mmr[-_]mmr') == (0, ids)
        assert self.ask(box, 'ps', '-aqf', 'name=mmr[-_]mmr') == (0, ids)
        assert self.ask(box, 'ps', '-q', '--filter', 'name=mmr[-_]mmr') == (0, ids[:1])

    @pytest.mark.parametrize('args', [('rm', '-f', 'mmr-mmr-1'), ('stop', 'mmr-mmr-1'), ('compose', 'up', '-d'),
                                      ('ps', '--filter', 'network=mmr_default'), ('ps', '--no-such-flag')])
    def test_anything_that_is_not_a_read_it_models_fails_and_is_on_the_record(self, box, args):
        status, printed = self.ask(box, *args)
        assert status == 125 and printed == []
        assert json.loads(box.calls_file.read_text().splitlines()[-1])['argv'] == list(args)
