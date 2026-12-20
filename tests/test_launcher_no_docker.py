"""start_services.sh --no-docker: the services on this machine, beside a gateway the user runs.

WHAT IS STATED

    1. With --no-docker the launcher never calls docker, podman or ./docker.sh: not to detect
       a runtime, not to start a gateway, not under -g. The gateway is an IB Gateway or TWS
       the user runs himself.
    2. It looks for that gateway where the services will connect: the host and the port of
       the mode that trader.yaml states (a standalone IB Gateway listens on 4002 / 4001, not
       on the 7497 / 7496 the gateway container is mapped to). A variable of the invoking
       shell still decides, and a key the file does not state - or states as something that
       is not a port - leaves the default.
    3. With nothing listening there it starts no service, ends with status 1 and says what
       to do: start TWS or IB Gateway with its API enabled, which port for paper and for
       live, or use --hybrid.
    4. It cannot be combined with --docker or --news (both exist to start containers).
    5. THE ACCOUNT IS NOT ITS BUSINESS: the mode, the file's mode line, the configuration
       file and the environment each service is launched with are exactly what the same
       command line gives without the option.
    6. What it tells the operator to type next starts the services THIS way: on a first run
       the mode-mismatch refusal and "Start services later with:" name ./run.sh --no-docker,
       not the hybrid command (which would start a gateway container).

HOW

    The repository's start_services.sh, whole, in the sandbox of tests/launch_mode_sandbox.py
    (a scratch HOME; `uv`, `nc`, `docker`, `podman`, `pgrep` and `./docker.sh` are recorders).
"""
import json
import shutil

import pytest

from launch_mode_sandbox import AVAILABLE, SERVICES, Sandbox, services_are_up, shipped_template

pytestmark = pytest.mark.skipif(not AVAILABLE, reason='bash scripts')

OWN_GATEWAY = ('trading_mode: paper\nib_server_address: 10.1.2.3\nib_paper_account: DU111\nib_live_account: U999\n'
               'ib_paper_port: 4002\nib_live_port: 4001\n')


@pytest.fixture
def box(tmp_path):
    sandbox = Sandbox(tmp_path)
    sandbox.write_yaml('trading_mode: paper')
    return sandbox


def container_calls(run):
    return [(call['cmd'], call['argv']) for call in run.calls if call['cmd'] in ('docker', 'podman', 'docker.sh')]


class TestNothingReachesAContainerRuntime:
    @pytest.mark.parametrize('flags', [(), ('--paper',), ('--live',), ('-g',), ('-g', '--live')], ids=lambda flags: ' '.join(flags) or 'no flag')
    def test_a_start_beside_a_listening_gateway(self, box, flags):
        run = box.run(box.launcher, '--no-docker', *flags, until=services_are_up)
        assert run.returncode is None, run.output
        assert container_calls(run) == [], 'not even the runtime detection'
        assert set(run.services()) == set(SERVICES)
        assert 'using it (--no-docker: no container is started)' in run.output
        assert 'vnc://' not in run.output, 'there is no gateway container to look into'
        if '-g' in flags:
            # the leftover services are still stopped; the gateway is the user's and is left
            assert run.commands('pgrep') and 'IB Gateway / TWS is yours (--no-docker): left as it is.' in run.output

    @pytest.mark.parametrize('flags, port', [((), '7497'), (('--paper',), '7497'), (('--live',), '7496'), (('-g',), '7497')],
                             ids=lambda value: ' '.join(value) if isinstance(value, tuple) else value)
    def test_with_no_gateway_listening_nothing_is_started_and_the_way_out_is_said(self, box, flags, port):
        box.close_ports(port)
        run = box.run(box.launcher, '--no-docker', *flags)
        assert run.returncode == 1, run.output
        assert container_calls(run) == []
        assert run.launches() == {}, 'no service, no dashboard, no handshake'
        mode = 'live' if '--live' in flags else 'paper'
        for said in (f'Nothing is listening on 127.0.0.1:{port}, where the {mode} gateway is expected. Nothing was started.',
                     'Start TWS or IB Gateway', 'enable its API', '7497 (paper) or 7496 (live) in TWS',
                     '4002 (paper) or', '4001 (live) in a standalone IB Gateway', f'ib_{mode}_port', './run.sh --hybrid'):
            assert said in run.output, (said, run.output)

    def test_the_cli_asks_no_runtime_where_the_gateway_is(self, box):
        run = box.run(box.launcher, '--no-docker', '--cli')
        assert run.returncode == 0, run.output
        assert container_calls(run) == [] and run.launches().keys() == {'trader.mmr_cli'}

    @pytest.mark.parametrize('other, said', [('--docker', '--docker (everything in containers) and --no-docker'),
                                             ('--news', '--news starts the news scraper\'s container stack')])
    @pytest.mark.parametrize('order', [0, 1])
    def test_it_cannot_be_combined_with_an_option_that_starts_containers(self, box, other, said, order):
        flags = ('--no-docker', other) if order == 0 else (other, '--no-docker')
        before = box.trader_yaml.read_text()
        run = box.run(box.launcher, *flags)
        assert run.returncode == 1 and said in run.output, run.output
        assert run.calls == [] and box.trader_yaml.read_text() == before


class TestItLooksForTheGatewayWhereTheServicesWillConnect:
    @pytest.mark.parametrize('flags, port', [((), '4002'), (('--live',), '4001')], ids=['paper', 'live'])
    def test_the_host_and_the_port_of_the_mode_are_the_files(self, box, flags, port):
        box.trader_yaml.write_text(OWN_GATEWAY)
        box.close_ports('7497', '7496')                  # where the gateway CONTAINER would be
        run = box.run(box.launcher, '--no-docker', *flags, until=services_are_up)
        assert run.returncode is None, run.output
        assert set(run.probes()) == {('10.1.2.3', port)}
        assert run.banner('IB host:') == '10.1.2.3' and run.banner('IB port:') == port

    def test_a_closed_port_of_the_files_is_what_is_named(self, box):
        box.trader_yaml.write_text(OWN_GATEWAY)
        box.close_ports('4002')
        run = box.run(box.launcher, '--no-docker')
        assert run.returncode == 1 and 'Nothing is listening on 10.1.2.3:4002' in run.output, run.output
        assert run.launches() == {}

    def test_a_variable_of_the_invoking_shell_still_decides(self, box):
        box.trader_yaml.write_text(OWN_GATEWAY)
        run = box.run(box.launcher, '--no-docker', env={'IB_SERVER_ADDRESS': '10.9.9.9', 'IB_SERVER_PORT': '5555'},
                      until=services_are_up)
        assert set(run.probes()) == {('10.9.9.9', '5555')}, run.output

    @pytest.mark.parametrize('lines', ['', 'ib_paper_port: soon\nib_server_address:\n', 'ib_paper_port: 0\n',
                                       "ib_paper_port: '4002'\nib_server_address: two words\n"],
                             ids=['not stated', 'not a port, no host', 'zero', 'quoted, a host of two words'])
    def test_a_key_the_file_does_not_state_as_a_host_or_a_port_leaves_the_default(self, box, lines):
        box.trader_yaml.write_text('trading_mode: paper\nib_paper_account: DU111\n' + lines)
        run = box.run(box.launcher, '--no-docker', until=services_are_up)
        assert set(run.probes()) == {('127.0.0.1', '7497')}, run.output

    def test_without_the_option_the_file_is_not_where_the_launcher_looks(self, box):
        """The default mode starts the gateway CONTAINER, whose mapping on this machine is
        fixed: what the file states for the user's own gateway is not asked. As before."""
        box.trader_yaml.write_text(OWN_GATEWAY)
        run = box.run(box.launcher, until=services_are_up)
        assert set(run.probes()) == {('127.0.0.1', '7497')}, run.output


class TestWhatItTellsTheOperatorToTypeStartsTheServicesThisWay:
    @staticmethod
    def first_run(box, *flags, mode_typed='', start_now='y'):
        """No ~/.config/mmr, the shipped defaults beside the launcher; ``mode_typed`` at the
        wizard's mode prompt, Enter at its other seven, ``start_now`` at "Start services now?"."""
        shutil.rmtree(box.config_dir)
        box.install_config_defaults()
        run = box.run(box.launcher, *flags, stdin=mode_typed + '\n' + '\n' * 7 + start_now + '\n', until=services_are_up)
        assert 'First run detected' in run.output and 'Setup complete' in run.output, run.output
        return run

    @pytest.mark.parametrize('option, command', [(('--no-docker',), './run.sh --no-docker'), ((), './run.sh --hybrid')])
    def test_the_first_run_refusal_names_the_command_for_each_mode(self, box, option, command):
        """The wizard was answered live and the launcher had no flag (paper): nothing starts,
        and the two commands it names are for the way this launcher was asked to run."""
        run = self.first_run(box, *option, mode_typed='live')
        assert run.returncode == 1 and run.launches() == {} and container_calls(run) == [], run.output
        assert f'To start in live mode:  {command} --live' in run.output, run.output
        assert f'To start in paper mode:  {command} --paper' in run.output, run.output
        assert box.trader_yaml.read_text() == shipped_template('trading_mode: live'), "the wizard's answer stays"

    @pytest.mark.parametrize('option, command', [(('--no-docker',), './run.sh --no-docker'), ((), './run.sh --hybrid')])
    def test_declining_the_start_names_the_command_that_starts_it_later(self, box, option, command):
        run = self.first_run(box, *option, start_now='n')
        assert run.returncode == 0 and run.launches() == {}, run.output
        assert run.output.rstrip().endswith(f'Start services later with: {command}'), run.output


def _what_each_service_was_given(run, box):
    """module -> the environment of its launch, without what differs between two sandboxes."""
    given = {}
    for module, launch in run.launches().items():
        env = {name: value.replace(str(box.root), '<box>') for name, value in launch['env'].items()
               if name not in ('_', 'SHLVL', 'PWD', 'OLDPWD')}
        given[module] = json.dumps([launch['cmd'], launch['argv'], launch['cwd'].replace(str(box.root), '<box>'), env],
                                   sort_keys=True)
    return given


class TestTheAccountIsNotItsBusiness:
    @pytest.mark.parametrize('first_line', ['trading_mode: paper', 'trading_mode: live'])
    @pytest.mark.parametrize('flags', [(), ('--paper',), ('--live',), ('--live', '--config', 'other.yaml')],
                             ids=lambda flags: ' '.join(flags) or 'no flag')
    def test_mode_file_and_every_service_environment_are_what_the_same_command_gives_without_it(self, tmp_path, first_line, flags):
        def started(name, *more):
            sandbox = Sandbox(tmp_path / name)
            sandbox.write_yaml(first_line)
            sandbox.write_yaml(first_line, sandbox.root / 'other.yaml')
            run = sandbox.run(sandbox.launcher, *more, *flags, until=services_are_up)
            assert run.returncode is None, run.output
            return sandbox, run

        plain_box, plain = started('plain')
        own_box, own = started('own', '--no-docker')
        assert _what_each_service_was_given(own, own_box) == _what_each_service_was_given(plain, plain_box)
        assert set(own.services()) == set(SERVICES)
        for path in ('home/.config/mmr/trader.yaml', 'other.yaml'):
            assert (own_box.root / path).read_text() == (plain_box.root / path).read_text()
        assert own.banner('Trading mode:') == plain.banner('Trading mode:')
        assert own.banner('Config:').replace(str(own_box.root), '') == plain.banner('Config:').replace(str(plain_box.root), '')
