"""docker-compose.yml: one mode for the gateway and for MMR, and that mode is the one every
service in the container is launched with.

WHY THIS FILE EXISTS (wave-2 register: gap G111, component X01-D45)

    compose hands TRADING_MODE to two containers. The gateway logs in to the paper or the
    live IBKR session with it; MMR picks its port and account with it. Flipping either
    default to live passed every test: the two tests that read the file look at the
    healthcheck and the dashboard port.

WHAT IS HERE

    * The file, parsed: both services are given the identical expression, its default is
      paper, and the ports it maps are the ones trader/config.py and the entrypoint name.
    * The chain end to end, with nothing real started: the environment compose builds for
      the MMR container (this file's own lines, interpolated for a given .env) is handed to
      the REAL scripts/docker-entrypoint.sh, which execs the REAL start_services.sh, in the
      sandbox of tests/launch_mode_sandbox.py. What each service was launched with is read
      from the recorder that stood in for it. docker is never run.
    * The same chain on the file a container has: the shipped config_defaults/trader.yaml,
      installed by the entrypoint on a first start or already mounted with whatever its mode
      line (line 19) has come to hold - not the small file with the mode on its first line.
      And on that file once its operator has been at it: notes above the shipped lines, or
      the key moved to the end - the mode line anywhere but line 19.
"""
import re

import pytest
import yaml

from launch_mode_sandbox import (
    AVAILABLE, COMPOSE, LONG_LIVED, MODE_LINE_ELSEWHERE, Sandbox, container_services_are_up, lines_that_do_not_state_the_mode,
    mode_lines, mode_resolved_without_a_variable, shipped_template, where_the_mode_is_stated,
)
from trader.config import IB_GATEWAY_LIVE_PORT, IB_GATEWAY_PAPER_PORT, IB_LIVE_PORT, IB_PAPER_PORT


@pytest.fixture(scope='module')
def compose() -> dict:
    return yaml.safe_load(COMPOSE.read_text())


def interpolate(value: str, dotenv: dict) -> str:
    """compose's ${NAME:-default} / ${NAME} substitution, for the forms this file uses:
    the default applies when the variable is unset OR empty."""
    def substitute(match):
        name, default = match.group(1), match.group(2)
        return dotenv.get(name) or (default or '')
    return re.sub(r'\$\{(\w+)(?::-([^}]*))?\}', substitute, str(value))


def container_environment(compose: dict, service: str, dotenv: dict) -> dict:
    return {name: interpolate(value, dotenv) for name, value in compose['services'][service]['environment'].items()}


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The file
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestTheFile:
    def test_the_gateway_and_mmr_are_given_the_identical_mode_expression(self, compose):
        gateway = compose['services']['ib-gateway']['environment']['TRADING_MODE']
        mmr = compose['services']['mmr']['environment']['TRADING_MODE']
        assert gateway == mmr == '${TRADING_MODE:-paper}'

    @pytest.mark.parametrize('dotenv, mode', [
        ({}, 'paper'), ({'TRADING_MODE': ''}, 'paper'),
        ({'TRADING_MODE': 'paper'}, 'paper'), ({'TRADING_MODE': 'live'}, 'live'),
    ])
    def test_both_containers_resolve_the_same_mode_and_paper_when_none_is_named(self, compose, dotenv, mode):
        assert container_environment(compose, 'ib-gateway', dotenv)['TRADING_MODE'] == mode
        assert container_environment(compose, 'mmr', dotenv)['TRADING_MODE'] == mode

    def test_the_account_is_forwarded_and_empty_when_env_names_none(self, compose):
        assert compose['services']['mmr']['environment']['IB_ACCOUNT'] == '${IB_ACCOUNT:-}'
        assert container_environment(compose, 'mmr', {})['IB_ACCOUNT'] == ''
        assert container_environment(compose, 'mmr', {'IB_ACCOUNT': 'U777'})['IB_ACCOUNT'] == 'U777'

    def test_mmr_reaches_the_gateway_by_its_service_name_and_reads_the_mounted_config(self, compose):
        environment = compose['services']['mmr']['environment']
        assert environment['IB_SERVER_ADDRESS'] == 'ib-gateway' and 'ib-gateway' in compose['services']
        assert environment['TRADER_CONFIG'] == '/home/trader/.config/mmr/trader.yaml'
        assert '${HOME}/.config/mmr:/home/trader/.config/mmr' in compose['services']['mmr']['volumes']
        # the port is NOT given: the entrypoint derives it from the mode (tests/test_entrypoint_mode.py)
        assert 'IB_SERVER_PORT' not in environment

    def test_the_published_ports_pair_each_host_port_with_the_gateway_port_of_the_same_mode(self, compose):
        """Host 7497 must reach the PAPER listener and 7496 the LIVE one - the pairs
        trader/config.py names - or a host service in paper mode talks to the live session."""
        published = {}
        for mapping in compose['services']['ib-gateway']['ports']:
            address, host_port, container_port = mapping.split(':')
            assert address == '127.0.0.1', mapping                    # never on the LAN
            published[int(host_port)] = int(container_port)
        assert published[IB_PAPER_PORT] == IB_GATEWAY_PAPER_PORT == 4004
        assert published[IB_LIVE_PORT] == IB_GATEWAY_LIVE_PORT == 4003
        assert (IB_PAPER_PORT, IB_LIVE_PORT) == (7497, 7496)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# compose -> entrypoint -> start_services.sh -> the services
# ═════════════════════════════════════════════════════════════════════════════════════════════

def environment_in_the_sandbox(compose: dict, dotenv: dict, box: Sandbox) -> dict:
    """The environment compose builds for the MMR container, with the one path the image
    fixes re-rooted into the sandbox, like the entrypoint's own. It is never handed to a
    script as compose wrote it: on a machine that has /home/trader/.config/mmr/trader.yaml
    the real start_services.sh would edit that file."""
    environment = container_environment(compose, 'mmr', dotenv)
    environment['TRADER_CONFIG'] = environment['TRADER_CONFIG'].replace('/home/trader', str(box.home))
    assert environment['TRADER_CONFIG'] == str(box.trader_yaml)
    return environment


@pytest.mark.skipif(not AVAILABLE, reason='bash scripts')
class TestTheModeComposeNamesIsTheModeEveryServiceGets:
    @pytest.mark.parametrize('dotenv, mode, port', [
        pytest.param({}, 'paper', '4004', id='no TRADING_MODE in .env: paper'),
        pytest.param({'TRADING_MODE': 'paper', 'IB_ACCOUNT': 'DU777'}, 'paper', '4004', id='paper'),
        pytest.param({'TRADING_MODE': 'live', 'IB_ACCOUNT': 'U777'}, 'live', '4003', id='live'),
        pytest.param({'TRADING_MODE': 'Live'}, 'live', '4003', id='Live'),
    ])
    def test_end_to_end(self, tmp_path, compose, dotenv, mode, port):
        box = Sandbox(tmp_path)
        box.write_yaml('trading_mode: paper' if mode == 'live' else 'trading_mode: live')
        environment = environment_in_the_sandbox(compose, dotenv, box)

        run = box.run(box.entrypoint(start_services_stub=False), env=environment, until=container_services_are_up)

        assert run.returncode is None, run.output
        for module in LONG_LIVED:
            call = run.launches()[module]
            assert call['cmd'] == 'python3', module
            given = call['env']
            assert (given['TRADING_MODE'], given['IB_SERVER_PORT'], given['IB_SERVER_ADDRESS']) == \
                (mode, port, 'ib-gateway'), module
            assert given['IB_ACCOUNT'] == dotenv.get('IB_ACCOUNT', ''), module
            assert given['TRADER_CONFIG'] == str(box.trader_yaml), module
        # the file a later process would read says the same thing
        assert box.trader_yaml.read_text().splitlines()[0] == f'trading_mode: {mode}'
        assert set(run.probes()) == {('ib-gateway', port)}
        assert run.banner('Trading mode:') == mode and run.banner('IB port:') == port
        assert run.commands('docker') == [] and run.commands('docker.sh') == [] and run.commands('uv') == []

    def test_a_mode_that_is_neither_starts_no_service(self, tmp_path, compose):
        box = Sandbox(tmp_path)
        box.write_yaml('trading_mode: paper')
        environment = environment_in_the_sandbox(compose, {'TRADING_MODE': 'both'}, box)
        run = box.run(box.entrypoint(start_services_stub=False), env=environment, until=container_services_are_up)
        assert run.returncode == 64 and run.calls == []
        assert box.trader_yaml.read_text().splitlines()[0] == 'trading_mode: paper'

    # ── on the file a container has ──────────────────────────────────────────────────────────
    # The files above have the mode on their FIRST line. The one mounted into a container is the
    # shipped template - the entrypoint installs it when ~/.config/mmr has none - with the key on
    # line 19 and whatever the wizard or a hand left on it. A launcher that rewrites line 1 only,
    # or only a line it wrote itself, passes every case above and leaves the real file saying one
    # mode while the services run in the other.

    #: What an operator has put into the mounted file, so that it is not the shipped one:
    #: an entrypoint that replaced an existing file with the defaults would lose it.
    THE_OPERATORS_OWN = "\n# this deployment's own\nib_note: kept\n"

    @pytest.mark.parametrize('dotenv, before, mode, port', [
        pytest.param({'TRADING_MODE': 'live', 'IB_ACCOUNT': 'U777'}, None, 'live', '4003',
                     id='a first start, no file yet: the shipped template is installed, then live'),
        pytest.param({'TRADING_MODE': 'live', 'IB_ACCOUNT': 'U777'}, 'trading_mode: paper', 'live', '4003',
                     id='the template as shipped, a live container'),
        pytest.param({}, 'trading_mode: Live', 'paper', '4004', id='a file the wizard left Live in, a paper container'),
        pytest.param({'TRADING_MODE': 'Live'}, 'trading_mode: ~', 'live', '4003',
                     id='a file the wizard left a tilde in, a live container'),
    ])
    def test_end_to_end_on_the_shipped_template(self, tmp_path, compose, dotenv, before, mode, port):
        box = Sandbox(tmp_path)
        box.install_config_defaults()           # /home/trader/mmr/config_defaults, as in the image
        if before is None:
            was = shipped_template()            # what the entrypoint is about to install
        else:
            box.write_template(before, below=self.THE_OPERATORS_OWN)
            was = box.trader_yaml.read_text()
        environment = environment_in_the_sandbox(compose, dotenv, box)

        run = box.run(box.entrypoint(start_services_stub=False), env=environment, until=container_services_are_up)

        assert run.returncode is None, run.output
        for module in LONG_LIVED:
            given = run.launches()[module]['env']
            assert (given['TRADING_MODE'], given['IB_SERVER_PORT'], given['TRADER_CONFIG']) == \
                (mode, port, str(box.trader_yaml)), module
        # the file a later process would read: its mode line - wherever it is, whatever it said -
        # states the container's mode, a service resolves that mode from it, nothing else moved
        now = box.trader_yaml.read_text()
        assert mode_lines(box.trader_yaml) == [f'trading_mode: {mode}']
        assert mode_resolved_without_a_variable(box.trader_yaml, box.home) == mode
        assert lines_that_do_not_state_the_mode(now) == lines_that_do_not_state_the_mode(was)
        assert run.banner('Trading mode:') == mode and set(run.probes()) == {('ib-gateway', port)}

    # Every file above has its mode line on line 19, where the template has it. A mounted file
    # stops being that one when its operator writes a note above the shipped lines or moves the
    # key: a launcher that rewrites only the first nineteen lines in the container passed all of
    # the above.

    @pytest.mark.parametrize('dotenv, where, before, mode, port', [
        pytest.param({'TRADING_MODE': 'live', 'IB_ACCOUNT': 'U777'}, 'three lines above, one of them a comment that names the key',
                     'trading_mode: paper', 'live', '4003', id='notes above the shipped lines, a live container'),
        pytest.param({}, 'the key moved to the end of the file', 'trading_mode: live', 'paper', '4004',
                     id='the key moved to the end of the file, a paper container'),
    ])
    def test_end_to_end_on_a_mounted_file_whose_mode_line_is_not_where_the_template_has_it(
            self, tmp_path, compose, dotenv, where, before, mode, port):
        box = Sandbox(tmp_path)
        box.install_config_defaults()
        was = MODE_LINE_ELSEWHERE[where](before)
        [line] = where_the_mode_is_stated(was)
        assert line != where_the_mode_is_stated(shipped_template())[0]
        box.trader_yaml.write_text(was)
        environment = environment_in_the_sandbox(compose, dotenv, box)

        run = box.run(box.entrypoint(start_services_stub=False), env=environment, until=container_services_are_up)

        assert run.returncode is None, run.output
        for module in LONG_LIVED:
            given = run.launches()[module]['env']
            assert (given['TRADING_MODE'], given['IB_SERVER_PORT'], given['TRADER_CONFIG']) == \
                (mode, port, str(box.trader_yaml)), module
        now = box.trader_yaml.read_text()
        assert mode_lines(box.trader_yaml) == [f'trading_mode: {mode}']
        assert mode_resolved_without_a_variable(box.trader_yaml, box.home) == mode
        assert lines_that_do_not_state_the_mode(now) == lines_that_do_not_state_the_mode(was)
        assert run.banner('Trading mode:') == mode and set(run.probes()) == {('ib-gateway', port)}
