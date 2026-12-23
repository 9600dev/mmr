"""Who may place an order = who can reach the socket. Pin who can.

No RPC port carries authentication. ``trader_service`` :42001 takes
``place_order_simple`` from any peer that connects; :42005 arms strategies;
:42006 carries strategy signals. What keeps that off the LAN is three
configuration facts, and nothing tested any of them (gap register G01,
S13-D08):

* every service binds loopback unless told otherwise (``config_defaults/trader.yaml``,
  the entrypoint's exported defaults, the defaults in the code);
* inside the container the services DO bind every interface - compose has to,
  for the host CLI to reach them - and compose publishes each of those ports
  on the host's loopback only;
* the one port published on every host interface is 7425, the read-only
  pycron status page, by the operator's choice.

Changing ``"127.0.0.1:42001:42001"`` to ``"42001:42001"`` puts unauthenticated
order placement on the network. It is a one-line edit in a YAML file and it
passed every test.
"""

import ast
import ipaddress
import pathlib
import re

from typing import Dict, List, Optional, Tuple

import pytest
import yaml


REPO = pathlib.Path(__file__).resolve().parent.parent
COMPOSE = REPO / 'docker-compose.yml'
TRADER_YAML = REPO / 'config_defaults' / 'trader.yaml'
ENTRYPOINT = REPO / 'scripts' / 'docker-entrypoint.sh'

# The only publication that is not loopback, and why it may be.
PUBLISHED_TO_THE_NETWORK = {('mmr', 7425)}      # pycron job-status page: read-only GET, no mutating endpoint

# What must be reachable from the host, and only from the host.
ORDER_PATH_PORTS = {
    42001: 'trader_service RPC (orders, cancels, risk limits)',
    42002: 'ticker PubSub',
    42003: 'data_service RPC',
    42005: 'strategy_service RPC (enable / disable / close)',
    42006: 'strategy MessageBus (signals)',
    42007: 'trigger_service RPC (what an LLM is told, and trades on)',
    7424: 'web dashboard (approve / reject)',
}


def _is_loopback(host: Optional[str]) -> bool:
    if host is None:
        return False
    host = host.strip().strip('[]')
    if host == 'localhost':
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def _address_host(address: str) -> str:
    """'tcp://127.0.0.1' -> '127.0.0.1'."""
    return re.sub(r'^[a-z]+://', '', str(address).strip())


class Publication:
    """One ``ports:`` entry of a compose service: (host interface, host port, container port)."""

    def __init__(self, service: str, entry):
        self.service = service
        self.entry = entry
        if isinstance(entry, dict):               # the long syntax
            self.host_ip = entry.get('host_ip')
            self.host_port = entry.get('published')
            self.container_port = entry.get('target')
        else:
            text = str(entry).split('/')[0]
            assert '$' not in text, f'{service}: a port taken from the environment cannot be judged: {entry!r}'
            match = re.fullmatch(r'(?:(?P<ip>\[[0-9a-fA-F:]+\]|[0-9.]+|localhost):)?'
                                 r'(?:(?P<host>[0-9-]+):)?(?P<container>[0-9-]+)', text)
            assert match, f'{service}: cannot read the port mapping {entry!r}'
            self.host_ip = match['ip']
            self.host_port = match['host'] or match['container']
            self.container_port = match['container']
        self.host_port = int(str(self.host_port).split('-')[0]) if self.host_port is not None else None
        self.container_port = int(str(self.container_port).split('-')[0])

    @property
    def loopback_only(self) -> bool:
        return _is_loopback(self.host_ip)

    def __repr__(self) -> str:
        return f'{self.service}: {self.entry!r}'


def _compose() -> dict:
    return yaml.safe_load(COMPOSE.read_text())


def _publications() -> List[Publication]:
    return [Publication(name, entry)
            for name, service in _compose()['services'].items()
            for entry in service.get('ports') or []]


# ----------------------------------------------------------------------------- compose

def test_every_published_port_is_on_the_hosts_loopback_except_the_status_page():
    """The whole rule in one assertion: the set of network-visible publications is pinned."""
    exposed = {(item.service, item.host_port) for item in _publications() if not item.loopback_only}
    assert exposed == PUBLISHED_TO_THE_NETWORK, (
        f'published beyond loopback: {sorted(exposed - PUBLISHED_TO_THE_NETWORK)}. The RPC ports '
        f'have no authentication - a peer that reaches 42001 can place orders. Publish on '
        f'"127.0.0.1:<port>:<port>".')


@pytest.mark.parametrize('port', sorted(ORDER_PATH_PORTS))
def test_an_order_path_port_is_published_and_only_on_loopback(port):
    """Each one, by name: published (the host CLI needs it) and never on another interface."""
    found = [item for item in _publications() if item.service == 'mmr' and item.container_port == port]
    assert found, f'{port} ({ORDER_PATH_PORTS[port]}) is not published at all: the test would be vacuous'
    assert all(item.loopback_only and item.host_ip == '127.0.0.1' for item in found), found


def test_the_gateways_api_and_vnc_are_loopback_only():
    """The broker's own API port accepts orders from whoever connects, too."""
    gateway = [item for item in _publications() if item.service == 'ib-gateway']
    assert {item.container_port for item in gateway} == {4003, 4004, 5900}
    assert all(item.loopback_only for item in gateway), gateway


def test_no_service_uses_the_hosts_network_or_exposes_a_port_another_way():
    """``network_mode: host`` publishes every listening port and has no ``ports:`` entry to read."""
    for name, service in _compose()['services'].items():
        assert service.get('network_mode') in (None, 'bridge'), (name, service.get('network_mode'))
        assert not service.get('expose'), name
    assert set(_compose()['services']) == {'ib-gateway', 'mmr'}, 'a new service: judge its ports'


def test_the_port_reader_reads_every_spelling():
    """Guard the guard: the parser must not call a network publication loopback."""
    spellings = {
        '127.0.0.1:42001:42001': (True, 42001, 42001),
        '42001:42001': (False, 42001, 42001),
        '0.0.0.0:42001:42001': (False, 42001, 42001),
        '192.168.1.10:42001:42001': (False, 42001, 42001),
        '42001': (False, 42001, 42001),
        '[::1]:42001:42001': (True, 42001, 42001),
        '[::]:42001:42001': (False, 42001, 42001),
        '127.0.0.1:7496:4003/tcp': (True, 7496, 4003),
        '127.0.0.2:42001:42001': (True, 42001, 42001),
    }
    for entry, (loopback, host_port, container_port) in spellings.items():
        item = Publication('x', entry)
        assert (item.loopback_only, item.host_port, item.container_port) == (loopback, host_port, container_port), entry
    assert Publication('x', {'target': 42001, 'published': 42001}).loopback_only is False
    assert Publication('x', {'target': 42001, 'published': 42001, 'host_ip': '0.0.0.0'}).loopback_only is False
    assert Publication('x', {'target': 42001, 'published': 42001, 'host_ip': '127.0.0.1'}).loopback_only is True


# ----------------------------------------------------------------------------- the bind addresses

def _zmq_settings() -> Tuple[Dict[str, str], Dict[str, int]]:
    config = yaml.safe_load(TRADER_YAML.read_text())
    addresses = {key: value for key, value in config.items() if re.fullmatch(r'zmq_\w+_address', key)}
    ports = {key: value for key, value in config.items() if re.fullmatch(r'zmq_\w+_port', key)}
    return addresses, ports


def test_every_zmq_address_default_in_the_config_template_is_loopback():
    addresses, ports = _zmq_settings()
    assert sorted(addresses) == [
        'zmq_data_rpc_server_address', 'zmq_messagebus_server_address', 'zmq_pubsub_server_address',
        'zmq_rpc_server_address', 'zmq_strategy_rpc_server_address']
    exposed = {key: value for key, value in addresses.items() if not _is_loopback(_address_host(value))}
    assert exposed == {}, f'services would bind beyond loopback by default: {exposed}'


def test_the_template_ports_are_the_ports_compose_guards():
    """The two files talk about the same sockets."""
    _, ports = _zmq_settings()
    assert set(ports.values()) == {42001, 42002, 42003, 42005, 42006, 42007}
    assert set(ports.values()) <= set(ORDER_PATH_PORTS)


def _entrypoint_defaults() -> Dict[str, str]:
    return dict(re.findall(r'export (ZMQ_\w+_ADDRESS)="\$\{\1:-([^}]*)\}"', ENTRYPOINT.read_text()))


def test_every_zmq_address_default_exported_by_the_entrypoint_is_loopback():
    defaults = _entrypoint_defaults()
    assert sorted(defaults) == [
        'ZMQ_DATA_RPC_SERVER_ADDRESS', 'ZMQ_MESSAGEBUS_SERVER_ADDRESS', 'ZMQ_PUBSUB_SERVER_ADDRESS',
        'ZMQ_RPC_SERVER_ADDRESS', 'ZMQ_STRATEGY_RPC_SERVER_ADDRESS']
    exposed = {name: value for name, value in defaults.items() if not _is_loopback(_address_host(value))}
    assert exposed == {}, f'the entrypoint would export a bind address beyond loopback: {exposed}'
    # every ZMQ address the entrypoint exports has such a default: none is passed through bare
    exported = set(re.findall(r'export (ZMQ_\w+_ADDRESS)=', ENTRYPOINT.read_text()))
    assert exported == set(defaults)


def test_the_entrypoint_and_the_template_name_the_same_settings():
    addresses, _ = _zmq_settings()
    assert {name.lower() for name in _entrypoint_defaults()} == set(addresses)


def test_where_compose_binds_every_interface_it_publishes_on_loopback():
    """Inside the container the services bind 0.0.0.0, deliberately. That is safe ONLY
    because each of those ports is published on the host's loopback - so the two facts
    are checked together, setting by setting."""
    environment = _compose()['services']['mmr']['environment']
    addresses, ports = _zmq_settings()
    wide = {name: value for name, value in environment.items()
            if re.fullmatch(r'ZMQ_\w+_ADDRESS', name) and not _is_loopback(_address_host(value))}
    assert wide, 'compose no longer binds the services beyond loopback: this check has nothing to check'
    published = {item.container_port: item for item in _publications() if item.service == 'mmr'}
    for name in wide:
        port = ports[name.lower().replace('_address', '_port')]
        assert port in published and published[port].loopback_only, (
            f'{name} binds every interface in the container and port {port} is not published '
            f'loopback-only: {published.get(port)}')
    assert {name.lower() for name in wide} <= set(addresses)


# ----------------------------------------------------------------------------- the code's own defaults

def _address_defaults() -> Dict[str, str]:
    """Every string default of a parameter named like a ZMQ bind / connect address, in trader/."""
    found = {}
    for path in sorted((REPO / 'trader').rglob('*.py')):
        for node in ast.walk(ast.parse(path.read_text())):
            if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            positional = node.args.posonlyargs + node.args.args
            pairs = list(zip(positional[len(positional) - len(node.args.defaults):], node.args.defaults))
            pairs += [(arg, default) for arg, default in zip(node.args.kwonlyargs, node.args.kw_defaults)
                      if default is not None]
            for arg, default in pairs:
                if (re.fullmatch(r'zmq_\w*address', arg.arg) and isinstance(default, ast.Constant)
                        and isinstance(default.value, str)):
                    found[f'{path.relative_to(REPO)}:{node.name}({arg.arg})'] = default.value
    return found


def test_every_zmq_address_default_in_the_code_is_loopback():
    defaults = _address_defaults()
    assert len(defaults) >= 3, f'the scan found {sorted(defaults)}: RPCServer, RPCClient and DataService have one each'
    exposed = {where: value for where, value in defaults.items() if not _is_loopback(_address_host(value))}
    assert exposed == {}, f'a service constructed without configuration would bind beyond loopback: {exposed}'


def test_an_rpc_server_built_with_no_address_binds_loopback():
    """The default as the object uses it, not as the source spells it."""
    from trader.messaging.clientserver import RPCServer
    server = RPCServer(instance=object(), zmq_rpc_server_port=1)
    try:
        assert server.address == 'tcp://127.0.0.1:1'
    finally:
        server.ctx.term()
