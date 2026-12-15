"""``ib_market_data_type``: the market-data type the connection is set to at connect.

``Trader.setup_subscriptions`` sets IBKR's market-data type at every connect
and reconnect. It was the literal 3 ("live, or delayed where the account has
no live subscription"); owner decision 33 (2026-12-13) makes it a named
setting: "connect-time type a named setting". It governs the requests made
after it that state no type of their own (``tests/test_market_data_type_calls.py``
pins which those are).

What is held here:

* 3 when nothing states it - what was always sent;
* 1, 2, 3 or 4 from trader.yaml or ``IB_MARKET_DATA_TYPE`` is what is sent at
  the connect and at every reconnect;
* anything else does NOT stop the service from starting (a refusal to start
  takes the service's exits with it): the connection is set to 3 and the
  value is one more configuration finding of decision 15 - one ERROR naming
  the key and the value, every OPENING refused with the fixed sentence until
  the service is restarted on a usable value, an exit never asked.

The Container, the constructor, the reconnect loop, ``IBAIORx`` and ib_async
are the real ones (the wire is ``tests/snapshot_path_harness.py``).
"""
import asyncio
import logging
import math
from pathlib import Path

import pytest
import yaml
from ib_async import IB

from snapshot_path_harness import Wire
from trader.container import Container, ContainerResolutionError
from trader.listeners.ibreactive import IBAIORx
from trader.trading.config_findings import (
    FILING_WORDS, KNOWN_TOP_LEVEL_KEYS, MARKET_DATA_TYPE, NOT_A_MARKET_DATA_TYPE, Finding, refusal_text,
)
from trader.trading.trading_runtime import Trader

TEMPLATE = Path(__file__).resolve().parents[1] / 'config_defaults' / 'trader.yaml'
ACCOUNT = 'DU_FAKE'
THE_FINDING = Finding(NOT_A_MARKET_DATA_TYPE, MARKET_DATA_TYPE)
START = 'trader.yaml is not understood ('
END = '); new exposure is disabled until trader_service is restarted on a corrected file'
PHRASE = "'ib_market_data_type' is not 1, 2, 3 or 4"
# What can be handed to the constructor under the key that is no market-data type.
NO_TYPE = [0, 5, -1, '3x', '3', True, False, None, 3.0, 1.5, math.nan, [3]]


def _trader(tmp_path, **settings) -> Trader:
    """A Trader built by its own ``__init__`` (which opens no storage)."""
    return Trader(
        ib_server_address='127.0.0.1', ib_server_port=1, trading_runtime_ib_client_id=7,
        ib_account=ACCOUNT, duckdb_path=str(tmp_path / 'mmr.duckdb'), universe_library='Universes',
        zmq_pubsub_server_address='tcp://127.0.0.1', zmq_pubsub_server_port=1,
        zmq_rpc_server_address='tcp://127.0.0.1', zmq_rpc_server_port=1,
        zmq_strategy_rpc_server_address='tcp://127.0.0.1', zmq_strategy_rpc_server_port=1,
        zmq_messagebus_server_address='tcp://127.0.0.1', zmq_messagebus_server_port=1,
        paper_trading=True, **settings)


def _understood_errors(caplog) -> list:
    return [record.getMessage() for record in caplog.records
            if record.levelno == logging.ERROR and record.getMessage().startswith('trader.yaml is not understood')]


# --------------------------------------------------------------------------- the value the Trader holds
class TestTheValue:
    def test_it_is_three_when_nothing_states_it(self, tmp_path):
        trader = _trader(tmp_path)
        assert trader.market_data == 3 and trader._config_findings == ()
        assert trader.opening_config_error() is None

    @pytest.mark.parametrize('stated', [1, 2, 3, 4])
    def test_each_of_the_four_types_is_held_as_stated(self, tmp_path, stated):
        trader = _trader(tmp_path, ib_market_data_type=stated)
        assert trader.market_data == stated and type(trader.market_data) is int
        assert trader._config_findings == () and trader.opening_config_error() is None

    @pytest.mark.parametrize('stated', NO_TYPE, ids=[repr(value) for value in NO_TYPE])
    def test_anything_else_starts_a_trader_on_three_with_the_finding_named(self, tmp_path, caplog, stated):
        """Decision 15's rule, not a refusal to construct the Trader."""
        with caplog.at_level(logging.ERROR):
            trader = _trader(tmp_path, ib_market_data_type=stated)              # it STARTS
        assert trader.market_data == 3, 'the connection is set to the default'
        assert trader._config_findings == (THE_FINDING,)
        # ... one ERROR, naming the key and the value
        said = _understood_errors(caplog)
        assert len(said) == 1 and '(1 finding(s))' in said[0] and PHRASE in said[0]
        assert f'[ib_market_data_type is not usable ({stated!r}); the connection is set to 3]' in said[0]
        # ... every opening is refused by the shared opening policy, with the fixed sentence
        sentence = trader.opening_config_error()
        assert sentence == f'{START}1 finding(s): {PHRASE}{END}'
        refused = asyncio.run(trader.margin_checks(None, None))
        assert (refused.approved, refused.reason) == (False, sentence)
        # ... and status() says it
        assert trader._config_findings[0].sentence == PHRASE

    def test_the_sentence_an_opening_is_told_is_fixed_and_carries_no_filing_word(self):
        assert THE_FINDING.sentence == PHRASE
        assert refusal_text((THE_FINDING,)) == f'{START}1 finding(s): {PHRASE}{END}'
        assert not [word for word in FILING_WORDS if word in PHRASE.lower()]


# --------------------------------------------------------------------------- through the real Container
@pytest.fixture(autouse=True)
def _no_variable_decides_an_answer(monkeypatch):
    for name in ('TRADER_CONFIG', 'TRADING_MODE', 'REQUIRE_PROPOSAL_APPROVAL', 'APPROVER_REQUIRED_ABOVE_USD',
                 'CONFIG_FINDINGS', 'MMR_APPROVER_KEY', 'PROPOSAL_TTL_HOURS', 'IB_ACCOUNT', 'PAPER_TRADING',
                 'OPENING_QUOTE_MAX_AGE_S', 'IB_MARKET_DATA_TYPE'):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def site(tmp_path):
    """Write the shipped template, re-rooted into the scratch directory, with ``changes``."""
    def write(changes=None, text=''):
        document = yaml.safe_load(TEMPLATE.read_text())
        document.update(
            trading_mode='paper', ib_paper_account='DU111', ib_live_account='U999', root_directory=str(tmp_path),
            config_file=str(tmp_path / 'trader.yaml'), logfile=str(tmp_path / 'trader.log'),
            duckdb_path=str(tmp_path / 'mmr.duckdb'), history_duckdb_path=str(tmp_path / 'history.duckdb'))
        document.update(changes or {})
        path = tmp_path / 'trader.yaml'
        path.write_text(yaml.safe_dump(document) + text)
        return path
    return write


def start(path) -> Trader:
    return Container(str(path)).resolve(Trader, simulation=False)


class TestTheSetting:
    def test_the_key_is_one_a_trader_yaml_may_state(self):
        assert MARKET_DATA_TYPE in KNOWN_TOP_LEVEL_KEYS

    def test_it_is_three_when_neither_the_file_nor_the_environment_states_it(self, site):
        assert MARKET_DATA_TYPE not in yaml.safe_load(TEMPLATE.read_text()), 'the fixture: the template does not state it'
        trader = start(site())
        assert trader.market_data == 3 and trader._config_findings == ()

    def test_the_key_stated_with_no_value_is_not_stated(self, site):
        trader = start(site(text=f'{MARKET_DATA_TYPE}:\n'))
        assert trader.market_data == 3 and trader._config_findings == ()

    @pytest.mark.parametrize('written', [1, 2, 3, 4])
    def test_a_type_in_the_file_is_the_type_held(self, site, written):
        container = Container(str(site({MARKET_DATA_TYPE: written})))
        assert container.findings == (), 'the key is one the file may state'
        trader = container.resolve(Trader, simulation=False)
        assert trader.market_data == written and trader._config_findings == ()

    def test_one_from_the_environment_is_live_only_and_wins_over_the_file(self, site, monkeypatch):
        monkeypatch.setenv('IB_MARKET_DATA_TYPE', '1')
        trader = start(site({MARKET_DATA_TYPE: 4}))
        assert trader.market_data == 1 and trader._config_findings == ()

    @pytest.mark.parametrize('written', ['0', '5', '3x', 'true', "'3'", '3.0', '[3]'])
    def test_a_file_that_states_no_type_starts_a_service_on_three_that_sends_no_opening(self, site, caplog, written):
        with caplog.at_level(logging.ERROR):
            trader = start(site(text=f'{MARKET_DATA_TYPE}: {written}\n'))       # it STARTS
        assert trader.market_data == 3 and trader._config_findings == (THE_FINDING,)
        assert len(_understood_errors(caplog)) == 1
        assert asyncio.run(trader.margin_checks(None, None)).approved is False

    @pytest.mark.parametrize('raw', ['0', '5', '-1'])
    def test_a_whole_number_from_the_environment_that_is_no_type_is_a_finding_on_what_the_trader_holds(
            self, site, monkeypatch, raw):
        monkeypatch.setenv('IB_MARKET_DATA_TYPE', raw)
        container = Container(str(site()))
        assert container.findings == ()                                 # the FILE is understood
        trader = container.resolve(Trader, simulation=False)
        assert trader.market_data == 3 and trader._config_findings == (THE_FINDING,)

    def test_text_from_the_environment_is_refused_by_the_container_as_every_typed_variable_is(self, site, monkeypatch):
        """Pinned as it stands, not as it should be: ``Container._coerce_env_value`` raises for
        a variable that is no whole number BEFORE the Trader is handed anything, for this key
        as for ``OPENING_QUOTE_MAX_AGE_S`` and ``GATEWAY_LOST_AFTER_S``. The same text in the
        FILE starts the service (the table above)."""
        monkeypatch.setenv('IB_MARKET_DATA_TYPE', '3x')
        with pytest.raises(ContainerResolutionError, match="IB_MARKET_DATA_TYPE='3x'"):
            start(site())

    def test_the_finding_stands_beside_the_others_in_one_error(self, site, caplog):
        with caplog.at_level(logging.ERROR):
            trader = start(site({'require_proposal_aproval': True, MARKET_DATA_TYPE: 0, 'opening_quote_max_age_s': 0}))
        assert [finding.kind for finding in trader._config_findings] == [
            'unread-key', 'quote-age-not-a-bound', NOT_A_MARKET_DATA_TYPE]
        said = _understood_errors(caplog)
        assert len(said) == 1 and '(3 finding(s))' in said[0] and PHRASE in said[0]


# --------------------------------------------------------------------------- what is sent at connect
async def _until(condition, what: str, seconds: float = 20.0) -> None:
    deadline = asyncio.get_running_loop().time() + seconds
    while not condition():
        assert asyncio.get_running_loop().time() < deadline, f'never happened: {what}'
        await asyncio.sleep(0.02)


@pytest.mark.parametrize('stated, sent', [(None, 3), (1, 1), (2, 2), (4, 4), (0, 3), ('3x', 3)],
                         ids=['unset', '1', '2', '4', '0 (no type)', "'3x' (no type)"])
@pytest.mark.asyncio
async def test_the_setting_is_the_type_sent_at_the_connect_and_at_every_reconnect(tmp_path, monkeypatch, stated, sent):
    """Through the real set-up and the real reconnect loop: the first
    market-data message of each connection is the configured type - 3 for a
    value that is no type - and it is the only one the set-up writes."""
    trader = _trader(tmp_path) if stated is None else _trader(tmp_path, ib_market_data_type=stated)

    class Publisher:
        def put(self, item):
            pass

    trader.zmq_pubsub_server = Publisher()
    trader._startup_reconciled = True            # no delayed broker reconcile: not on this path
    wire = Wire(account=ACCOUNT, rx=IBAIORx('127.0.0.1', 1, 7, ib_account=ACCOUNT), answer_account_requests=True)
    trader.client = wire.rx
    wire.ib.connectedEvent += trader.connected_event            # trading_runtime.py, Trader.connect()
    wire.ib.disconnectedEvent += trader.disconnected_event

    async def connect_async(new_ib, *args, **kwargs):
        wire.attach()
        new_ib.connectedEvent.emit()
        return new_ib

    monkeypatch.setattr(IB, 'connectAsync', connect_async)
    try:
        first = wire.ib
        wire.ib.connectedEvent.emit()
        await _until(lambda: bool(trader.disposables) and not trader._in_connected_event, 'the first set-up')
        first.client._onSocketDisconnected('Peer closed connection.')
        await _until(lambda: len(wire.connections) == 2 and not getattr(trader, '_reconnecting', True)
                     and not trader._in_connected_event, 'the reconnect')
        types = [[message[1] for message in wire.sent(frames=frames) if message[0] == 'type']
                 for frames in wire.connections]
        assert types == [[sent], [sent]]
    finally:
        for disposable in trader.disposables:
            disposable.dispose()
        trader.order_tracker.close(timeout=1)
