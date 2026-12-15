"""A restarted trader_service is noticed by the strategy side's 30 s reconcile -
in the SAME cycle, and for every instrument.

Market-data subscriptions live only in the trader process's memory. When it
restarts, the RPC socket reconnects by itself, every call keeps working, and
only the ticks stop: on 2026-07-27 every strategy was blind for thirty minutes
with both services reporting healthy. The repair is a boot id in the trader's
status; strategy_service reads it at the top of each reconcile and, when it
has changed, forgets what the old process was publishing so that the same
cycle asks the new one again.

The detector (``_note_trader_boot``) has six tests - each of which calls it
by hand. That the RECONCILE calls it, first, was pinned by nothing: with the
call deleted, moved after the subscribe loop, or made only for an empty
roster, every test passed. Here the real ``_reconcile_sync`` runs against a
real trader process (``tests/reconnect_harness.py``): ``get_status`` and
``publish_contract`` are the RPC methods themselves, and what is asserted is
what each trader process's gateway was asked to stream.
"""
import tempfile
from pathlib import Path
from types import SimpleNamespace

import pytest
from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st
from ib_async import Contract
from ib_async.contract import ContractDetails

from reconnect_harness import LinkWorld, stock
from trader.data.data_access import SecurityDefinition
from trader.messaging.trader_service_api import TraderServiceApi
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading import trading_runtime

AAPL = stock(265598, 'AAPL')
BHP = stock(4036818, 'BHP', exchange='ASX', currency='AUD')
NVDA = stock(4815747, 'NVDA')
WDS = stock(563256563, 'WDS', exchange='ASX', currency='AUD')
CATALOGUE = {contract.conId: contract for contract in (AAPL, BHP, NVDA, WDS)}
# The same ticker listed in New York: another instrument, another conId.
WDS_NEW_YORK = stock(571234567, 'WDS', exchange='NYSE', currency='USD')
# Two instruments, made up to be the hard case, that differ in NOTHING but the
# conId: TWN twice, both routed SMART, both in EUR.
TWIN_A = stock(12_442_771, 'TWN', exchange='SMART', currency='EUR')
TWIN_B = stock(29_612_193, 'TWN', exchange='SMART', currency='EUR')
# Each of them is an instrument the resolver knows by its own conId. (Until
# these were here no roster below held two instruments that share a ticker:
# the New York listing was only ever a second ROW for Sydney's conId.)
CATALOGUE.update({contract.conId: contract for contract in (WDS_NEW_YORK, TWIN_A, TWIN_B)})


class _TraderProcess:
    """One trader_service process: a real trader on its own gateway, with its
    own boot id, answering the RPC methods the strategy side calls."""

    def __init__(self, directory: Path, monkeypatch, boot_id: str) -> None:
        directory.mkdir(parents=True, exist_ok=True)
        monkeypatch.setattr(trading_runtime, '_BOOT_ID', boot_id)
        self.world = LinkWorld(directory, monkeypatch)
        self.world.start()
        self.api = TraderServiceApi(self.world.trader)

    def streams(self):
        return self.world.gateway.session.streams()

    def stream_requests(self):
        return [detail['conId'] for detail in self.world.gateway.session.asked('mktData')]

    def stop(self) -> None:
        self.world.close()


class _RpcPort:
    """Stands for the RPC socket: every call reaches whichever trader process
    is answering on the port NOW, and a call can be lost on the way."""

    def __init__(self) -> None:
        self.process: _TraderProcess | None = None
        self.status_unreadable = False
        self.lose_publish_of: set[int] = set()
        self.publish_calls: list[int] = []
        # conId -> the rows the resolver answers that question with, in order,
        # when they are not simply the catalogue's one row for it.
        self.resolver_rows: dict[int, list[Contract]] = {}

    def rpc(self, return_type=None, timeout=None):
        return self

    def get_status(self) -> dict:
        if self.status_unreadable:
            raise TimeoutError('get_status: no reply')
        return self.process.api.get_status()

    def publish_contract(self, contract: Contract, delayed: bool = False) -> bool:
        self.publish_calls.append(contract.conId)
        if contract.conId in self.lose_publish_of:
            self.lose_publish_of.discard(contract.conId)
            raise TimeoutError(f'publish_contract({contract.conId}): no reply')
        return self.process.api.publish_contract(contract, delayed)

    def resolve_symbol(self, conId):
        if conId in self.resolver_rows:
            contracts = self.resolver_rows[conId]
        else:
            contracts = [CATALOGUE[conId]] if conId in CATALOGUE else []
        return [SecurityDefinition.from_contract_details(ContractDetails(contract=contract)) for contract in contracts]

    def resolve_contract(self, contract: Contract):
        """IB's own definition of a conId, asked when the catalogue holds no row of a holding's
        conId (fix unit D97, owner decision 46). IB knows none of these instruments."""
        return []


def _runtime(directory: Path, port: _RpcPort) -> StrategyRuntime:
    """A StrategyRuntime with the wiring its reconcile reads (the one
    tests/test_strategy_runtime_reconcile.py builds): no ZMQ, no storage."""
    config = directory / 'strategy_runtime.yaml'
    config.write_text('strategies: []\n')
    runtime = StrategyRuntime.__new__(StrategyRuntime)
    runtime.strategies_directory = str(directory)
    runtime.strategy_config_file = str(config)
    runtime._config_mtime = config.stat().st_mtime        # the file has been loaded: nothing to reload
    runtime.strategy_implementations = []
    runtime.strategies = {}
    runtime.streams = {}
    runtime.storage = None
    runtime.universe_accessor = None
    runtime.paper_trading = True
    runtime._published_conids = set()
    runtime._trader_boot_id = None
    runtime.trader_client = port
    return runtime


def _strategy(name: str, *contracts: Contract):
    """A loaded strategy as the reconcile reads it."""
    return SimpleNamespace(name=name, conids=[c.conId for c in contracts], universe=None, _source_path=None)


@pytest.fixture
def stack(tmp_path, monkeypatch):
    """A strategy runtime, an RPC port, and a way to (re)start the trader."""
    port = _RpcPort()
    runtime = _runtime(tmp_path, port)
    processes = []

    def start_trader(boot_id: str) -> _TraderProcess:
        if port.process is not None:
            port.process.stop()                         # the old process is gone, and its subscriptions with it
        process = _TraderProcess(tmp_path / boot_id, monkeypatch, boot_id)
        processes.append(process)
        port.process = process
        return process

    yield SimpleNamespace(runtime=runtime, port=port, start_trader=start_trader)
    for process in processes:
        process.stop()


# ------------------------------------------------------------------------- the restart is noticed

def test_one_reconcile_after_a_trader_restart_asks_the_new_process_for_every_instrument(stack):
    runtime = stack.runtime
    runtime.strategy_implementations = [_strategy('orb', AAPL, BHP), _strategy('vwap', BHP, NVDA)]
    first = stack.start_trader('boot-A')

    runtime._reconcile_sync()
    assert first.streams() == {AAPL.conId: 1, BHP.conId: 1, NVDA.conId: 1}
    runtime._reconcile_sync()                           # steady state: nothing is asked for twice
    runtime._reconcile_sync()
    assert first.stream_requests() == [AAPL.conId, BHP.conId, NVDA.conId]

    second = stack.start_trader('boot-B')               # trader_service restarts; strategy_service does not
    assert second.streams() == {}

    runtime._reconcile_sync()                           # ONE cycle

    assert second.streams() == {AAPL.conId: 1, BHP.conId: 1, NVDA.conId: 1}, (
        'the cycle that saw the new boot id did not re-establish the feed')
    assert second.stream_requests() == [AAPL.conId, BHP.conId, NVDA.conId]
    runtime._reconcile_sync()
    assert second.stream_requests() == [AAPL.conId, BHP.conId, NVDA.conId]
    # what is OURS survives: which strategies want which instrument
    assert {conid: [s.name for s in subscribers] for conid, subscribers in runtime.strategies.items()} == {
        AAPL.conId: ['orb'], BHP.conId: ['orb', 'vwap'], NVDA.conId: ['vwap']}


def test_both_listings_of_one_ticker_are_asked_for_and_asked_for_again_after_a_trader_restart(stack):
    """Two listings of one ticker are two instruments on this side of the RPC
    socket as well. One strategy trades Woodside in Sydney, another trades it
    in New York; one trades one TWN while a holding of the other TWN - which
    differs from it in nothing but the conId - is waiting for its time exit.
    Each has its own feed after one reconcile, each is asked for once,
    and each is asked for again from a restarted trader. "This ticker is
    already published" would leave one of every pair dark, and for the
    holding that is its exit."""
    runtime = stack.runtime
    runtime.strategy_implementations = [_strategy('sydney', WDS, TWIN_A), _strategy('new_york', WDS_NEW_YORK, AAPL)]
    runtime._managed_contexts = {('retired_strategy', TWIN_B.conId): SimpleNamespace(name='retired_strategy')}
    asked_in_order = [WDS.conId, TWIN_A.conId, WDS_NEW_YORK.conId, AAPL.conId, TWIN_B.conId]
    first = stack.start_trader('boot-A')

    runtime._reconcile_sync()
    assert first.streams() == {con_id: 1 for con_id in asked_in_order}, 'a listing was taken for one already published'
    runtime._reconcile_sync()                           # steady state: nothing is asked for twice
    assert first.stream_requests() == asked_in_order and stack.port.publish_calls == asked_in_order

    second = stack.start_trader('boot-B')
    runtime._reconcile_sync()                           # ONE cycle

    assert second.streams() == {con_id: 1 for con_id in asked_in_order}
    assert second.stream_requests() == asked_in_order
    # which strategy wants which instrument is kept by instrument, not by ticker
    assert {conid: [s.name for s in subscribers] for conid, subscribers in runtime.strategies.items()} == {
        WDS.conId: ['sydney'], TWIN_A.conId: ['sydney'], WDS_NEW_YORK.conId: ['new_york'], AAPL.conId: ['new_york']}


def test_two_restarts_in_a_row_are_each_noticed(stack):
    runtime = stack.runtime
    runtime.strategy_implementations = [_strategy('orb', AAPL, WDS)]
    stack.start_trader('boot-A')
    runtime._reconcile_sync()
    for boot_id in ('boot-B', 'boot-C'):
        process = stack.start_trader(boot_id)
        runtime._reconcile_sync()
        assert process.streams() == {AAPL.conId: 1, WDS.conId: 1}


def test_a_status_that_cannot_be_read_is_not_a_restart(stack):
    """Re-publishing everything on a transient RPC failure would hammer the
    trader on exactly the cycles it is least able to serve."""
    runtime = stack.runtime
    runtime.strategy_implementations = [_strategy('orb', AAPL, BHP)]
    process = stack.start_trader('boot-A')
    runtime._reconcile_sync()
    stack.port.status_unreadable = True
    runtime._reconcile_sync()
    stack.port.status_unreadable = False
    runtime._reconcile_sync()
    assert stack.port.publish_calls == [AAPL.conId, BHP.conId], 'the trader was asked again for what it has'
    assert process.stream_requests() == [AAPL.conId, BHP.conId]


# ------------------------------------------------------------- a publish the trader never received

def test_a_publish_that_never_reached_the_trader_is_asked_for_again_next_cycle(stack):
    """An instrument counts as published only once the trader has answered.
    Marked beforehand, a lost request would leave it dark until one of the
    two services restarted."""
    runtime = stack.runtime
    runtime.strategy_implementations = [_strategy('orb', AAPL, NVDA, BHP)]
    process = stack.start_trader('boot-A')
    stack.port.lose_publish_of = {NVDA.conId}

    runtime._reconcile_sync()                           # AAPL goes through; NVDA's request is lost
    assert process.streams() == {AAPL.conId: 1}

    runtime._reconcile_sync()                           # the next cycle picks up where the failure was
    assert process.streams() == {AAPL.conId: 1, NVDA.conId: 1, BHP.conId: 1}
    assert process.stream_requests() == [AAPL.conId, NVDA.conId, BHP.conId]


# ------------------------------------------------------------- a holding nobody subscribes to

def test_the_exit_feed_of_a_holding_whose_strategy_no_longer_subscribes_is_restored_after_a_restart(stack):
    """A managed holding needs bars to reach its time exit even after its
    strategy was retired or re-pointed. Its feed dies with the trader process
    like any other."""
    runtime = stack.runtime
    runtime.strategy_implementations = [_strategy('orb', AAPL)]
    runtime._managed_contexts = {('retired_strategy', WDS.conId): SimpleNamespace(name='retired_strategy'),
                                 ('orb', AAPL.conId): SimpleNamespace(name='orb')}
    first = stack.start_trader('boot-A')
    runtime._reconcile_sync()
    assert first.streams() == {AAPL.conId: 1, WDS.conId: 1}

    second = stack.start_trader('boot-B')
    runtime._reconcile_sync()
    assert second.streams() == {AAPL.conId: 1, WDS.conId: 1}


def test_with_no_strategy_left_and_one_holding_open_a_trader_restart_is_still_noticed(stack):
    """The whole roster has been retired and one holding is still open: no
    strategy is loaded, so nothing subscribes to anything. That holding's
    bars are all that is left to take it to its time exit - and a reconcile
    that looked for a restarted trader only when it had strategies to
    subscribe would never ask the new process for them."""
    runtime = stack.runtime
    assert runtime.strategy_implementations == []
    runtime._managed_contexts = {('retired_strategy', WDS.conId): SimpleNamespace(name='retired_strategy')}
    first = stack.start_trader('boot-A')
    runtime._reconcile_sync()
    assert first.streams() == {WDS.conId: 1}

    second = stack.start_trader('boot-B')
    runtime._reconcile_sync()                           # ONE cycle
    assert second.streams() == {WDS.conId: 1}, 'the holding was left without its exit feed by a trader restart'
    runtime._reconcile_sync()
    assert stack.port.publish_calls == [WDS.conId, WDS.conId]


def test_a_holding_whose_instrument_cannot_be_resolved_does_not_stop_the_others(stack, caplog):
    runtime = stack.runtime
    runtime.strategy_implementations = [_strategy('orb', AAPL)]
    runtime._managed_contexts = {('gone', 999_001): SimpleNamespace(name='gone'),
                                 ('held', BHP.conId): SimpleNamespace(name='held')}
    process = stack.start_trader('boot-A')
    runtime._reconcile_sync()
    assert process.streams() == {AAPL.conId: 1, BHP.conId: 1}
    assert 'could not restore exit feed for gone conId 999001' in caplog.text


def test_a_holdings_exit_feed_whose_request_never_reached_the_trader_is_asked_for_again_next_cycle(stack):
    """The rule of the strategies' instruments, at its other call site: a held
    instrument counts as published only once the trader has answered. Marked
    beforehand, one lost request would leave the holding without bars - and so
    without its time exit - until one of the two services restarted."""
    runtime = stack.runtime
    runtime.strategy_implementations = [_strategy('orb', AAPL)]
    runtime._managed_contexts = {('retired_strategy', WDS.conId): SimpleNamespace(name='retired_strategy'),
                                 ('held', BHP.conId): SimpleNamespace(name='held')}
    process = stack.start_trader('boot-A')
    stack.port.lose_publish_of = {WDS.conId}

    runtime._reconcile_sync()                           # WDS's request is lost on the way; BHP's goes through
    assert process.streams() == {AAPL.conId: 1, BHP.conId: 1}

    runtime._reconcile_sync()                           # the next cycle asks again, for that one only
    assert process.streams() == {AAPL.conId: 1, BHP.conId: 1, WDS.conId: 1}, (
        'a holding was left without its exit feed after one lost request')
    runtime._reconcile_sync()
    assert stack.port.publish_calls == [AAPL.conId, WDS.conId, BHP.conId, WDS.conId]


def test_a_holdings_exit_feed_is_the_exact_instrument_held_whichever_row_the_resolver_names_first(stack):
    """A holding is one instrument. When the resolver answers its conId with
    more than one row - here the same ticker's New York listing, first - the
    feed that is restored is the held conId's, and the other listing is asked
    for nothing."""
    runtime = stack.runtime
    runtime.strategy_implementations = [_strategy('orb', AAPL)]
    runtime._managed_contexts = {('retired_strategy', WDS.conId): SimpleNamespace(name='retired_strategy')}
    stack.port.resolver_rows[WDS.conId] = [WDS_NEW_YORK, WDS]
    first = stack.start_trader('boot-A')
    runtime._reconcile_sync()
    assert first.streams() == {AAPL.conId: 1, WDS.conId: 1}

    second = stack.start_trader('boot-B')               # and again after a trader restart
    runtime._reconcile_sync()
    assert second.streams() == {AAPL.conId: 1, WDS.conId: 1}
    assert WDS_NEW_YORK.conId not in stack.port.publish_calls


def test_a_holding_the_resolver_answers_with_another_listing_only_gets_no_feed_for_that_listing(stack, caplog):
    """No row for the held conId: nothing is published in its place (the
    wrong instrument's bars would drive the holding's time exit), and the
    reconcile says which holding has no feed."""
    runtime = stack.runtime
    runtime.strategy_implementations = [_strategy('orb', AAPL)]
    runtime._managed_contexts = {('held', WDS.conId): SimpleNamespace(name='held')}
    stack.port.resolver_rows[WDS.conId] = [WDS_NEW_YORK]
    process = stack.start_trader('boot-A')
    runtime._reconcile_sync()
    assert process.streams() == {AAPL.conId: 1}
    assert stack.port.publish_calls == [AAPL.conId]
    assert f'could not restore exit feed for held conId {WDS.conId}' in caplog.text


# ------------------------------------------------------------------------------ for all rosters

INSTRUMENTS = sorted(CATALOGUE)


@settings(max_examples=20, deadline=None,
          suppress_health_check=[HealthCheck.function_scoped_fixture, HealthCheck.too_slow])
@given(rosters=st.lists(st.sets(st.sampled_from(INSTRUMENTS)), min_size=0, max_size=3),
       held=st.sets(st.sampled_from(INSTRUMENTS)),
       restarts=st.integers(min_value=1, max_value=2))
def test_for_any_roster_one_reconcile_after_a_restart_leaves_every_instrument_published(rosters, held, restarts):
    """Every instrument a strategy subscribes to or the executor holds is
    streamed by the live trader process after ONE reconcile - before a
    restart, and after each one."""
    wanted = {conid: 1 for conid in set().union(*rosters, held)}
    with tempfile.TemporaryDirectory() as directory, pytest.MonkeyPatch.context() as monkeypatch:
        directory = Path(directory)
        port = _RpcPort()
        runtime = _runtime(directory, port)
        runtime.strategy_implementations = [
            _strategy(f's{index}', *(CATALOGUE[conid] for conid in sorted(roster)))
            for index, roster in enumerate(rosters)]
        runtime._managed_contexts = {(f'holder{conid}', conid): SimpleNamespace(name=f'holder{conid}')
                                     for conid in held}
        processes = []
        try:
            for generation in range(restarts + 1):
                if port.process is not None:
                    port.process.stop()
                port.process = _TraderProcess(directory / f'boot-{generation}', monkeypatch, f'boot-{generation}')
                processes.append(port.process)
                runtime._reconcile_sync()
                assert port.process.streams() == wanted, f'after {generation} restart(s)'
                runtime._reconcile_sync()
                assert port.process.streams() == wanted
        finally:
            for process in processes:
                process.stop()
