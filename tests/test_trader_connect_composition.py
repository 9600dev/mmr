"""``Trader.connect()`` as written: what a start leaves behind, and what a refused start does not.

Before this file the body of ``Trader.connect()`` (and ``Trader.__init__``) was executed by no
test, and every one of these wrong implementations passed the suite (verification plan, wave 2,
G72): the account-pin call replaced by the configured id, RPC served before the pin, a refusal
that no longer closes the socket or that is logged while start-up carries on, no trading filter
attached, limits taken from the code defaults, the tracker without its event store, the
executioner unbound, no gate at all.

Here ``connect()`` runs for real on ``tests/trader_connect_harness.py``: the real Container and
constructor, the real IBAIORx and ``ib_async`` IB (the socket is a scripted gateway speaking
IBKR's protobuf frames), the real gate, filter, limits loader and tracker. Only the four ZMQ
endpoint classes are recorders.
"""
import logging

import pytest
from hypothesis import HealthCheck, given, settings, strategies as st

import trader.trader_service as trader_service
from trader.common.exceptions import TraderConnectionException
from trader.trading.risk_gate import RiskGate
from trader.trading.trading_filter import ReloadingTradingFilter
from trader.trading.trading_runtime import AccountNotPinnedError
from trader_connect_harness import (
    DENIED_EXCHANGE, DENIED_SYMBOL, LIVE_ACCOUNT, LIVE_PORT, MAX_DAILY_LOSS, MAX_OPEN_ORDERS, OTHER_PAPER_ACCOUNT,
    PAPER_ACCOUNT, PAPER_PORT, POSITIONS, SERVER_CONSTRUCTIONS, Stage,
)

ENDPOINT_STEPS = ('RPCServer', 'PubSub', 'MessageBus', 'StrategyRPCClient')


@pytest.fixture
def stage(tmp_path, monkeypatch):
    stage = Stage(tmp_path, monkeypatch)
    yield stage
    stage.close()


def _is_endpoint_step(step: str) -> bool:
    return step.split(':')[-1].split('.')[0] in ENDPOINT_STEPS


# --------------------------------------------------------------------------------------------
# Before connect
# --------------------------------------------------------------------------------------------

class TestWhatTheConstructorLeavesBehind:
    def test_a_trader_that_has_not_connected_is_closed(self, stage):
        """No gate (so opens are refused), a tracker with nowhere to journal, no execution
        history, and nothing that could carry an order."""
        trader = stage.build()
        assert trader.risk_gate is None
        assert trader.order_tracker._event_store is None and trader.order_tracker._journal is None
        assert trader._execution_history_ready is False
        assert not hasattr(trader, 'client') and not hasattr(trader, 'executioner')
        assert stage.log == [] and stage.endpoints == {}

    @pytest.mark.parametrize('mode, account, port, paper', [
        ('paper', PAPER_ACCOUNT, PAPER_PORT, True),
        ('live', LIVE_ACCOUNT, LIVE_PORT, False),
    ])
    def test_the_mode_of_the_file_decides_the_account_the_port_and_the_pin_rule(self, stage, mode, account, port,
                                                                               paper):
        trader = stage.build(mode=mode)
        assert (trader.ib_account, trader.ib_server_port, trader.paper_trading) == (account, port, paper)


# --------------------------------------------------------------------------------------------
# The order of a successful start
# --------------------------------------------------------------------------------------------

class TestNothingIsServedBeforeTheAccountIsProven:
    def test_the_account_is_proven_after_the_handshake_and_before_any_endpoint_exists(self, stage):
        trader = stage.build(managed=[OTHER_PAPER_ACCOUNT, PAPER_ACCOUNT])      # a login with two accounts
        trader.connect()
        steps = stage.composition
        assert steps.count('ib.connect') == steps.count('ib.managedAccounts') == 1
        proven = steps.index('ib.managedAccounts')
        assert steps.index('ib.connect') < proven
        endpoint_steps = [step for step in steps if _is_endpoint_step(step)]
        assert set(SERVER_CONSTRUCTIONS) <= set(endpoint_steps)
        assert all(steps.index(step) > proven for step in endpoint_steps), steps
        assert 'ib.disconnect' not in steps

    def test_rpc_is_served_once_and_last(self, stage):
        trader = stage.build()
        trader.connect()
        steps = stage.composition
        assert steps.count('RPCServer.serve') == 1 and steps[-1] == 'RPCServer.serve', steps
        assert stage.endpoint('RPCServer').arguments['instance'].trader is trader

    def test_every_gate_exists_at_the_moment_rpc_starts_serving(self, stage):
        """The first order can arrive as soon as the port is bound: the gate, its limits, the
        on-disk filter, the tracker's journal and the executioner must all be there by then."""
        trader = stage.build()
        at_serve = {}

        def observe(step):
            if step == 'RPCServer.serve':
                gate = trader.risk_gate
                at_serve.update(
                    gate=gate, filter=getattr(gate, 'trading_filter', None), limits=getattr(gate, 'limits', None),
                    tracker_store=trader.order_tracker._event_store, journal=trader.order_tracker._journal,
                    executioner_trader=getattr(getattr(trader, 'executioner', None), 'trader', None),
                    pubsub_started='PubSub.start' in stage.log)

        stage.log.on_step = observe
        trader.connect()
        assert isinstance(at_serve['gate'], RiskGate)
        assert isinstance(at_serve['filter'], ReloadingTradingFilter)
        assert at_serve['limits'].max_open_orders == MAX_OPEN_ORDERS
        assert at_serve['tracker_store'] is trader.event_store and at_serve['journal'] is not None
        assert at_serve['executioner_trader'] is trader
        assert at_serve['pubsub_started'] is True


# --------------------------------------------------------------------------------------------
# A refused start
# --------------------------------------------------------------------------------------------

REFUSALS = [
    pytest.param(dict(paper=''), [PAPER_ACCOUNT], {}, 'no ib_account configured', id='blank-account-id'),
    pytest.param({}, [], {}, 'no managed accounts', id='the-login-manages-nothing'),
    pytest.param({}, [OTHER_PAPER_ACCOUNT, 'DU333'], {}, 'not among IB managed',
                 id='not-one-of-the-two-accounts-the-login-manages'),
    pytest.param({}, [LIVE_ACCOUNT], {'IB_ACCOUNT': LIVE_ACCOUNT}, 'looks live', id='a-live-id-under-paper-mode'),
    pytest.param(dict(mode='live'), [PAPER_ACCOUNT], {'IB_ACCOUNT': PAPER_ACCOUNT}, 'looks like a paper',
                 id='a-paper-id-under-live-mode'),
]


class TestARefusedStartLeavesNothingBehind:
    @pytest.mark.parametrize('config, managed, env, match', REFUSALS)
    def test_a_refusal_closes_the_socket_and_builds_no_endpoint_and_no_gate(self, stage, config, managed, env,
                                                                            match):
        trader = stage.build(managed=managed, env=env, **config)
        with pytest.raises(AccountNotPinnedError, match=match):
            trader.connect()
        assert stage.composition == ['ib.connect', 'ib.managedAccounts', 'ib.disconnect']
        assert trader.client.ib.isConnected() is False
        assert stage.endpoints == {}
        assert trader.risk_gate is None and not hasattr(trader, 'executioner')

    @pytest.mark.parametrize('failure, raised', [
        (RuntimeError('the managed-accounts list could not be read'), TraderConnectionException),
        (ConnectionRefusedError('refused'), ConnectionRefusedError),
        (TimeoutError('no answer'), TimeoutError),
        (KeyboardInterrupt(), KeyboardInterrupt),
    ], ids=['an-error', 'a-refused-connection', 'a-timeout', 'an-interrupt'])
    def test_an_unreadable_managed_accounts_list_builds_no_endpoint_and_no_gate(self, stage, failure, raised):
        """The fifth outcome of the read: it raises. (A refused connection and a timeout are what
        the retry decorator on connect() runs again, so one pass is called here.)"""
        trader = stage.build()
        stage.managed_accounts_failure = failure
        with pytest.raises(raised):
            trader.connect.__wrapped__(trader)
        assert stage.endpoints == {} and not any(_is_endpoint_step(step) for step in stage.composition)
        assert trader.risk_gate is None and not hasattr(trader, 'executioner')

    def test_today_an_exception_from_the_managed_accounts_read_leaves_the_socket_open(self, stage):
        """Pinned by name, not endorsed: the read sits outside the block that disconnects, so
        this one outcome leaves the IB connection up while connect() raises. ib_async 3's
        managedAccounts() is a local list copy and cannot raise today."""
        trader = stage.build()
        stage.managed_accounts_failure = RuntimeError('the managed-accounts list could not be read')
        with pytest.raises(TraderConnectionException):
            trader.connect()
        assert stage.composition == ['ib.connect', 'ib.managedAccounts']
        assert trader.client.ib.isConnected() is True


# --------------------------------------------------------------------------------------------
# For every login and every configured account
# --------------------------------------------------------------------------------------------

# Account ids as IBKR issues them: paper ids begin with 'D' (DU..., DF...), live ids do not.
_ACCOUNT_IDS = ['DU111', 'DU222', 'DF777', 'U999', 'U555', 'F321']


@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(managed=st.lists(st.sampled_from(_ACCOUNT_IDS), max_size=3, unique=True),
       configured=st.sampled_from(_ACCOUNT_IDS + ['']),
       mode=st.sampled_from(['paper', 'live']))
def test_for_every_login_and_configured_account_a_start_serves_only_when_the_pin_holds(
        tmp_path_factory, managed, configured, mode):
    """The documented rule, written out here and not read from the implementation: the
    configured account is not blank, the login manages it, and it is a paper id exactly when the
    mode is paper. If it holds the start goes through to serving RPC; if it does not, nothing is
    built, nothing is served and the socket is closed."""
    pin_holds = configured != '' and configured in managed and configured.startswith('D') == (mode == 'paper')
    with pytest.MonkeyPatch.context() as patch:
        stage = Stage(tmp_path_factory.mktemp('pin'), patch)
        try:
            trader = stage.build(mode=mode, managed=managed, **{mode: configured})
            if pin_holds:
                trader.connect()
                assert stage.composition[-1] == 'RPCServer.serve'
                assert trader.risk_gate is not None and trader.ib_account == configured
            else:
                with pytest.raises(AccountNotPinnedError):
                    trader.connect()
                assert stage.composition == ['ib.connect', 'ib.managedAccounts', 'ib.disconnect']
                assert stage.endpoints == {} and trader.risk_gate is None
                assert trader.client.ib.isConnected() is False
        finally:
            stage.close()


# --------------------------------------------------------------------------------------------
# What a successful start leaves behind
# --------------------------------------------------------------------------------------------

class TestWhatASuccessfulConnectLeavesBehind:
    def test_the_gate_judges_with_the_trading_filter_that_is_on_disk(self, stage):
        trader = stage.build()
        trader.connect()
        gate = trader.risk_gate
        assert isinstance(gate.trading_filter, ReloadingTradingFilter)
        denied = gate.check_instrument(DENIED_SYMBOL, 'SMART', 'STK', primary_exchange='NASDAQ')
        assert denied.approved is False and DENIED_SYMBOL in denied.reason
        wrong_venue = gate.check_instrument('AMD', 'SMART', 'STK', primary_exchange=DENIED_EXCHANGE)
        assert wrong_venue.approved is False and DENIED_EXCHANGE in wrong_venue.reason
        assert gate.check_instrument('AMD', 'SMART', 'STK', primary_exchange='NASDAQ').approved is True

    def test_an_edit_of_the_filter_file_reaches_the_gate_of_the_running_service(self, stage):
        trader = stage.build()
        trader.connect()
        assert trader.risk_gate.check_instrument('AMD', 'SMART', 'STK', primary_exchange='NASDAQ').approved is True
        (stage.config_dir / 'trading_filters.yaml').write_text(f'denylist: [{DENIED_SYMBOL}, AMD, AAPL]\n')
        assert trader.risk_gate.check_instrument('AMD', 'SMART', 'STK', primary_exchange='NASDAQ').approved is False

    def test_the_gate_judges_with_the_limits_of_the_services_own_file(self, stage):
        """The standard launch: no --config and no TRADER_CONFIG, so the Container and the
        limits loader open the same file."""
        trader = stage.build()
        trader.connect()
        limits = trader.risk_gate.limits
        assert (limits.max_open_orders, limits.max_daily_loss) == (MAX_OPEN_ORDERS, MAX_DAILY_LOSS)
        assert trader.risk_gate.event_store is trader.event_store

    def test_the_tracker_journals_into_the_traders_event_store(self, stage):
        trader = stage.build()
        trader.connect()
        tracker = trader.order_tracker
        assert tracker._event_store is trader.event_store
        assert tracker._journal is not None                      # so a submission can be journaled at all
        assert tracker._worker.is_alive() and tracker._delivery_worker.is_alive()

    def test_the_executioner_is_bound_to_this_trader(self, stage):
        trader = stage.build()
        trader.connect()
        assert trader.executioner.trader is trader and trader.executioner.connected is True

    def test_the_first_setup_runs_on_the_connection_that_was_made(self, stage):
        """connect() replaces the IB object it attached its handlers to; the first subscription
        setup must still run, on the connection the gateway accepted."""
        stage.gateway.positions = POSITIONS
        trader = stage.build()
        trader.connect()
        assert stage.settle(lambda: trader.scheduler is not None), 'the first setup never finished'
        assert trader._positions_synced_ib is trader.client.ib
        assert stage.gateway.connections == 1
        assert [name for name in stage.gateway.requests if name in ('positions', 'openOrders')] == [
            'positions', 'openOrders']
        held = {position.contract.conId: float(position.position) for position in trader.get_positions()}
        assert held == {4391: 140.0, 265598: -40.0}                # a long and a short, two instruments
        assert stage.unhandled == []

    def test_a_socket_drop_after_start_up_starts_the_reconnect(self, stage):
        trader = stage.build()
        trader.connect()
        assert stage.settle(lambda: trader.scheduler is not None)
        trader.client.ib.client.conn.connection_lost(None)         # the peer closes the socket
        assert stage.settle(lambda: getattr(trader, '_reconnecting', False) is True, timeout=5.0), (
            'the drop was not noticed: nothing would reconnect')
        assert trader.status()['ib_connected'] is False


# --------------------------------------------------------------------------------------------
# Which file the limits come from
# --------------------------------------------------------------------------------------------

def test_the_limits_are_those_of_the_file_the_service_was_started_with(stage):
    """Through ``trader_service.main --config chosen.yaml``, so that it does not matter where a
    fix lands (the entry point, the Container or connect()).

    (BUG-89, a strict xfail until it was fixed: connect() called RiskLimits.load() with no path,
    so a service started with --config took its account from that file and its risk limits from
    the default one. The table around this case is tests/test_trader_limits_file.py.)"""
    stage.write_config(max_open_orders=99, stores='default')              # the file at the default path
    chosen = stage.write_config(path=stage.tmp_path / 'chosen.yaml', paper=OTHER_PAPER_ACCOUNT,
                                max_open_orders=MAX_OPEN_ORDERS, stores='chosen')
    stage.gateway.managed = (OTHER_PAPER_ACCOUNT,)
    in_force = {}

    async def read_the_limits():
        in_force.update(account=stage.trader.ib_account, max_open_orders=stage.trader.risk_gate.limits.max_open_orders)

    ended = stage.serve(trader_service, read_the_limits, simulation=False, debug=False, config=chosen)
    assert ended.code == 0 and in_force['account'] == OTHER_PAPER_ACCOUNT   # the account IS the chosen file's
    assert in_force['max_open_orders'] == MAX_OPEN_ORDERS


# --------------------------------------------------------------------------------------------
# A gate that has no filter object
# --------------------------------------------------------------------------------------------

@pytest.mark.xfail(strict=True, reason=(
    'decision needed: 16 (a gate without a trading-filter object approves every instrument, and '
    'twelve existing tests pin that; refusing opens instead is the owner\'s call)'))
def test_a_gate_that_has_no_filter_object_refuses_an_opening_instrument(stage):
    trader = stage.build()
    trader.connect()
    trader.risk_gate.trading_filter = None                  # what a connect() without the attach leaves
    assert trader.risk_gate.check_instrument(DENIED_SYMBOL, 'SMART', 'STK', primary_exchange='NASDAQ').approved is False


# --------------------------------------------------------------------------------------------
# Start-up diagnostics of the approver tier
# --------------------------------------------------------------------------------------------

class TestApproverTierDiagnostics:
    def test_an_active_tier_is_announced_with_what_makes_it_ineffective(self, stage, caplog):
        (stage.config_dir / 'position_sizing.yaml').write_text('max_position_usd: 20000\n')
        trader = stage.build(extra='approver_required_above_usd: 5000\n')
        with caplog.at_level(logging.INFO):
            trader.connect()
        said = caplog.text
        assert 'approver notional tier ACTIVE: opens above $5000.00' in said
        assert 'UNSET' in said                                   # no key anywhere: every large open is refused
        assert 'require_proposal_approval is OFF' in said        # the split itself is not enforced
        assert '($20000.00) EXCEEDS the approver threshold ($5000.00)' in said
        assert stage.composition[-1] == 'RPCServer.serve'

    def test_an_unreadable_sizing_file_does_not_stop_the_start(self, stage, caplog):
        (stage.config_dir / 'position_sizing.yaml').write_text('max_position_usd: lots\n')
        trader = stage.build(extra='approver_required_above_usd: 5000\nrequire_proposal_approval: true\n')
        with caplog.at_level(logging.INFO):
            trader.connect()
        assert 'could not load position sizing config for approver-tier check' in caplog.text
        assert 'require_proposal_approval is OFF' not in caplog.text
        assert stage.composition[-1] == 'RPCServer.serve'

    def test_an_inactive_tier_says_nothing(self, stage, caplog):
        trader = stage.build()
        with caplog.at_level(logging.INFO):
            trader.connect()
        assert 'approver notional tier' not in caplog.text
