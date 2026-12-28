import atexit
import datetime as dt
import logging
import os
import shutil
import sys
import tempfile
from uuid import uuid4


def _scratch_dir(prefix: str) -> str:
    """A temporary directory of this pytest process, removed when the process
    ends.

    The three directories named below were made with a bare ``mkdtemp`` and
    never removed: two, then three, per pytest PROCESS, and a sharded run of
    the suite starts hundreds. 31,438 of them stood in the temporary volume on
    2026-12-21. Removed at exit by the process that made it only - a forked
    child's exit must not take its parent's directory - and without an error
    when it is already gone. A process that is KILLED still leaves its own."""
    path = tempfile.mkdtemp(prefix=prefix)
    atexit.register(_remove_scratch_dir, path, os.getpid())
    return path


def _remove_scratch_dir(path: str, owner: int) -> None:
    if os.getpid() == owner:
        shutil.rmtree(path, ignore_errors=True)


# Keep test logging OUT of the live operational log directory. That directory is
# the container bind-mount source, so a host pytest run used to write its output
# next to real service logs — and because these tests deliberately assert on
# strings like 'STALE exit claim' and 'placement refused', grepping the
# operational logs surfaced test noise that looked exactly like trading events
# (AUDIT_ROADMAP G7). MUST be set before any `trader` import: MMR_LOG_DIR is read
# at logging_helper import time. setdefault so an explicit override still wins.
os.environ.setdefault(
    'MMR_LOG_DIR', os.path.join(tempfile.gettempdir(), 'mmr-pytest-logs'))

# The CLI keeps the vendor ETF list on disk between runs (~/.cache/mmr). A test
# that reaches that path must neither read the operator's copy nor replace it.
# One directory per run: a copy left by an earlier run would answer for a fake.
os.environ['MMR_CACHE_DIR'] = _scratch_dir('mmr-pytest-cache-')

# trader_service states the gateway's IBKR session in a directory the RUNNING
# gateway's watchdog reads (~/.local/share/mmr/tws_settings/.mmr-recovery), and
# that watchdog restarts the gateway on what it finds there. A test must never
# write it: the suite builds Traders and calls their pulse. Under MMR_PYTEST
# (below) the code has no default directory at all; this gives the tests that
# do write a statement one of their own. One directory per run, and it exists
# (the writer never creates it - that is the watchdog's to do).
os.environ['MMR_GATEWAY_RECOVERY_DIR'] = _scratch_dir('mmr-pytest-recovery-')

# The commit and push hooks read the operator's list of private values from
# ~/.config/mmr-private (scripts/private_values_guard.py). A test that runs a
# hook must neither read that list nor be refused by what is on it: the suite
# names a list that does not exist, and the guard's own tests name a scratch one.
os.environ['MMR_PRIVATE_VALUES_FILE'] = os.path.join(
    _scratch_dir('mmr-pytest-private-'), 'no_list.txt')

# Arm the live-port guard (AUDIT_ROADMAP G7): with this set, RPCClient.connect
# refuses tcp://127.0.0.1:{42001,42003,42005} — so a test that constructs a real
# client against the default ports fails LOUDLY here instead of landing its
# requests on the live services when the stack is up. Observed 2026-07-16: a
# full pytest run made the live trader_service issue IB contract lookups for the
# fixture conId 12345. In-process test servers use ephemeral ports; unaffected.
os.environ.setdefault('MMR_PYTEST', '1')

# Keep tests away from the container runtime. On a Docker install the host CLI
# re-executes DuckDB-backed commands inside the running container, and the only
# thing that kept a test's `mmr <argv>` on the host was a variable PRODUCTION
# code reads. On 2026-12-11 a mutation run edited that line and 220 test
# commands ran in the live paper container. `docker` and `podman` now resolve to
# refusing stubs for this process and every child it starts, the proxy's opt-out
# is set for the session, and a session in which a stub was called FAILS (the
# two hooks below). See tests/container_runtime_guard.py. Installed before any
# `trader` import, like the two guards above.
import container_runtime_guard

container_runtime_guard.install()

# Keep tests out of the operator's live configuration directory (~/.config/mmr:
# the strategy roster, the sizing rules, the trading filter and the risk limits
# of the running stack, bind-mounted into the container). Importing `trader`
# creates that directory when it is missing, copies every bundled template it
# does not hold into it, and reads logging.yaml and trader.yaml there; a save
# through a default path writes there. MMR_CONFIG_DIR now names a scratch
# directory for this process and every child it starts - production honours the
# variable only under MMR_PYTEST=1, set above - and a session at whose end
# anything under the REAL directory appeared, changed or went away FAILS (the
# two hooks below). See tests/config_dir_guard.py. Installed before any `trader`
# import, like the guards above.
import config_dir_guard

config_dir_guard.install()

# End this process before it has thousands of threads: see tests/thread_guard.py.
import thread_guard

thread_guard.install()

import numpy as np
import pandas as pd
import pytest


def pytest_sessionfinish(session, exitstatus):
    """A run that reached a container runtime is a failed run, even though the
    stub refused it: on a host with the stack up it was a command in the live
    container."""
    if container_runtime_guard.recorded_calls() and session.exitstatus == 0:
        session.exitstatus = 1
    # The same for a run that left the live configuration directory other than
    # it found it: nothing may have gone wrong yet, and the next run reads it.
    if config_dir_guard.changes() and session.exitstatus == 0:
        session.exitstatus = 1


def pytest_terminal_summary(terminalreporter, exitstatus, config):
    calls = container_runtime_guard.recorded_calls()
    if calls:
        terminalreporter.section('container runtime reached', sep='=', red=True, bold=True)
        terminalreporter.write_line(container_runtime_guard.failure_report(calls))
    changed = config_dir_guard.changes()
    if changed:
        terminalreporter.section('live configuration directory changed', sep='=', red=True, bold=True)
        terminalreporter.write_line(config_dir_guard.failure_report(changed))


# ---------------------------------------------------------------------------
# Opt-in: build ib_async records the way IB DELIVERS them.
# ---------------------------------------------------------------------------
# ib_async 3 reads quantities, prices and money values on order statuses,
# executions, commission reports, positions, portfolio items and bars as
# Decimal. Most fakes in this suite were written against ib_async 2 and pass
# floats, which those classes store as given — so a production path that
# does `float + Decimal` passes here and raises against the broker.
#
#     MMR_TEST_IB_DECIMALS=1 uv run python -m pytest tests/ ...
#
# coerces the numeric fields of those records to Decimal at construction, as
# the wire decoder does (a float through its printed form). It is a SWEEP,
# not a mode the suite is green in: assertions that compare a field with a
# float literal (`avgCost == 9.2`) fail on the test's own arithmetic. What it
# is for is the other kind of failure — a TypeError raised from a file under
# trader/ — which is a real defect. scripts/ib_decimal_sweep.py runs it and
# reports only those.
if os.environ.get('MMR_TEST_IB_DECIMALS') == '1':
    def _install_ib_decimal_records():
        import dataclasses
        import functools
        from decimal import Decimal

        import ib_async

        fields_by_class = {
            ib_async.OrderStatus: ('filled', 'remaining', 'avgFillPrice', 'lastFillPrice', 'mktCapPrice'),
            ib_async.Execution: ('shares', 'price', 'cumQty', 'avgPrice'),
            ib_async.CommissionReport: ('commissionAndFees', 'realizedPNL'),
            ib_async.Position: ('position', 'avgCost'),
            ib_async.PortfolioItem: ('position', 'marketPrice', 'marketValue', 'averageCost',
                                     'unrealizedPNL', 'realizedPNL'),
            ib_async.BarData: ('open', 'high', 'low', 'close', 'volume', 'average'),
        }

        def as_delivered(value):
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                return value          # None, a Decimal, a deliberately odd test value
            if isinstance(value, float) and (value != value or value in (float('inf'), float('-inf'))):
                return value          # NaN / inf are a test's point, never IB's shape
            return Decimal(str(value))

        for cls, names in fields_by_class.items():
            original = cls.__init__
            order = [f.name for f in dataclasses.fields(cls)]

            def patched(self, *args, __original=original, __order=order, __names=names, **kwargs):
                args = tuple(as_delivered(a) if i < len(__order) and __order[i] in __names else a
                             for i, a in enumerate(args))
                kwargs = {k: (as_delivered(v) if k in __names else v) for k, v in kwargs.items()}
                __original(self, *args, **kwargs)

            cls.__init__ = functools.wraps(original)(patched)

    _install_ib_decimal_records()

# Ensure project root is on sys.path so 'trader' is importable
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from trader.data.duckdb_store import DuckDBConnection, DuckDBDataStore, DuckDBObjectStore
from trader.data.data_access import TickStorage
from trader.data.event_store import EventStore
from trader.data.proposal_store import ProposalStore
from trader.data.universe import UniverseAccessor
from trader.objects import Action, BarSize
from trader.trading.risk_gate import RiskGate, RiskLimits
from trader.trading.strategy import Signal, Strategy, StrategyContext, StrategyState


@pytest.fixture(autouse=True, scope='session')
def _a_twelvedata_client_is_made_without_the_vendor():
    """The vendor's library asks api.twelvedata.com for its list of indicators when the first client of a process is
    MADE. Five files make one with a key that is none and stand in for all that they ask of it: every run went out for
    that list, and while the line was down (2026-12-28) eighteen tests were red. MMR uses no indicator of theirs.
    ``patched`` is the library's own mark that it has the list."""
    from twelvedata.utils import patch_endpoints_meta
    setattr(patch_endpoints_meta, 'patched', True)


# ---------------------------------------------------------------------------
# Autouse: clear DuckDBConnection singleton cache between tests
# ---------------------------------------------------------------------------

@pytest.fixture(autouse=True)
def _clear_duckdb_instances():
    yield
    DuckDBConnection._instances.clear()


# ---------------------------------------------------------------------------
# Autouse: orders are judged at a fixed instant inside a regular session
# ---------------------------------------------------------------------------
# An OPENING limit order placed while the US extended session is closed is
# refused unless it asks for the overnight session, and a market order sent
# outside the regular session carries a note. Both read the clock. Without
# this, fourteen tests that place such orders passed by day and failed at
# night (found the evening the rule was written: Tuesday 22:12 New York).
# Tests about the rule set the instant themselves.

ORDER_INSTANT = dt.datetime(2026, 12, 8, 20, 0, tzinfo=dt.timezone.utc)      # Tuesday 15:00 New York


@pytest.fixture(autouse=True)
def _orders_are_judged_in_a_regular_session(monkeypatch):
    from trader import sdk
    from trader.trading import trading_runtime
    monkeypatch.setattr(trading_runtime.Trader, '_order_instant', staticmethod(lambda: ORDER_INSTANT))
    monkeypatch.setattr(sdk.MMR, '_order_instant', staticmethod(lambda: ORDER_INSTANT))


# ---------------------------------------------------------------------------
# Autouse: an order's notes about the position picture start clean
# ---------------------------------------------------------------------------
# The trader keeps three notes per ORDER while it decides whether the order
# waits for the position picture (trading_runtime._PICTURE_WAIT_ENDS,
# _ROW_WITHOUT_SIZE, _PICTURE_QUESTION_FAILED). They are context variables: in
# the service every request is its own task, and the handler opens them afresh
# (position_picture_wait_begins). A test process is ONE thread that runs
# thousands of orders, and a test that calls Trader._signed_position directly
# leaves "a row of conId N states no size" behind for whichever test comes
# next. Found by the first whole run with the rule in the tree: 21 tests that
# ask Trader._position_picture_behind after a start passed alone and failed
# after other files of their shard, which had left the note for the same
# fixture conId. Every test now starts as a request does.


@pytest.fixture(autouse=True)
def _an_orders_position_picture_notes_start_clean():
    from trader.trading import trading_runtime
    trading_runtime.position_picture_wait_begins()


# ---------------------------------------------------------------------------
# Autouse: IB has stated no price unit yet
# ---------------------------------------------------------------------------
# What IB said an instrument is quoted in is kept for the life of a process
# (trader/trading/price_unit_registry.py), by conId - and fixtures share theirs.


@pytest.fixture(autouse=True)
def _no_price_unit_is_known():
    from trader.trading import price_unit_registry
    price_unit_registry.forget()


# ---------------------------------------------------------------------------
# DuckDB temp path
# ---------------------------------------------------------------------------

@pytest.fixture
def tmp_duckdb_path(tmp_path):
    return str(tmp_path / f"test_{uuid4().hex[:8]}.duckdb")


# ---------------------------------------------------------------------------
# Config file fixture
# ---------------------------------------------------------------------------

@pytest.fixture
def test_config_file(tmp_path, tmp_duckdb_path):
    config_content = f"""\
root_directory: {tmp_path}
config_file: {tmp_path / 'trader.yaml'}
logfile: {tmp_path / 'trader.log'}
duckdb_path: {tmp_duckdb_path}
universe_library: Universes
ib_server_address: 127.0.0.1
ib_paper_account: TESTPAPER
ib_live_account: TESTLIVE
ib_paper_port: 7497
ib_live_port: 7496
trading_runtime_ib_client_id: 5
strategy_runtime_ib_client_id: 7
zmq_rpc_server_address: tcp://127.0.0.1
zmq_rpc_server_port: 42001
zmq_pubsub_server_address: tcp://127.0.0.1
zmq_pubsub_server_port: 42002
zmq_strategy_rpc_server_address: tcp://127.0.0.1
zmq_strategy_rpc_server_port: 42005
zmq_messagebus_server_address: tcp://127.0.0.1
zmq_messagebus_server_port: 42006
strategies_directory: strategies
strategy_config_file: config_defaults/strategy_runtime.yaml
trading_mode: paper
"""
    config_path = tmp_path / "trader.yaml"
    config_path.write_text(config_content)
    return str(config_path)


# ---------------------------------------------------------------------------
# EventStore fixture
# ---------------------------------------------------------------------------

@pytest.fixture
def event_store(tmp_duckdb_path):
    return EventStore(tmp_duckdb_path)


# ---------------------------------------------------------------------------
# ProposalStore fixture
# ---------------------------------------------------------------------------

@pytest.fixture
def proposal_store(tmp_duckdb_path):
    return ProposalStore(tmp_duckdb_path)


# ---------------------------------------------------------------------------
# RiskGate fixture
# ---------------------------------------------------------------------------

@pytest.fixture
def risk_gate(event_store):
    return RiskGate(limits=RiskLimits(), event_store=event_store)


# ---------------------------------------------------------------------------
# Sample OHLCV DataFrame (100-bar uptrend)
# ---------------------------------------------------------------------------

@pytest.fixture
def sample_ohlcv():
    n = 100
    base = 90.0
    rng = np.random.default_rng(42)
    close = base + np.cumsum(rng.normal(0.1, 0.5, n))
    dates = pd.date_range("2024-01-02 09:30", periods=n, freq="1min", tz="UTC")
    df = pd.DataFrame({
        "open": close - rng.uniform(0, 0.5, n),
        "high": close + rng.uniform(0, 1.0, n),
        "low": close - rng.uniform(0, 1.0, n),
        "close": close,
        "volume": rng.integers(100, 10000, n).astype(float),
    }, index=dates)
    df.index.name = "date"
    return df


# ---------------------------------------------------------------------------
# Edge-case OHLCV fixtures — for testing indicator robustness / backtesting
# against the kinds of real-world artifacts that sample_ohlcv doesn't expose.
# The generators live in trader.simulation.synthetic_markets (same seeds and
# shapes — identical frames) so non-test code, notably the strategy gauntlet,
# can run the same battery.
# ---------------------------------------------------------------------------

from trader.simulation import synthetic_markets


@pytest.fixture
def ohlcv_with_gaps():
    """OHLCV with NaN rows (simulates market halts / future-date API padding)."""
    return synthetic_markets.ohlcv_with_gaps()


@pytest.fixture
def ohlcv_high_volatility():
    """High-ATR synthetic OHLCV — tests position sizing / volatility adjustment."""
    return synthetic_markets.ohlcv_high_volatility()


@pytest.fixture
def ohlcv_zero_volume():
    """OHLCV with zero-volume bars — simulates pre/post-market or illiquid
    periods that must not divide-by-zero or get flagged as opportunities."""
    return synthetic_markets.ohlcv_zero_volume()


@pytest.fixture
def ohlcv_halted():
    """ATR-zero scenario: price stuck at a halt price for many bars."""
    return synthetic_markets.ohlcv_halted()


# ---------------------------------------------------------------------------
# Concrete Strategy for testing
# ---------------------------------------------------------------------------

class BuyAbove100Strategy(Strategy):
    """Returns BUY when close > 100, SELL when close < 95, else None."""

    def on_prices(self, prices: pd.DataFrame):
        if prices.empty:
            return None
        last_close = float(prices["close"].iloc[-1])
        if last_close > 100:
            return Signal(
                source_name=self.name or "test",
                action=Action.BUY,
                probability=0.8,
                risk=0.2,
                conid=self.conids[0] if self.conids else 0,
            )
        elif last_close < 95:
            return Signal(
                source_name=self.name or "test",
                action=Action.SELL,
                probability=0.7,
                risk=0.3,
                conid=self.conids[0] if self.conids else 0,
            )
        return None


# ---------------------------------------------------------------------------
# StrategyContext factory fixture
# ---------------------------------------------------------------------------

@pytest.fixture
def make_strategy_context(tmp_duckdb_path):
    def _factory(name="test_strategy", conids=None, bar_size=BarSize.Mins1):
        storage = TickStorage(duckdb_path=tmp_duckdb_path)
        universe_accessor = UniverseAccessor.__new__(UniverseAccessor)
        universe_accessor.duckdb_path = tmp_duckdb_path
        universe_accessor.universe_library = "Universes"
        return StrategyContext(
            name=name,
            bar_size=bar_size,
            conids=conids or [4391],
            universe=None,
            historical_days_prior=5,
            paper_only=False,
            storage=storage,
            universe_accessor=universe_accessor,
            logger=logging.getLogger("test"),
        )
    return _factory


# ---------------------------------------------------------------------------
# Installed strategy fixture
# ---------------------------------------------------------------------------

@pytest.fixture
def installed_strategy(make_strategy_context):
    strategy = BuyAbove100Strategy()
    ctx = make_strategy_context()
    strategy.install(ctx)
    return strategy
