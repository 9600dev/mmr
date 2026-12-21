"""An option is not named by its underlying: typed at the command line, the
lookup is refused at once. A programmatic caller still reaches IB's discovery.

Found on the paper gateway on 2026-12-21: `mmr resolve F --sectype OPT` and
`mmr propose F BUY --sectype OPT ...` asked IB for every contract of F's chain.
The request ran into the 30 s RPC timeout, held trader_service's event loop for
1.0 to 1.3 s each time it was made, and `propose` then stored a proposal it had
not resolved.

The refusal is a guard for human input (`MMR.chain_lookup_guard`, set by the
CLI dispatcher beside `numeric_symbol_guard`), because the SDK's own `resolve`
is how a programmatic caller discovers an option through IB and has the
catalogue's multiplier check run on the answer (tests/test_sdk.py,
`test_native_discovery_refuses_multiplier_conflict_before_venue_dedup`).
"""
import pytest

from tests.approve_pipeline_fakes import RecordingRpc, make_sdk
from trader import mmr_cli
from trader.sdk import MMR


def _names(rpc):
    return [name for name, _args, _kwargs in rpc.calls]


@pytest.fixture
def world(tmp_path):
    rpc = RecordingRpc()
    return make_sdk(str(tmp_path / 'p.duckdb'), rpc), rpc


@pytest.mark.parametrize('sec_type', ['OPT', 'FOP', 'opt', ' OPT '])
def test_typed_at_the_command_line_a_chain_lookup_is_refused_and_ib_is_not_asked(world, sec_type):
    sdk, rpc = world
    sdk.chain_lookup_guard = True
    with pytest.raises(ValueError) as refusal:
        sdk.resolve('F', sec_type=sec_type)
    words = str(refusal.value)
    assert "'F' as " + sec_type.strip().upper() + ' names a whole chain, not a contract' in words
    assert 'mmr options expirations F' in words
    assert 'resolve_contract' not in _names(rpc)


def test_a_programmatic_caller_still_reaches_ibs_discovery(world):
    sdk, rpc = world
    assert MMR.chain_lookup_guard is False
    assert sdk.resolve('F', sec_type='OPT') == []
    assert 'resolve_contract' in _names(rpc)


@pytest.mark.parametrize('sec_type', ['STK', 'CASH', 'FUT', ''])
def test_the_guard_is_about_chains_only(world, sec_type):
    sdk, rpc = world
    sdk.chain_lookup_guard = True
    sdk.resolve('NOPE', sec_type=sec_type)
    assert 'resolve_contract' in _names(rpc)


def test_a_conid_is_exact_and_is_never_refused_as_a_chain(world):
    sdk, rpc = world
    sdk.chain_lookup_guard = True
    assert sdk.resolve(987654321, sec_type='OPT') == []
    assert 'resolve_contract' not in _names(rpc)


def test_the_dispatcher_switches_the_guard_on(monkeypatch, capsys):
    class Sdk:
        chain_lookup_guard = False
        numeric_symbol_guard = False

        def resolve(self, symbol, **kwargs):
            raise ValueError('seen')

    sdk = Sdk()
    monkeypatch.setattr(mmr_cli, '_json_mode', mmr_cli._json_mode)
    try:
        mmr_cli.dispatch(sdk, mmr_cli.build_parser().parse_args(['resolve', 'F', '--sectype', 'OPT']))
    except Exception:
        pass
    assert sdk.chain_lookup_guard is True
    assert sdk.numeric_symbol_guard is True
