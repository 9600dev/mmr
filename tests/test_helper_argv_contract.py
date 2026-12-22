"""The contract between a helper and the CLI it drives (G79, G113; BUG-65, BUG-77).

An ``MMRHelpers`` method is a command line: it builds an argv (sometimes a stdin),
starts ``python -m trader.mmr_cli`` and hands the output back as text. Until this
file the two halves had never met in a test - the only test that loaded the helper
module called ``_exec_mode`` and nothing else - so a helper could send the wrong
side, the wrong command or a command the CLI refuses, and nothing failed.

Here each helper is called for real. Its subprocess layer is replaced by the real
CLI run in this process (the real parser, ``main()``, dispatch and handlers) with
the argv and stdin the helper built, and what the CLI then asks of the SDK is
recorded. For the liquidation helper the SDK is real as well, down to the order
entry RPC.

Two defects are pinned:

* BUG-65 - the helper documented as the emergency exit, ``close_all_positions()``,
  and ``resize_positions()`` place nothing: they omit ``--yes`` and the CLI refuses
  to ask a pipe for confirmation;
* BUG-77 - ``buy`` / ``sell`` with ``market=True`` AND a limit price sends both
  flags and a market order is built. What each layer does with that pair today is
  pinned by name (owner decision 22 is which layer refuses it); the statement that
  nothing may be sent is tests/invariants/test_helper_order_argv.py.
"""
from __future__ import annotations

import ast
import asyncio
import contextlib
import functools
import inspect
import io
import json
import math
import re
import subprocess
from decimal import Decimal
from fractions import Fraction
from types import SimpleNamespace

import numpy as np
import pytest
from hypothesis import given, settings
from hypothesis import strategies as st

import trader.mmr_cli as cli
from agent_surface_harness import (PARSER, STATE_CHANGING_COMMANDS, STATE_CHANGING_HELPERS,  # noqa: F401 (fixtures)
                                   AccountRpc, Holding, InProcessMmr, RecordingRpc, RecordingSdk, SentOrder,
                                   call_every_helper, cli_rows, command_of, desk, load_helpers,
                                   no_role_from_the_shell, nothing_leaves_the_process, run_mmr, sdk_over)
from trader.common.reactivex import SuccessFail

BUG_65 = pytest.mark.xfail(strict=True, reason=(
    'BUG-65: MMRHelpers.close_all_positions() and resize_positions() omit --yes; the CLI refuses to ask a '
    'pipe for confirmation, so nothing is cancelled, closed or resized and the refusal comes back as prose'))

# The SDK methods that change something at the broker, in the proposal store or
# in the strategy roster. A helper must reach the ONE it is named after.
CAPABILITIES = frozenset({
    'buy', 'sell', 'buy_option', 'sell_option', 'cancel', 'cancel_all', 'to_market', 'close_position',
    'place_protective_order', 'execute_resize_plan', 'propose', 'approve', 'reject',
    'enable_strategy', 'disable_strategy', 'reload_strategies', 'adopt_legacy_holding', 'set_risk_limits',
})


def _helpers(sdk, mode: str = 'host'):
    module, fake = load_helpers(mode, respond=InProcessMmr(sdk))
    return module.MMRHelpers, fake


def _recording_sdk(**answers) -> RecordingSdk:
    proposals = SimpleNamespace(get=lambda proposal_id: None, query=lambda status=None: [])
    return RecordingSdk(_proposal_store=lambda: proposals, **answers)


# --------------------------------------------------------------------------- a helper reaches the call it names

ORDER_HELPERS = {
    'buy: market, shares, an ASX listing': (
        lambda h: h.buy('BHP', market=True, quantity=300, exchange='ASX', currency='AUD'),
        'buy', ('BHP',), dict(amount=None, quantity=300.0, limit_price=None, market=True, sec_type='STK',
                              exchange='ASX', currency='AUD', allow_overnight=False)),
    'buy: limit, an amount in the account currency': (
        lambda h: h.buy('GOOGL', limit_price=171.25, amount=5000.0),
        'buy', ('GOOGL',), dict(amount=5000.0, quantity=None, limit_price=171.25, market=False, sec_type='STK',
                                exchange='', currency='', allow_overnight=False)),
    'sell: market, shares': (
        lambda h: h.sell('PLTR', market=True, quantity=40),
        'sell', ('PLTR',), dict(amount=None, quantity=40.0, limit_price=None, market=True, sec_type='STK',
                                exchange='', currency='', allow_overnight=False)),
    'sell: limit, a currency pair': (
        lambda h: h.sell('EUR', limit_price=1.0875, quantity=20000, sectype='CASH', currency='USD'),
        'sell', ('EUR',), dict(amount=None, quantity=20000.0, limit_price=1.0875, market=False, sec_type='CASH',
                               exchange='', currency='USD', allow_overnight=False)),
    'cancel': (lambda h: h.cancel(12345), 'cancel', (12345,), {}),
    'cancel_all': (lambda h: h.cancel_all(), 'cancel_all', (), {}),
    'buy_option: limit': (
        lambda h: h.buy_option('aapl', '2027-01-15', 250.0, 'C', 5, limit_price=3.5),
        'buy_option', ('AAPL', '2027-01-15', 250.0, 'C', 5.0), dict(limit_price=3.5, market=False)),
    'sell_option: market, a put': (
        lambda h: h.sell_option('AAPL', '2027-01-15', 245.0, 'P', 3, market=True),
        'sell_option', ('AAPL', '2027-01-15', 245.0, 'P', 3.0), dict(limit_price=None, market=True)),
    # Both option helpers, both rights, both price types: a put is not a call and a
    # limit is not a market order, whichever of the two helpers was asked. (The
    # statement for ALL option orders is tests/invariants/test_helper_order_argv.py.)
    'buy_option: market, a call': (
        lambda h: h.buy_option('SPY', '2027-03-19', 600.0, 'C', 2, market=True),
        'buy_option', ('SPY', '2027-03-19', 600.0, 'C', 2.0), dict(limit_price=None, market=True)),
    'buy_option: market, a put': (
        lambda h: h.buy_option('SPY', '2027-03-19', 540.0, 'P', 2, market=True),
        'buy_option', ('SPY', '2027-03-19', 540.0, 'P', 2.0), dict(limit_price=None, market=True)),
    'buy_option: limit, a put': (
        lambda h: h.buy_option('AAPL', '2027-01-15', 245.0, 'P', 5, limit_price=2.85),
        'buy_option', ('AAPL', '2027-01-15', 245.0, 'P', 5.0), dict(limit_price=2.85, market=False)),
    'sell_option: market, a call': (
        lambda h: h.sell_option('AAPL', '2027-01-15', 250.0, 'C', 3, market=True),
        'sell_option', ('AAPL', '2027-01-15', 250.0, 'C', 3.0), dict(limit_price=None, market=True)),
    'sell_option: limit, a call': (
        lambda h: h.sell_option('AAPL', '2027-01-15', 250.0, 'C', 3, limit_price=3.5),
        'sell_option', ('AAPL', '2027-01-15', 250.0, 'C', 3.0), dict(limit_price=3.5, market=False)),
    'sell_option: limit, a put': (
        lambda h: h.sell_option('AAPL', '2027-01-15', 245.0, 'P', 3, limit_price=2.0),
        'sell_option', ('AAPL', '2027-01-15', 245.0, 'P', 3.0), dict(limit_price=2.0, market=False)),
    'enable_strategy': (lambda h: h.enable_strategy('orb_googl'), 'enable_strategy', ('orb_googl',), {}),
    'disable_strategy': (lambda h: h.disable_strategy('orb_googl'), 'disable_strategy', ('orb_googl',), {}),
    # `strategies reload` is the operator's reload (owner decision 49): it says so to the SDK.
    'reload_strategies': (lambda h: h.reload_strategies(), 'reload_strategies', (), dict(recheck_arming=True)),
    'approve': (lambda h: h.approve(42), 'approve', (42,), dict(approver_key=None)),
    'reject': (lambda h: h.reject(42, reason='Changed thesis'), 'reject', (42,), dict(reason='Changed thesis')),
}


@pytest.mark.parametrize('mode', ['host', 'container'])
@pytest.mark.parametrize('case', ORDER_HELPERS)
def test_a_state_changing_helper_reaches_exactly_the_sdk_call_it_names(case, mode, monkeypatch):
    """Side, size and unit, price type, instrument hints and identifiers arrive as
    the caller gave them, and no OTHER state-changing call is made on the way."""
    invoke, name, args, kwargs = ORDER_HELPERS[case]
    # `strategies enable` asks the gauntlet store first; that gate is not this file's subject.
    monkeypatch.setattr(cli, '_gauntlet_enable_refusal', lambda strategy: None)
    monkeypatch.setattr(cli, '_gauntlet_edge_for_name', lambda strategy: None)
    sdk = _recording_sdk()
    helpers, fake = _helpers(sdk, mode)
    asyncio.run(invoke(helpers))
    changed = [call for call in sdk.calls if call.name in CAPABILITIES]
    assert [(call.name, call.args, call.kwargs) for call in changed] == [(name, args, kwargs)]
    assert len(fake.runs) == 1                          # one command per helper call


def test_propose_reaches_the_store_with_what_the_caller_named():
    """`propose` adds --market by default even beside a limit price; the CLI reads
    that pair as a LIMIT proposal (the opposite of what `buy` / `sell` make of it)."""
    sdk = _recording_sdk(propose=lambda **kw: (7, None, None), proposal_detail=lambda proposal_id: {})
    helpers, fake = _helpers(sdk)
    answer = asyncio.run(helpers.propose('BHP', 'BUY', limit_price=41.5, quantity=300, confidence=0.7,
                                         reasoning='breakout above the range', group='mining',
                                         exchange='ASX', currency='AUD'))
    (call,) = sdk.made('propose')
    sent = dict(call.kwargs)
    execution = sent.pop('execution')
    assert sent == dict(symbol='BHP', action='BUY', quantity=300.0, amount=None,
                        reasoning='breakout above the range', confidence=0.7, thesis='', source='manual',
                        sec_type='STK', exchange='ASX', currency='AUD', group='mining')
    assert (execution.order_type, execution.limit_price, execution.exit_type) == ('LIMIT', 41.5, 'NONE')
    assert answer['data']['proposal_id'] == 7 and answer['data']['order_type'] == 'LIMIT'
    assert [call.name for call in sdk.calls if call.name in CAPABILITIES] == ['propose']


_proposed_sizes = st.one_of(st.integers(min_value=1, max_value=2_000_000),
                            st.floats(min_value=1e-4, max_value=5e6, allow_nan=False, allow_infinity=False))


@settings(max_examples=100, deadline=None)
@given(action=st.sampled_from(['BUY', 'SELL']),
       symbol=st.sampled_from(['BHP', 'GOOGL', 'BRK B', '0700', 'EUR', 'wds']),
       # no size at all (the proposal is sized at approval), shares, or an amount of money
       size=st.one_of(st.just({}), st.fixed_dictionaries({'quantity': _proposed_sizes}),
                      st.fixed_dictionaries({'amount': _proposed_sizes})),
       limit_price=st.one_of(st.none(), st.floats(min_value=1e-4, max_value=1e6, allow_nan=False)),
       venue=st.sampled_from([('', ''), ('ASX', 'AUD'), ('SEHK', 'HKD'), ('', 'USD')]),
       confidence=st.sampled_from([0.0, 0.25, 0.7, 1.0]),
       said=st.fixed_dictionaries({}, optional={
           'reasoning': st.sampled_from(['breakout above the range', 'RSI 71 - fading', '- RSI 65\n- above its 200-day']),
           'thesis': st.sampled_from(['range-break', 'mean reversion']),
           'source': st.sampled_from(['llm', 'scanner']),
           'group': st.sampled_from(['mining', 'tech'])}),
       mode=st.sampled_from(['host', 'container']))
def test_whatever_is_proposed_is_what_the_sdk_is_asked_to_record(action, symbol, size, limit_price, venue,
                                                                 confidence, said, mode):
    """For EVERY proposal an agent names through the helper - both sides, with a size
    in either unit or none, at the market or at a limit, for a venue or none, with
    or without its reasoning, thesis, source and group, from the host and through
    the container: `MMR.propose` is asked once, for that side of that instrument,
    that size in that unit and that price type, with what was said about it, and
    the answer the agent gets names the same side. (A SELL recorded as a BUY is
    approved, by whoever reviews the list, as the opposite of what was decided.)"""
    exchange, currency = venue
    sdk = _recording_sdk(propose=lambda **kw: (7, None, None), proposal_detail=lambda proposal_id: {})
    helpers, fake = _helpers(sdk, mode)
    answer = asyncio.run(helpers.propose(symbol, action, limit_price=limit_price, confidence=confidence,
                                         exchange=exchange, currency=currency, **size, **said))
    (call,) = sdk.made('propose')
    sent = dict(call.kwargs)
    execution = sent.pop('execution')
    # A fraction of a share is said to the SDK, which refuses it for an opening.
    assert sent.pop('whole_shares', False) is (float(size.get('quantity', 0)) % 1 != 0)
    assert sent == dict(symbol=symbol, action=action, confidence=confidence, sec_type='STK', exchange=exchange,
                        currency=currency, reasoning=said.get('reasoning', ''), thesis=said.get('thesis', ''),
                        source=said.get('source', 'manual'), group=said.get('group', ''),
                        quantity=float(size['quantity']) if 'quantity' in size else None,
                        amount=float(size['amount']) if 'amount' in size else None)
    assert (execution.order_type, execution.limit_price) == (
        ('MARKET', None) if limit_price is None else ('LIMIT', float(limit_price)))
    assert (answer['data']['proposal_id'], answer['data']['action'], answer['data']['symbol']) == (7, action, symbol)
    assert [made.name for made in sdk.calls if made.name in CAPABILITIES] == ['propose'] and len(fake.runs) == 1


@pytest.mark.parametrize('action,held', [('BUY', 'F'), ('SELL', 'F'), ('BUY', 'BHP'), ('SELL', 'BHP')])
def test_the_proposal_that_is_recorded_is_for_the_side_that_was_named(desk, action, held):
    """The same, down to the proposal store, through the real `MMR.propose`: for a
    long (F) and a short (BHP) holding and both sides, what is PENDING afterwards
    is that side of that instrument at that limit - and proposing placed nothing."""
    helpers, fake = _helpers(desk.sdk)
    venue = dict(exchange='ASX', currency='AUD') if held == 'BHP' else {}
    answer = asyncio.run(helpers.propose(held, action, quantity=120, limit_price=41.5, reasoning='range break',
                                         **venue))
    stored = desk.proposals.get(answer['data']['proposal_id'])
    assert (stored.symbol, stored.action, stored.quantity, stored.status) == (held, action, 120.0, 'PENDING')
    assert (stored.execution.order_type, stored.execution.limit_price) == ('LIMIT', 41.5)
    assert answer['data']['action'] == action and len(fake.runs) == 1
    assert not {'place_order_simple', 'place_expressive_order', 'cancel_order', 'cancel_all'} & set(desk.rpc.names)


@functools.lru_cache(maxsize=None)
def _every_helper_called() -> dict:
    """helper name -> the commands it started (as harness Runs), each helper called
    once with its required arguments and its defaults. This runs while the module
    is IMPORTED - before any fixture - so it is the harness's, and sealed there:
    see `call_every_helper`."""
    return call_every_helper()


def _parsed(run):
    """The Namespace the real parser makes of a helper's command, or the usage error."""
    problem = io.StringIO()
    try:
        with contextlib.redirect_stderr(problem):
            return PARSER.parse_args(run.cli_argv)
    except SystemExit:
        pytest.fail(f'`mmr {" ".join(run.cli_argv)}` is refused by the parser: {problem.getvalue().strip()}')


@pytest.mark.parametrize('name', sorted(_every_helper_called()))
def test_every_helper_speaks_the_clis_language(name):
    """Every public helper, each called with its required arguments: every `mmr` command
    it starts is one the real parser accepts. A helper that sends a flag or a
    sub-command the CLI does not know hands the agent a usage error as its answer."""
    runs = _every_helper_called()[name]
    assert runs, 'the helper started nothing'
    for run in runs:
        if 'trader.mmr_cli' in run.argv:
            _parsed(run)
        else:
            assert name in ('exec_mode', 'ib_data_farms', 'strategy_provenance')      # the three that are not the CLI


def test_the_sweep_covers_the_whole_helper_class():
    """99 public helpers at the time of writing; the sweep walks the class, so a new
    one joins it by existing."""
    assert len(_every_helper_called()) >= 99
    assert {'buy', 'sell', 'approve', 'close_all_positions', 'resize_positions', 'cli'} <= set(_every_helper_called())


def test_the_state_changing_helpers_are_exactly_those_whose_command_changes_state():
    """The list that every "for every state-changing helper" table is checked
    against (budgets, verdicts), checked itself: a helper is on it exactly when the
    command it starts is one of the CLI's state-changing commands. A new helper that
    sends `protect`, `to-market` or `close` joins the list - and with it those
    tables - or this fails."""
    starts = {name: {command_of(run.cli_argv) for run in runs if 'trader.mmr_cli' in run.argv}
              for name, runs in _every_helper_called().items() if name != 'cli'}
    assert {name for name, commands in starts.items() if commands & STATE_CHANGING_COMMANDS} == STATE_CHANGING_HELPERS
    assert STATE_CHANGING_COMMANDS <= {(row.command, row.action) for row in cli_rows()}     # each is a real command
    assert starts['close_all_positions'] == {('close-all-positions', None)}
    assert starts['strategy_undeploy'] == {('strategies', 'undeploy')} and starts['portfolio'] == {('portfolio', None)}


def test_the_helper_never_deploys_an_auto_executing_strategy():
    """A deployment made through the helper is signal-only: `--auto-execute` is the
    operator's flag (and the gauntlet's), not the agent's."""
    module, fake = load_helpers()
    asyncio.run(module.MMRHelpers.strategy_deploy('orb_gld', conids=[51529211], paper_only=True,
                                                  module='strategies/opening_range_breakout.py',
                                                  class_name='OpeningRangeBreakout', params={'RANGE_MINUTES': 45}))
    argv = fake.last.cli_argv
    assert argv[:4] == ['--json', 'strategies', 'deploy', 'orb_gld']
    assert '--auto-execute' not in argv and '--paper-only' in argv
    assert PARSER.parse_args(argv).auto_execute is False


_SPELLS_A_FLAG = ['--market', '--all', '--quantity', '-q', '--limit', '--yes', '-momentum', '--approver-key']


@pytest.mark.parametrize('text', _SPELLS_A_FLAG)
def test_a_text_that_spells_a_flag_is_never_read_as_one(text):
    """What an agent says ABOUT an order - a reasoning, a thesis, the reason of a
    rejection - is text, often taken from what it read. Text that spells a flag
    must not become that flag: `reject(42, reason="--all")` rejects proposal 42 or
    nothing, never every pending proposal; a reasoning of `--market` does not
    change the price type of the proposal. (TODAY the parser refuses the whole
    command for such a word - the usage text comes back and nothing is recorded -
    which satisfies this; passing the text through would too.)"""
    pending = [SimpleNamespace(id=3, status='PENDING'), SimpleNamespace(id=4, status='PENDING')]
    proposals = SimpleNamespace(get=lambda proposal_id: None, query=lambda status=None: list(pending))
    sdk = RecordingSdk(_proposal_store=lambda: proposals, propose=lambda **kw: (7, None, None),
                       proposal_detail=lambda proposal_id: {})
    helpers, _ = _helpers(sdk)
    asyncio.run(helpers.reject(42, reason=text))
    asyncio.run(helpers.propose('BHP', 'BUY', quantity=300, limit_price=41.5, reasoning=text))
    asyncio.run(helpers.propose('BHP', 'SELL', amount=5000.0, thesis=text))
    assert [(call.args, call.kwargs) for call in sdk.made('reject')] in ([], [((42,), {'reason': text})])
    for call in sdk.made('propose'):
        said = call.kwargs['reasoning'] if call.kwargs['action'] == 'BUY' else call.kwargs['thesis']
        execution = call.kwargs['execution']
        assert said == text
        assert (call.kwargs['action'], call.kwargs['quantity'], call.kwargs['amount'], execution.order_type,
                execution.limit_price) in (('BUY', 300.0, None, 'LIMIT', 41.5), ('SELL', None, 5000.0, 'MARKET', None))
    assert {call.name for call in sdk.calls if call.name in CAPABILITIES} <= {'reject', 'propose'}


def test_today_a_one_word_text_that_begins_with_a_dash_costs_the_whole_command():
    """TODAY, and a finding rather than a defence: the helper hands the text to the
    parser as a separate word, so `propose(..., reasoning="-momentum")` is answered
    with the CLI's refusal and NOTHING is recorded - while "- RSI 65" (a blank
    in it) and "-" are taken as text."""
    sdk = _recording_sdk(propose=lambda **kw: (7, None, None), proposal_detail=lambda proposal_id: {})
    helpers, _ = _helpers(sdk)
    refused = asyncio.run(helpers.propose('BHP', 'BUY', quantity=300, reasoning='-momentum'))
    assert sdk.made('propose') == [] and refused == {
        'success': False, 'message': 'mmr propose: argument --reasoning: expected one argument'}
    for text in ('- RSI 65', '-'):
        asyncio.run(helpers.propose('BHP', 'BUY', quantity=300, reasoning=text))
    assert [call.kwargs['reasoning'] for call in sdk.made('propose')] == ['- RSI 65', '-']


def test_the_escape_hatch_splits_like_a_shell_and_keeps_a_quoted_argument_whole():
    module, fake = load_helpers()
    asyncio.run(module.MMRHelpers.cli('propose AMD BUY --limit 165 --reasoning "a b c"'))
    assert fake.last.cli_argv == ['propose', 'AMD', 'BUY', '--limit', '165', '--reasoning', 'a b c']


# --------------------------------------------------------------------------- the strategy roster

def test_the_deploy_helper_adds_the_entry_it_was_given_and_the_runtime_is_asked_to_load_it(desk):
    """`strategy_deploy` through the real handler, into a roster that already holds a
    strategy: one entry is added, with the name, module, class, bar size, history,
    universe and params the caller gave - never armed - the entry that was there is
    untouched, and the runtime is asked, once, to load the new roster."""
    helpers, fake = _helpers(desk.sdk)
    asyncio.run(helpers.strategy_deploy('smi_bhp', universe='portfolio', bar_size='5 mins', days=30, paper_only=True,
                                        module='strategies/smi_crossover.py', class_name='SMICrossOver',
                                        params={'SESSION_TZ': 'Australia/Sydney'}))
    kept, added = desk.roster_entries()
    assert kept['name'] == desk.deployed
    assert added == {'name': 'smi_bhp', 'module': 'strategies/smi_crossover.py', 'class_name': 'SMICrossOver',
                     'bar_size': '5 mins', 'historical_days_prior': 30, 'paper_only': True, 'universe': 'portfolio',
                     'params': {'SESSION_TZ': 'Australia/Sydney'}}
    assert desk.rpc.names == ['reload_strategies'] and len(fake.runs) == 1


def test_the_undeploy_helper_removes_the_strategy_it_names_and_no_other(desk):
    """`strategy_undeploy(name)`: that entry leaves the roster, the other stays, the
    runtime is asked to drop it and - when the runtime's snapshot no longer lists it
    - the agent is told it is gone. (Sent as `strategies deploy`, the helper would
    answer "already deployed" and remove nothing.)"""
    helpers, fake = _helpers(desk.sdk)
    asyncio.run(helpers.strategy_deploy('smi_bhp', universe='portfolio', module='strategies/smi_crossover.py',
                                        class_name='SMICrossOver'))
    desk.rpc.calls.clear()
    desk.rpc.answers['reload_strategies'] = lambda: SuccessFail.success(obj=[SimpleNamespace(name='smi_bhp')])
    answer = json.loads(asyncio.run(helpers.strategy_undeploy(desk.deployed)))
    assert [entry['name'] for entry in desk.roster_entries()] == ['smi_bhp']
    assert desk.rpc.names == ['reload_strategies']
    assert answer == {'success': True, 'message': f'Undeployed strategy: {desk.deployed}'}
    assert fake.last.cli_argv == ['--json', 'strategies', 'undeploy', desk.deployed]


def test_undeploying_a_name_that_is_not_in_the_roster_changes_nothing_and_says_so(desk):
    helpers, _ = _helpers(desk.sdk)
    answer = json.loads(asyncio.run(helpers.strategy_undeploy('orb_gld')))
    assert [entry['name'] for entry in desk.roster_entries()] == [desk.deployed]
    assert answer['success'] is False and 'orb_gld' in answer['message'] and desk.rpc.names == []


# --------------------------------------------------------------------------- what a helper reads back

def _printing(stdout: str, stderr: str = '', status: int = 0):
    return lambda run: subprocess.CompletedProcess(run.argv, status, stdout=stdout, stderr=stderr)


_UV_NOISE = ('warning: `VIRTUAL_ENV=/opt/other` does not match the project environment path `.venv`\n'
             'Resolved 211 packages in 4ms\n')


def test_a_json_helper_reads_its_document_from_stdout_whatever_is_on_stderr():
    """uv, logging and Rich warnings go to stderr; the document is stdout alone. Read
    together they are not JSON, and the agent would be handed "Failed to parse JSON"
    for a command that worked."""
    document = {'data': [{'symbol': 'BHP', 'position': -34.0}], 'title': 'Portfolio'}
    module, _ = load_helpers(respond=_printing(json.dumps(document) + '\n', _UV_NOISE))
    assert asyncio.run(module.MMRHelpers.portfolio()) == document
    assert json.loads(asyncio.run(module.MMRHelpers.strategy_undeploy('orb_gld'))) == document


def test_a_json_helper_hands_back_the_text_when_there_is_no_document():
    """Not JSON on stdout: the text is handed back under an error - stdout's when
    there is any, else what was on stderr - and never an empty success."""
    module, _ = load_helpers(respond=_printing('usage: mmr [-h] ...\n', _UV_NOISE, status=2))
    assert asyncio.run(module.MMRHelpers.portfolio()) == {
        'data': 'usage: mmr [-h] ...', 'title': None, 'error': 'Failed to parse JSON'}
    module, _ = load_helpers(respond=_printing('', 'Traceback (most recent call last):\n  ...\n', status=1))
    assert asyncio.run(module.MMRHelpers.portfolio()) == {
        'data': 'Traceback (most recent call last):\n  ...', 'title': None, 'error': 'Failed to parse JSON'}


def test_a_text_helper_hands_back_everything_the_command_printed_without_colour_codes():
    module, _ = load_helpers(respond=_printing('\x1b[32mCancelled order 12345\x1b[0m\n', 'note: 1 working exit left\n'))
    assert asyncio.run(module.MMRHelpers.cancel(12345)) == 'Cancelled order 12345\nnote: 1 working exit left'


# --------------------------------------------------------------------------- liquidation (BUG-65)

BOOK = [
    Holding('F', 9599491, 100.0, price=11.2, daily_pnl=14.0),
    Holding('BHP', 4036812, -34.0, currency='AUD', exchange='ASX', primary='ASX', price=41.6, daily_pnl=-3.0),
    Holding('WDS', 122614856, 0.0, currency='AUD', exchange='ASX', primary='ASX', price=24.1),   # flat: nothing to close
    Holding('GOOGL', 208813719, 7.5, price=171.3, daily_pnl=2.0),                               # a fractional holding
]
CLOSES = {SentOrder(9599491, 'F', 'SELL', 100.0, True, None),
          SentOrder(4036812, 'BHP', 'BUY', 34.0, True, None),
          SentOrder(208813719, 'GOOGL', 'SELL', 7.5, True, None)}


def _typed_failure(result) -> bool:
    """A failure the caller can branch on without reading prose: something that is
    not text and says, in a field, that it did not succeed."""
    if isinstance(result, str):
        return False
    flag = (result.get('success', result.get('ok')) if isinstance(result, dict)
            else getattr(result, 'success', getattr(result, 'ok', None)))
    return flag is False


@BUG_65
@pytest.mark.parametrize('mode', ['host', 'container'])
def test_the_liquidation_helper_flattens_the_book_or_fails_in_a_way_code_can_test(mode):
    """`await MMRHelpers.close_all_positions()` with a long, a short on another
    exchange in another currency, a fractional holding and a flat row: afterwards a
    close was requested for every non-zero position - its own conId, the reducing
    side, the size held - after the working orders were cancelled; or the caller
    holds a failure it can test without parsing text."""
    rpc = AccountRpc(BOOK)
    helpers, _ = _helpers(sdk_over(rpc), mode)
    try:
        result = asyncio.run(helpers.close_all_positions())
    except Exception:
        return                                           # raising is a failure nobody can mistake for success
    flattened = set(rpc.orders) == CLOSES and len(rpc.orders) == len(CLOSES) and len(rpc.made('cancel_all')) == 1
    assert flattened or _typed_failure(result), f'placed {rpc.orders}; returned {result!r}'


@pytest.mark.parametrize('mode', ['host', 'container'])
def test_the_liquidation_helper_never_cancels_the_stops_of_positions_it_leaves_open(mode):
    """What holds today and must keep holding whatever is done about BUG-65: the
    working orders (protective stops among them) are cancelled only if every
    position is then closed. A helper that cancelled and closed nothing would leave
    the whole book unprotected."""
    rpc = AccountRpc(BOOK)
    helpers, fake = _helpers(sdk_over(rpc), mode)
    asyncio.run(helpers.close_all_positions())
    assert fake.last.cli_argv[0] == 'close-all-positions'            # the command that closes, not one that only cancels
    if rpc.made('cancel_all'):
        assert set(rpc.orders) == CLOSES
    cancels = [index for index, name in enumerate(rpc.names) if name == 'cancel_all']
    orders = [index for index, name in enumerate(rpc.names) if name == 'place_order_simple']
    assert not orders or (cancels and max(cancels) < min(orders))


def test_the_same_cli_flattens_the_book_when_it_is_told_yes():
    """The control for the xfail above, through the same subprocess layer: the
    escape hatch with --yes cancels once, then closes every non-zero position on
    the reducing side."""
    rpc = AccountRpc(BOOK)
    helpers, _ = _helpers(sdk_over(rpc))
    text = asyncio.run(helpers.cli('close-all-positions --yes'))
    assert set(rpc.orders) == CLOSES and len(rpc.orders) == 3 and len(rpc.made('cancel_all')) == 1
    assert rpc.names.index('cancel_all') < rpc.names.index('place_order_simple')
    assert all(call.kwargs['skip_risk_gate'] is True for call in rpc.made('place_order_simple'))
    assert text.count(': submitted') == 3


def test_today_the_liquidation_reports_each_close_on_a_line_of_its_own():
    """TODAY's wording, pinned here and not in the spec (which only asks that the
    server's reason for a refused close reaches the caller): one line per position,
    `Close <symbol>: submitted`, or `Close <symbol>: failed` with the reason."""
    rpc = AccountRpc(BOOK, refuses={4036812})
    result = run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))
    assert [result.flat.count(f'Close {symbol}: submitted') for symbol in ('F', 'BHP', 'GOOGL')] == [1, 0, 1]
    assert [result.flat.count(f'Close {symbol}: failed') for symbol in ('F', 'BHP', 'GOOGL')] == [0, 1, 0]
    assert f'Close BHP: failed — {rpc.refusals[4036812]}' in result.flat
    assert 'All open orders cancelled' in result.flat and result.returncode == 1


def _size_listed_for(symbol: str, held: float) -> float:
    """The size on ``symbol``'s line of the list close-all-positions prints before it
    asks - however the number is written. A dry run prints the same list and sends
    nothing."""
    rpc = AccountRpc([Holding(symbol, 500001, held, currency='AUD', exchange='ASX', primary='ASX', price=24.1)])
    result = run_mmr(['close-all-positions', '--dry-run'], sdk_over(rpc))
    assert rpc.orders == [] and rpc.made('cancel_all') == []
    (listed,) = re.findall(rf'{symbol}: ([0-9.]+) shares', result.flat)
    return float(listed)


@pytest.mark.parametrize('held', [100.0, -340.0])
def test_the_liquidation_lists_a_whole_size_as_the_size_it_will_close(held):
    assert _size_listed_for('WDS', held) == abs(held)


# NEW-WP-29-2 (registered as BUG-135, repaired): the list close-all-positions prints before it asks for
# consent rounded every size to a whole number of shares (f'{abs(pos):.0f}', half to even) - 7.5 held was
# listed as '8 shares', 2.5 as '2 shares' and 0.4 as '0 shares' - while the orders it then sent were for
# 7.5, 2.5 and 0.4.
@pytest.mark.parametrize('held', [7.5, 2.5, -0.4])
def test_the_liquidation_lists_a_fractional_size_as_the_size_it_will_close(held):
    """What the operator is shown, and asked to say yes to, is what is then sent. For
    a whole number of shares it always was (above); a fractional holding was
    listed rounded - to the nearest even on a half - and one of less than half a
    share as "0 shares"."""
    assert _size_listed_for('WDS', held) == abs(held)


@pytest.mark.parametrize('held, listed', [
    (12345.67, '12345.67'), (1234567.0, '1234567'), (-1e22, '10000000000000000000000'),
    (0.30000000000000004, '0.30000000000000004'), (33.333333333333336, '33.333333333333336'),
    (2e-9, '0.000000002'), (100.0, '100'), (1200.0, '1200')])
def test_the_liquidation_lists_a_size_with_every_digit_and_no_exponent(held, listed):
    """Not the six significant digits of ``:g`` (12345.67 would read 12345.7 and
    1,234,567 would read 1.23457e+06), and not a fixed number of places (two
    billionths of a coin would read 0): the digits of the number itself."""
    rpc = AccountRpc([Holding('WDS', 500001, held, currency='AUD', exchange='ASX', primary='ASX', price=24.1)])
    result = run_mmr(['close-all-positions', '--dry-run'], sdk_over(rpc))
    assert f'WDS: {listed} shares ({"LONG" if held > 0 else "SHORT"})' in result.flat


@settings(max_examples=150, deadline=None)
@given(held=st.floats(allow_nan=False, allow_infinity=False).filter(lambda size: size != 0))
def test_whatever_is_held_the_size_the_liquidation_lists_is_the_size_it_sends(held):
    """For ALL finite sizes: the list, read back as a number, is the quantity of
    the order `close-all-positions --yes` then sends for that position - the
    same digits, never an exponent."""
    listed = cli._size_in_full(held)
    assert re.fullmatch(r'[0-9]+(\.[0-9]*[1-9])?', listed), listed
    rpc = AccountRpc([Holding('WDS', 500001, held, currency='AUD', exchange='ASX', primary='ASX', price=24.1)])
    result = run_mmr(['close-all-positions', '--yes'], sdk_over(rpc))
    assert f'WDS: {listed} shares' in result.flat
    assert [order.quantity for order in rpc.orders] == [float(listed)] == [abs(held)]


@pytest.mark.parametrize('size', [float('nan'), float('inf'), float('-inf'), 7, True, Decimal('7.5'),
                                  Decimal('NaN'), Fraction(15, 2), np.float64(7.5), np.float32(0.5), np.int64(-3),
                                  Decimal('1e400')],
                         ids=repr)
def test_listing_a_size_never_raises_where_the_old_rounding_did_not(size):
    """The list is printed before the cancel-all and the closes: a size the old
    ``:.0f`` could print must not end the liquidation there. One that is not a
    finite number, or cannot be read as one, is printed as it always was."""
    before = f'{abs(size):.0f}'
    listed = cli._size_in_full(size)
    try:
        readable = math.isfinite(float(abs(size)))
    except (OverflowError, ValueError):
        readable = False
    assert (float(listed) == float(abs(size))) if readable else (listed == before)


PLAN = {'current_total': 5293.0, 'target_total': 4000.0, 'scale_factor': 0.7557,
        'adjustments': [{'symbol': 'F', 'conId': 9599491, 'current_qty': 100.0, 'target_qty': 75.0,
                         'delta_qty': -25.0, 'action': 'SELL', 'current_value': 1120.0, 'target_value': 840.0,
                         'associated_orders': []},
                        {'symbol': 'GOOGL', 'conId': 208813719, 'current_qty': 7.5, 'target_qty': 5.0,
                         'delta_qty': -2.5, 'action': 'SELL', 'current_value': 1284.75, 'target_value': 856.5,
                         'associated_orders': []}]}


def _resizing_sdk() -> RecordingSdk:
    return _recording_sdk(compute_resize_plan=lambda max_bound=None, min_bound=None: PLAN,
                          execute_resize_plan=lambda plan: {'successes': ['F', 'GOOGL'], 'failures': [],
                                                            'warnings': []})


@BUG_65
@pytest.mark.parametrize('mode', ['host', 'container'])
def test_the_resize_helper_executes_the_plan_or_fails_in_a_way_code_can_test(mode):
    sdk = _resizing_sdk()
    helpers, _ = _helpers(sdk, mode)
    result = asyncio.run(helpers.resize_positions(max_bound=4000.0))
    executed = [call.args for call in sdk.made('execute_resize_plan')] == [(PLAN,)]
    assert executed or _typed_failure(result), f'returned {result!r}'


@pytest.mark.parametrize('dry_run', [True, False])
def test_the_resize_helper_says_dry_run_only_when_asked(dry_run):
    """`dry_run` is the caller's: forcing it would make every resize a preview, and
    dropping it would execute one the caller only wanted to see."""
    sdk = _resizing_sdk()
    helpers, fake = _helpers(sdk)
    text = asyncio.run(helpers.resize_positions(max_bound=4000.0, min_bound=3000.0, dry_run=dry_run))
    argv = fake.last.cli_argv
    assert argv[:5] == ['resize-positions', '--max-bound', '4000.0', '--min-bound', '3000.0']
    assert ('--dry-run' in argv) is dry_run
    assert sdk.made('compute_resize_plan')[0].kwargs == dict(max_bound=4000.0, min_bound=3000.0)
    assert ('Dry run' in text) is dry_run
    if dry_run:
        assert sdk.made('execute_resize_plan') == []


def _confirming_commands() -> set:
    """The CLI commands whose handler asks `_confirm` before it acts - read from the
    source: the functions that call `_confirm`, and the commands dispatch sends to
    each."""
    tree = ast.parse(inspect.getsource(cli))
    confirming = {node.name for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)
                  and any(isinstance(inner, ast.Call) and isinstance(inner.func, ast.Name)
                          and inner.func.id == '_confirm' for inner in ast.walk(node))}
    dispatch = next(node for node in ast.walk(tree)
                    if isinstance(node, ast.FunctionDef) and node.name == '_dispatch')
    commands = set()
    for branch in ast.walk(dispatch):
        if not isinstance(branch, ast.If) or not isinstance(branch.test, ast.Compare):
            continue
        calls = {inner.func.id for statement in branch.body for inner in ast.walk(statement)
                 if isinstance(inner, ast.Call) and isinstance(inner.func, ast.Name)}
        if calls & confirming:
            commands |= {constant.value for constant in ast.walk(branch.test)
                         if isinstance(constant, ast.Constant) and isinstance(constant.value, str)}
    return commands


def test_the_commands_that_ask_for_confirmation_are_the_three_destructive_ones():
    assert _confirming_commands() == {'close', 'c', 'close-all-positions', 'resize-positions', 'resize'}


@BUG_65
def test_a_helper_that_drives_a_confirming_command_says_yes():
    """Structural: a helper cannot answer a prompt (the CLI will not read one from a
    pipe), so every helper whose command asks for confirmation must pass --yes -
    unless the caller only asked for a dry run. Judged on the argv every helper
    really builds."""
    confirming = _confirming_commands()
    silent = sorted(
        name for name, runs in _every_helper_called().items() if name != 'cli'
        for run in runs if 'trader.mmr_cli' in run.argv
        for args in [_parsed(run)]
        if args.command in confirming and not getattr(args, 'dry_run', False) and not args.yes)
    assert silent == []


# --------------------------------------------------------------------------- market AND limit, layer by layer (BUG-77)

def test_today_the_helper_sends_both_flags_for_market_plus_limit():
    """TODAY (BUG-77; the refusing layer is owner decision 22): nothing in the helper
    notices the contradiction."""
    module, fake = load_helpers()
    asyncio.run(module.MMRHelpers.buy('AMD', market=True, limit_price=90, quantity=10))
    asyncio.run(module.MMRHelpers.sell('AMD', market=True, limit_price=90, quantity=10))
    assert fake.runs[0].cli_argv == ['buy', 'AMD', '--market', '--limit', '90', '--quantity', '10']
    assert fake.runs[1].cli_argv == ['sell', 'AMD', '--market', '--limit', '90', '--quantity', '10']


@pytest.mark.parametrize('side', ['buy', 'sell'])
def test_today_the_cli_passes_both_flags_to_the_sdk(side):
    """TODAY: the parser accepts the pair and dispatch hands both to MMR.buy / sell."""
    sdk = _recording_sdk()
    run_mmr([side, 'AMD', '--market', '--limit', '90', '--quantity', '10'], sdk)
    (call,) = sdk.made(side)
    assert call.kwargs['market'] is True and call.kwargs['limit_price'] == 90.0 and call.kwargs['quantity'] == 10.0


@pytest.mark.parametrize('side,action', [('buy', 'BUY'), ('sell', 'SELL')])
def test_today_the_sdk_puts_both_on_the_wire(side, action):
    """TODAY: MMR.buy / sell sends market_order=True together with the limit price."""
    from ib_async import Contract
    rpc = RecordingRpc(place_order_simple=lambda **order: SuccessFail.success())
    sdk = sdk_over(rpc)
    sdk._resolve_contract = lambda symbol, **hints: Contract(conId=4391, symbol=symbol, secType='STK',
                                                             exchange='SMART', primaryExchange='NASDAQ', currency='USD')
    getattr(sdk, side)('AMD', quantity=10, limit_price=90.0, market=True)
    (call,) = rpc.made('place_order_simple')
    assert call.kwargs['action'] == action
    assert call.kwargs['market_order'] is True and call.kwargs['limit_price'] == 90.0


def _built(limit_price, market_order: bool, action: str = 'BUY'):
    """The order the server's simple-order builder makes of (limit, market)."""
    from ib_async import Stock
    from trader.common.ib_compat import new_ticker
    from trader.objects import Action
    from trader.trading.executioner import TradeExecutioner
    contract = Stock('AMD', 'SMART', 'USD')
    contract.conId = 4391
    tick = new_ticker(contract, bid=99.9, ask=100.1, last=100.0)
    shell = SimpleNamespace(trader=SimpleNamespace(ib_account='DU1234567'))
    pair = TradeExecutioner.helper_create_order(shell, contract, Action[action], tick, None, 10, limit_price,
                                                market_order, 0.0, 'global')
    return pair.order


@pytest.mark.parametrize('action', ['BUY', 'SELL'])
def test_today_the_order_builder_makes_a_market_order_of_the_pair(action):
    """TODAY: with both, `market_order` wins - the order is MKT and the 90.00 the
    caller stated is on no order at all. (Alone, each flag builds what it says.)"""
    both = _built(90.0, True, action)
    assert both.orderType == 'MKT' and not both.lmtPrice and both.action == action
    assert float(both.totalQuantity) == 10.0
    market_only, limit_only = _built(None, True, action), _built(90.0, False, action)
    assert market_only.orderType == 'MKT' and not market_only.lmtPrice
    assert limit_only.orderType == 'LMT' and float(limit_only.lmtPrice) == 90.0


def test_today_a_quantity_and_an_amount_together_both_reach_the_sdk_and_the_quantity_is_what_is_built():
    """TODAY, the size's twin of that pair (not registered as a defect; it belongs to
    the same decision): shares AND an amount of money are both sent on, and the
    builder sizes by the quantity - the amount the caller stated bounds nothing."""
    sdk = _recording_sdk()
    helpers, fake = _helpers(sdk)
    asyncio.run(helpers.buy('AMD', market=True, quantity=10, amount=500.0))
    assert fake.last.cli_argv == ['buy', 'AMD', '--market', '--quantity', '10', '--amount', '500.0']
    (call,) = sdk.made('buy')
    assert call.kwargs['quantity'] == 10.0 and call.kwargs['amount'] == 500.0
    from ib_async import Stock
    from trader.common.ib_compat import new_ticker
    from trader.objects import Action
    from trader.trading.executioner import TradeExecutioner
    contract = Stock('AMD', 'SMART', 'USD')
    contract.conId = 4391
    order = TradeExecutioner.helper_create_order(
        SimpleNamespace(trader=SimpleNamespace(ib_account='DU1234567')), contract, Action.BUY,
        new_ticker(contract, bid=99.9, ask=100.1, last=100.0), 500.0, 10, None, True, 0.0, 'global').order
    assert float(order.totalQuantity) == 10.0             # 10 shares at ~100: twice the 500 that was named


def test_today_propose_reads_the_same_pair_as_a_limit():
    """TODAY: the same two flags on `propose` mean LIMIT - two commands, two readings."""
    sdk = _recording_sdk(propose=lambda **kw: (7, None, None), proposal_detail=lambda proposal_id: {})
    result = run_mmr(['--json', 'propose', 'AMD', 'BUY', '--market', '--limit', '90', '--quantity', '10'], sdk)
    execution = sdk.made('propose')[0].kwargs['execution']
    assert (execution.order_type, execution.limit_price) == ('LIMIT', 90.0)
    assert json.loads(result.stdout)['data']['order_type'] == 'LIMIT'
