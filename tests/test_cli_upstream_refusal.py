"""The CLI refuses commands on one cached status flag. (G105, X08-D44)

Before a listed command runs, the CLI asks ``MMR.check_ib_upstream()`` - which
reads ``ib_upstream_connected`` from one ``get_status`` RPC - and, when that says
the gateway has lost IBKR, prints "IB Gateway is not connected to IBKR servers"
and sends NOTHING. The list includes the commands that only reduce risk: `close`,
`cancel`, `cancel-all`, `protect`.

The flag follows IB's 1100 / 1101 / 1102 messages and the local socket. On
2026-12-09 it read healthy for five minutes while the gateway could not reach
IBKR, and it can equally read "lost" while orders would go through. Whether an
EXIT may be refused in the client on it is the owner's (decision 22); until then
this file pins, by name, what happens today in both directions - neither was
asserted anywhere: a check that never fires, one that always fires, and exits or
`approve` dropped from the list all passed every test.

Every row of the real parser is run through the real ``main()`` with the flag down
and with it up. The handlers and the SDK are recorders, so "the command was sent
on" is observable and nothing is done.
"""
from __future__ import annotations

import ast
import inspect
import json
import textwrap

import pytest

import trader.mmr_cli as cli
from agent_surface_harness import (RecordingRpc, RecordingSdk, cli_rows, handlers_recorded,  # noqa: F401 (fixtures)
                                   no_role_from_the_shell, nothing_leaves_the_process, run_mmr, sdk_over)

LOST = 'IB session lost (1100): connectivity between IB and Trader Workstation has been lost'
REFUSAL = 'IB Gateway is not connected to IBKR servers'

# TODAY's list, written out: the commands that are refused in the client when the
# flag is down. Note what is on it (the four risk reducers) and what is not:
# `close-all-positions`, `to-market`, and the aliases `c`, `resize` and `w` of
# three commands that are.
REFUSED_IN_THE_CLIENT_TODAY = frozenset({
    'portfolio', 'p', 'positions', 'pos', 'orders', 'trades', 'account',
    'buy', 'sell', 'cancel', 'cancel-all', 'close', 'protect',
    'snapshot', 'snap', 'snapshot-batch', 'recent', 'glance', 'depth', 'resolve',
    'listen', 'watch', 'scan',
    'approve',
    'resize-positions',
    'portfolio-risk', 'prisk', 'portfolio-snapshot', 'psnap', 'portfolio-diff', 'pdiff',
    'reconcile',
})
_ANSWERED_BEFORE_ANY_CHECK = frozenset({'help', 'h', '?', 'exit', 'quit', 'q'})
ROWS = [row for row in cli_rows() if row.command not in _ANSWERED_BEFORE_ANY_CHECK]

DECISION_22 = pytest.mark.xfail(strict=True, reason=(
    'decision needed: 22 - client-side refusal of risk-reducing commands on a cached flag: close, cancel, '
    'cancel-all and protect are refused in the client when ib_upstream_connected reads false'))


@pytest.fixture(autouse=True)
def _snapshots_are_asked_of_ib(monkeypatch):
    """`snapshot X` with no --source follows the configured default, which this
    module reads from the developer's own trader.yaml at import. Pin it."""
    monkeypatch.setattr(cli, '_DEFAULT_DATA_SOURCE', 'ib')


def _run(argv, flag):
    sdk = RecordingSdk(check_ib_upstream=flag)
    with handlers_recorded() as handlers:
        result = run_mmr(list(argv), sdk)
    return result, sdk, handlers


def test_the_list_in_the_source_is_todays():
    """The set literal dispatch tests membership of, read from the source."""
    tree = ast.parse(textwrap.dedent(inspect.getsource(cli._dispatch)))
    (listed,) = [node.value for node in ast.walk(tree) if isinstance(node, ast.Assign)
                 and any(isinstance(target, ast.Name) and target.id == '_ib_commands' for target in node.targets)]
    assert set(ast.literal_eval(listed)) == REFUSED_IN_THE_CLIENT_TODAY


@pytest.mark.parametrize('row', ROWS, ids=lambda row: row.label)
def test_with_the_flag_down_a_listed_command_is_refused_before_anything_is_sent_and_no_other_is(row):
    """Exhaustive over the parser. Listed: the refusal names the gateway and repeats
    the reason, the exit status is 1, and neither a handler nor the SDK is reached.
    Not listed: the flag is not even read."""
    result, sdk, handlers = _run(row.argv, LOST)
    if row.command in REFUSED_IN_THE_CLIENT_TODAY:
        assert REFUSAL in result.flat and '1100' in result.flat
        assert handlers == [] and sdk.acted == []
        assert len(sdk.made('check_ib_upstream')) == 1 and result.returncode == 1
    else:
        assert REFUSAL not in result.flat and sdk.made('check_ib_upstream') == []
        assert handlers or sdk.acted, 'the command went nowhere'


@pytest.mark.parametrize('row', ROWS, ids=lambda row: row.label)
def test_with_the_flag_up_no_command_is_refused(row):
    """The other direction: a healthy flag refuses nothing, and a listed command is
    sent on after asking once."""
    result, sdk, handlers = _run(row.argv, None)
    assert REFUSAL not in result.flat
    assert handlers or sdk.acted, 'the command went nowhere'
    assert len(sdk.made('check_ib_upstream')) == (1 if row.command in REFUSED_IN_THE_CLIENT_TODAY else 0)


@pytest.mark.parametrize('argv,capability', [
    (['buy', 'BHP', '--market', '--quantity', '300', '--exchange', 'ASX', '--currency', 'AUD'], 'buy'),
    (['sell', 'BHP', '--limit', '44', '--quantity', '300'], 'sell'),
    (['approve', '3'], '_handle_approve'),
    (['cancel', '12'], 'cancel'),
    (['cancel-all'], 'cancel_all'),
    (['close', 'BHP', '--yes'], '_handle_close'),
    (['protect', 'BHP', '--stop', '39.5'], '_handle_protect'),
    (['resize-positions', '--max-bound', '500000', '--yes'], '_handle_resize_positions'),
], ids=lambda value: value if isinstance(value, str) else ' '.join(value[:2]))
def test_today_the_order_commands_are_refused_in_the_client_when_the_flag_is_down(argv, capability):
    """TODAY, by name, with the argv a person types: opens, the approval, and the four
    commands that only reduce risk. With the flag up each reaches its work."""
    down, sdk, handlers = _run(argv, LOST)
    assert REFUSAL in down.flat and handlers == [] and sdk.acted == [] and down.returncode == 1
    up, sdk, handlers = _run(argv, None)
    assert REFUSAL not in up.flat and capability in handlers + sdk.names


@pytest.mark.parametrize('argv,capability', [
    (['close-all-positions', '--yes'], '_handle_close_all'),
    (['to-market', '36'], 'to_market'),
    (['c', 'BHP', '--yes'], '_handle_close'),
    (['resize', '--max-bound', '500000', '--yes'], '_handle_resize_positions'),
], ids=lambda value: value if isinstance(value, str) else ' '.join(value[:2]))
def test_today_these_go_to_the_server_whatever_the_flag_says(argv, capability):
    """TODAY, by name: the liquidation command and `to-market` are not on the list,
    and neither are the aliases `c` (close) and `resize` (resize-positions) of two
    commands that are - `close F` is refused here while `c F` is sent."""
    down, sdk, handlers = _run(argv, LOST)
    assert REFUSAL not in down.flat and capability in handlers + sdk.names
    assert sdk.made('check_ib_upstream') == []


def test_in_json_mode_the_refusal_is_one_document():
    result, sdk, _ = _run(['--json', 'buy', 'BHP', '--market', '--quantity', '300'], LOST)
    document = json.loads(result.stdout)
    assert document['success'] is False and document['error'] is True
    assert document['message'].startswith(REFUSAL) and '1100' in document['message'] and document['hint']
    assert sdk.acted == [] and result.returncode == 1


@pytest.mark.parametrize('argv,asked_of_ib', [
    (['snapshot', 'BHP'], False),                                              # the configured default: a vendor
    (['snapshot', 'BHP', '--source', 'twelvedata'], False),
    (['snapshot-batch', 'AAPL', 'MSFT'], False),
    (['snapshot', 'BHP', '--source', 'ib'], True),
    (['snapshot', 'BHP', '--exchange', 'ASX', '--currency', 'AUD'], True),     # a venue hint means IB
], ids=lambda value: ' '.join(value) if isinstance(value, list) else str(value))
def test_a_quote_asked_of_a_vendor_does_not_need_the_gateway(monkeypatch, argv, asked_of_ib):
    monkeypatch.setattr(cli, '_DEFAULT_DATA_SOURCE', 'twelvedata')            # the shipped default
    result, sdk, _ = _run(argv, LOST)
    assert (REFUSAL in result.flat) is asked_of_ib
    assert bool(sdk.acted) is not asked_of_ib


@pytest.mark.parametrize('argv', [
    pytest.param(['cancel', '12'], marks=DECISION_22),
    pytest.param(['cancel-all'], marks=DECISION_22),
    pytest.param(['close', 'BHP', '--yes'], marks=DECISION_22),
    pytest.param(['protect', 'BHP', '--stop', '39.5'], marks=DECISION_22),
    ['close-all-positions', '--yes'],
    ['c', 'BHP', '--yes'],
], ids=lambda argv: ' '.join(argv[:2]))
def test_a_command_that_only_reduces_risk_is_never_refused_on_a_cached_flag(argv):
    """The statement the owner has to decide (22): a cancel, a close or a stop is sent
    and the SERVER answers - it knows whether the socket is up, and an exit sent
    while it is down is answered REJECTED there. The flag is one cached reading;
    refusing an exit on it is refusing an exit."""
    result, sdk, handlers = _run(argv, LOST)
    assert REFUSAL not in result.flat
    assert handlers or sdk.acted


# --------------------------------------------------------------------------- the SDK's reading of the flag

def _check(get_status):
    rpc = RecordingRpc(get_status=get_status)
    return sdk_over(rpc).check_ib_upstream(), rpc


def _unanswered():
    raise TimeoutError('RPC get_status timed out after 30s')


@pytest.mark.parametrize('status,expected', [
    ({'ib_upstream_connected': False, 'ib_upstream_error': LOST}, LOST),
    ({'ib_upstream_connected': False, 'ib_upstream_error': LOST, 'ib_connected': True}, LOST),
    ({'ib_upstream_connected': False}, REFUSAL),                # no reason recorded: a default one, never nothing
    ({'ib_upstream_connected': True}, None),
    ({'ib_upstream_connected': True, 'ib_upstream_error': 'a stale reason'}, None),
    ({}, None),                                                 # TODAY: a status without the flag is healthy
    ({'ib_connected': False}, None),                            # TODAY: only this one key is read
], ids=['down with a reason', 'down, socket up', 'down without a reason', 'up', 'up with a stale reason',
        'flag absent', 'another key'])
def test_the_sdk_reports_a_loss_exactly_when_the_flag_says_so(status, expected):
    answer, rpc = _check(lambda: dict(status))
    assert answer == expected
    assert rpc.names == ['get_status']                          # one read; nothing else is consulted


def test_today_a_status_that_cannot_be_read_is_not_a_loss():
    """TODAY: when the status RPC itself fails the check passes - the command goes
    on and the server (or the next RPC's own error) answers."""
    answer, _ = _check(_unanswered)
    assert answer is None


# --- what is said to do about it (2026-12-31) ----------------------------------------------------------------------------------------
# The internet of the machine was gone. Every command said "Restart IB Gateway: docker compose restart ib-gateway"; `mmr status` said it
# too, and two lines further down that a restart, also one made by hand, could not log in.

def _said(argv, flag, **answers):
    sdk = RecordingSdk(check_ib_upstream=flag, **answers)
    return run_mmr(list(argv), sdk), {call.name for call in sdk.acted}


@pytest.mark.parametrize('argv', [('glance', 'KR'), ('market-hours', 'KR'), ('fees', '--proposal', '7')])
def test_the_internet_is_asked_about_before_a_restart_is_named(argv):
    """The last two waited half a minute and ten seconds for an answer of IB that could not come."""
    result, asked_of_the_sdk = _said(argv, LOST)
    assert REFUSAL in result.flat
    assert result.flat.index('Is the internet there?') < result.flat.index('docker compose restart ib-gateway')
    assert result.returncode == 1 and not asked_of_the_sdk & {'trading_hours', 'fee_preview_of', 'glance'}
    document = json.loads(_said(('--json', *argv), LOST)[0].stdout)
    assert document['error'] is True and document['hint'].startswith('Is the internet there?')


def test_a_called_llm_is_told_to_end_its_call_and_its_runner_that_nothing_was_sent(monkeypatch):
    """It would wait for it, call by call, until its time was over."""
    person = json.loads(_said(('--json', 'close', 'F', '--yes'), LOST)[0].stdout)
    monkeypatch.setenv('MMR_TRIGGER_CALL', '1')
    called = json.loads(_said(('--json', 'close', 'F', '--yes'), LOST)[0].stdout)
    assert person['cut_off'] is called['cut_off'] is True and 'You are called again' in called['hint'] and 'You are called again' not in person['hint']


@pytest.mark.parametrize('argv, asked', [(('market-hours', '--sessions'), None), (('fees', '11'), 'order_fees'), (('market-hours', 'KR'), 'trading_hours')])
def test_what_does_not_need_ibkr_is_answered_without_it(argv, asked):
    result, asked_of_the_sdk = _said(argv, None if asked == 'trading_hours' else LOST)
    assert REFUSAL not in result.flat and (asked is None or asked in asked_of_the_sdk)


@pytest.mark.parametrize('said, code', [({'fee': 2.87, 'currency': 'CAD'}, 0), ({'why': 'TimeoutError: no reply'}, 1)])
def test_a_fee_that_is_not_known_is_no_success(said, code):
    assert _said(('fees', '--proposal', '7'), None, fee_preview_of=said)[0].returncode == code
