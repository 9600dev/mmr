"""Every `mmr ...` command a message tells the operator to run exists.

When the system refuses something it usually says what to do next, as a
command in backticks: "inspect them with `mmr reservations`", "resolve it with
`mmr strategies resolve-intent ... --attest`". At that moment the operator has
a blocked open or a deferred exit in front of them; an instruction that cannot
be typed as written is worse than none.

Two such instructions named commands the CLI does not have (BUG-107): every
open refused behind a restore marker said to review `mmr execution-snapshot`
and then run `mmr restore-marker ack --reason "..."` - the command is
`restore-ack` (and it also needs `--attest`), and there is no
`execution-snapshot` command - and the placement-deadline answer named
`mmr execution-snapshot` too. Both are corrected (owner decision 52, 23d: the
messages name real commands, no command was added): the marker refusal names
`mmr restore-ack --status`, `mmr orders`, `mmr trades` and
`mmr restore-ack --reason "..." --attest`; the deadline answer names
`mmr orders`, `mmr trades` and `mmr reservations`.

So the rule is stated once, structurally, over every string the package can
show: each backticked `mmr ...` is given to the CLI's own parser
(`build_parser()`), with placeholders (`<id>`, `...`, NAME, an f-string field)
filled in - with no exception - and the two corrected texts are read through
the real paths that produce them.

A command can exist and still not be followable as written: four commands
act only with `--attest`. The same scan found one instruction that left it
out - the DEFERRED reason of an exit said to release an unconfirmed send with
`mmr reservations settle <intent_id> <client_id> <order_id> --reason "..."`,
which the handler turns away (BUG-139; the text carries `--attest` now, and
the command it gives is run through the real handler below). The corrected
BUG-107 text is held to the same rule.
"""
import ast
import contextlib
import io
import json
import re
import shlex
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
import reactivex as rx
from ib_async import Contract

import trader
from review.test_review_order_contract import _coordinated_trader, _stock
from trader import mmr_cli as cli
from trader.data.db_backup import RESTORE_MARKER
from trader.messaging.trader_service_api import TraderServiceApi
from trader.trading.risk_gate import RiskGate, RiskLimits

PACKAGE = Path(trader.__file__).resolve().parent
#: None today. Until BUG-107 was corrected the restore-marker refusal and the placement-deadline answer named
#: `mmr execution-snapshot` and `mmr restore-marker ack --reason "..."`; the CLI has `restore-ack` (which also
#: needs --attest) and no execution-snapshot.
KNOWN_BUG_107: set = set()

_PARSER = cli.build_parser()
_COMMAND = re.compile(r'`(mmr [^`]*)`')
_PLACEHOLDER = re.compile(r'^(<[^>]*>|\{[^}]*\}|%[sdr]|\.\.\.|[A-Z][A-Z0-9_]*(=[A-Z0-9_]+)?)$')
_WRITTEN_AS_TYPED = {'BUY', 'SELL', 'C', 'P', *cli._SECURITY_TYPES}   # a side, a right, a security type: not placeholders


def commands_in(text: str) -> list:
    return _COMMAND.findall(text)


def complaint(command: str):
    """None when the CLI's parser accepts `command`; otherwise what it says.

    A placeholder stands for a value, so it is replaced by one that every
    argument type accepts. A mention that leaves required arguments out
    (`mmr propose`, `mmr sweep run`) names a command without spelling out a
    full invocation: that is not a complaint. A command, sub-command or flag
    that does not exist is.
    """
    words = shlex.split(command)
    assert words[0] == 'mmr', command
    argv = ['1' if _PLACEHOLDER.match(word) and word not in _WRITTEN_AS_TYPED else word for word in words[1:]]
    errors = io.StringIO()
    try:
        with contextlib.redirect_stderr(errors), contextlib.redirect_stdout(io.StringIO()):
            _PARSER.parse_args(argv)
        return None
    except SystemExit:
        said = errors.getvalue().strip().splitlines()[-1] if errors.getvalue().strip() else 'refused'
        return None if 'the following arguments are required' in said else said


# ── the rule has teeth ───────────────────────────────────────────────────────

@pytest.mark.parametrize('command', [
    'mmr reservations',
    'mmr reservations settle <intent_id> <client_id> <order_id> --reason "..."',
    'mmr restore-ack --status',
    'mmr restore-ack --reason "positions reconciled against IB" --attest',
    'mmr strategies resolve-intent %s --reason "..." --attest',
    'mmr strategies intents --strategy {X} --conid {X}',
    'mmr strategies adopt NAME CONID --attest',
    'mmr close {X} --conid <id>',
    'mmr sell SYMBOL --limit PRICE',
    'mmr data compact --apply',
    'mmr propose',                                           # a mention, not an invocation
    'mmr propose ... --market',
    'mmr propose SYMBOL BUY --strike STRIKE --right C',
])
def test_a_command_the_cli_has_is_accepted_with_its_placeholders(command):
    assert complaint(command) is None


@pytest.mark.parametrize('command, said', [
    ('mmr execution-snapshot', 'invalid choice'),
    ('mmr restore-marker ack --reason "..."', 'invalid choice'),
    ('mmr no-such-command', 'invalid choice'),
    ('mmr data nonsense', 'invalid choice'),
    ('mmr strategies resolve-intnt 5', 'invalid choice'),
    ('mmr reservations --settle-everything', 'unrecognized arguments'),
    ('mmr restore-ack --reason', 'expected one argument'),
    ('mmr cancel twelve', 'invalid int value'),
    ('mmr propose SYMBOL BUY|SELL', 'invalid choice'),
])
def test_a_command_the_cli_does_not_have_is_a_complaint(command, said):
    assert said in (complaint(command) or '')


# ── every string the package can show ────────────────────────────────────────

def _docstrings(tree) -> set:
    found = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)) and node.body:
            first = node.body[0]
            if isinstance(first, ast.Expr) and isinstance(first.value, ast.Constant) and isinstance(first.value.value, str):
                found.add(id(first.value))
    return found


def _text(node):
    """The text of a string expression, with `{X}` where an f-string field is."""
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    if isinstance(node, ast.JoinedStr):
        return ''.join(part.value if isinstance(part, ast.Constant) else '{X}' for part in node.values)
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left, right = _text(node.left), _text(node.right)
        if left is not None and right is not None:
            return left + right
    return None


def _shown_commands() -> list:
    """(module, command) for every backticked `mmr ...` in a string that is
    not a docstring, anywhere in the package."""
    found = []
    for path in sorted(PACKAGE.rglob('*.py')):
        tree = ast.parse(path.read_text())
        docstrings = _docstrings(tree)
        module = str(path.relative_to(PACKAGE.parent))

        def visit(node):
            text = _text(node) if isinstance(node, (ast.Constant, ast.JoinedStr, ast.BinOp)) else None
            if text is not None:
                if id(node) not in docstrings:
                    found.extend((module, command) for command in commands_in(text))
                return
            for child in ast.iter_child_nodes(node):
                visit(child)

        visit(tree)
    return found


SHOWN = _shown_commands()


def test_the_scan_sees_the_instructions_it_is_about():
    """Sightings that must stay, none of them a defect: the scan is checked
    against instructions that are right, so that correcting a wrong one does
    not fail it."""
    modules = {module for module, _ in SHOWN}
    assert len(SHOWN) >= 60 and len(modules) >= 8, (len(SHOWN), sorted(modules))
    for module, command in [
        ('trader/trading/executioner.py', 'mmr reservations'),
        ('trader/strategy/auto_executor.py', 'mmr strategies resolve-intent %s --reason "..." --attest'),
        ('trader/trading/trading_runtime.py', 'mmr strategies intents --strategy {X}'),
        ('trader/messaging/trader_service_api.py', 'mmr reservations'),
        ('trader/sdk.py', 'mmr reconcile'),
    ]:
        assert (module, command) in SHOWN, f'{module} no longer shows `{command}`: update this list'


def test_every_command_a_message_names_exists_in_the_cli():
    """With no exception: the two commands of BUG-107 are gone."""
    wrong = sorted({(module, command, said) for module, command in SHOWN
                    if (said := complaint(command)) is not None})
    assert wrong == [], 'a message tells the operator to run a command the CLI refuses:\n' + '\n'.join(
        f'  {module}: `{command}` -> {said}' for module, command, said in wrong)


def test_the_known_wrong_commands_are_shown_by_no_message_but_the_documented_ones():
    """So that a THIRD message naming them is not absorbed by the exception
    above. A subset, not an equality: when BUG-107 is corrected the list is
    empty and this still holds - only the strict expected failures below
    change."""
    offenders = {(module, command) for module, command in SHOWN if command in KNOWN_BUG_107}
    assert offenders <= {
        ('trader/messaging/trader_service_api.py', 'mmr execution-snapshot'),
        ('trader/trading/trading_runtime.py', 'mmr execution-snapshot'),
        ('trader/trading/trading_runtime.py', 'mmr restore-marker ack --reason "..."'),
    }, sorted(offenders)


# ── a command that exists, named without what its handler demands ────────────
#
# Four commands change state only with `--attest` (the operator states that
# IB was checked); without it the handler says so and does nothing. An
# instruction that names one of them without the flag parses - and cannot be
# followed as written either.

ATTESTED = {      # the command without its attestation -> the SDK call its handler makes when it acts
    'reservations settle close-1 7 1901 --reason "no order 1901 at IB"': 'settle_order_reservation',
    'restore-ack --reason "positions and orders reconciled against IB"': 'acknowledge_restore_marker',
    'strategies resolve-intent auto-5f3a --reason "no order at IB"': 'resolve_execution_intent',
    'strategies adopt orb_amd 4391': 'adopt_legacy_holding',
}
#: None today. Until BUG-139 was corrected the DEFERRED reason of an exit (trader/trading/executioner.py) named
#: `mmr reservations settle <intent_id> <client_id> <order_id> --reason "..."` without --attest.
KNOWN_UNATTESTED: set = set()


def lacks_its_attestation(command: str) -> bool:
    """The CLI has the command, its handler asks for `--attest`, and the text
    does not carry it. (A `--status` query asks for none.)"""
    argv = ['1' if _PLACEHOLDER.match(word) else word for word in shlex.split(command)[1:]]
    try:
        with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
            parsed = _PARSER.parse_args(argv)
    except SystemExit:
        return False
    return getattr(parsed, 'attest', None) is False and not getattr(parsed, 'status', False)


@pytest.mark.parametrize('command', sorted(ATTESTED))
def test_a_command_that_needs_an_attestation_does_nothing_without_it(command, capsys):
    """Through the real handlers: this is what the rule below rests on."""
    for attested in (False, True):
        sdk = MagicMock()
        argv = shlex.split(command) + (['--attest'] if attested else [])

        cli._dispatch(sdk, _PARSER.parse_args(argv))

        assert getattr(sdk, ATTESTED[command]).called is attested, (
            f'`{" ".join(argv)}`: the handler {"did not act" if attested else "acted without its attestation"}')
        assert lacks_its_attestation('mmr ' + command + (' --attest' if attested else '')) is not attested
        said = capsys.readouterr().out
        assert ('--attest' in said) is not attested, said
    assert lacks_its_attestation('mmr restore-ack --status') is False


def test_every_command_a_message_names_carries_the_attestation_its_handler_demands():
    wrong = sorted({(module, command) for module, command in SHOWN if lacks_its_attestation(command)})
    assert wrong == [], 'a message names a command its handler turns away for want of --attest:\n' + '\n'.join(
        f'  {module}: `{command}`' for module, command in wrong)


def test_the_release_a_deferred_exit_names_acts_when_run_as_written(capsys):
    """BUG-139. The DEFERRED reason of an exit held behind an unconfirmed send
    tells the operator how to release it. That command, taken out of the
    sentence the executioner appends and given to the real handler with only
    its placeholders filled in, settles the reservation - it used to be
    answered "settle requires --attest" and release nothing."""
    from trader.trading.executioner import _RESERVATION_TOOLING_HINT

    (command,) = [shown for shown in re.findall(r'`(mmr [^`]*)`', _RESERVATION_TOOLING_HINT) if ' settle ' in shown]
    argv = ['1' if _PLACEHOLDER.match(word) else word for word in shlex.split(command)[1:]]
    sdk = MagicMock()

    cli._dispatch(sdk, _PARSER.parse_args(argv))

    assert sdk.settle_order_reservation.called, (
        f'`{command}` run as written released nothing: {capsys.readouterr().out}')
    assert ('trader/trading/executioner.py', command) in SHOWN, 'the scan above no longer reads this sentence'


def test_the_one_instruction_known_to_lack_its_attestation_is_the_only_one():
    """So that a second one is not absorbed by the expected failure above."""
    wrong = {(module, command) for module, command in SHOWN if lacks_its_attestation(command)}
    assert wrong <= KNOWN_UNATTESTED, sorted(wrong - KNOWN_UNATTESTED)


# ── BUG-107, through the paths that say it ───────────────────────────────────

@pytest.mark.asyncio
async def test_an_open_refused_behind_a_restore_marker_names_commands_that_exist(tmp_path):
    trader_under_marker = _coordinated_trader(tmp_path)
    trader_under_marker.risk_gate = RiskGate(RiskLimits(), trader_under_marker.event_store)
    api = TraderServiceApi(trader_under_marker)
    try:
        (tmp_path / RESTORE_MARKER).write_text(json.dumps({'status': 'BROKER_RECONCILIATION_REQUIRED'}))
        blocked = await api.place_expressive_order(_stock(), 'BUY', 1, {'order_type': 'MARKET'})
        reason = api.restore_marker_status()['reason']
    finally:
        trader_under_marker.order_tracker.close(timeout=1)

    assert not blocked.is_success() and 'reconciliation' in blocked.error
    named = commands_in(blocked.error) + commands_in(reason)
    assert named, 'the refusal no longer names a command at all'
    assert [(command, complaint(command)) for command in named if complaint(command)] == []
    assert [command for command in named if lacks_its_attestation(command)] == [], (
        'the acknowledgment the refusal names is one the handler turns away: it needs --attest')


@pytest.mark.asyncio
async def test_a_placement_that_outlived_its_deadline_names_commands_that_exist(monkeypatch):
    mocked = MagicMock()
    mocked.require_proposal_approval = False
    mocked.place_order_simple = AsyncMock(return_value=rx.never())
    api = TraderServiceApi(mocked)
    monkeypatch.setattr(TraderServiceApi, '_placement_deadline_s', staticmethod(lambda: 0.05))

    result = await api.place_order_simple(Contract(conId=4391, symbol='AMD'), 'SELL', None, 1, None,
                                          market_order=True, client_intent_id='slow-close')

    assert not result.is_success() and result.error.startswith('UNKNOWN:')
    named = commands_in(result.error)
    assert 'mmr reservations' in named
    assert [(command, complaint(command)) for command in named if complaint(command)] == []
    assert [command for command in named if lacks_its_attestation(command)] == []


def test_the_acknowledgment_the_marker_refusal_means_needs_its_attestation():
    """What the corrected text has to say: `restore-ack --reason` alone parses
    and is then turned away by the handler."""
    parsed = _PARSER.parse_args(['restore-ack', '--reason', 'reviewed'])
    assert parsed.command == 'restore-ack' and parsed.reason == 'reviewed' and parsed.attest is False
    assert _PARSER.parse_args(['restore-ack', '--reason', 'reviewed', '--attest']).attest is True
