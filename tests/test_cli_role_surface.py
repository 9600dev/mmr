"""Every CLI command is classified for every role.

``MMR_ROLE`` removes capabilities from the ``mmr`` command surface: a
``proposer`` may read, propose, reject and reduce risk; an ``approver`` may
approve, reject and read; neither may open, resize or control strategies. The
gate (``mmr_cli._role_allows``, checked once in ``dispatch``) is a DENY-LIST:
it names what a role may not do and lets everything else through. The existing
tests name a hand-picked subset of commands, so a command added tomorrow is
allowed to every role the day it merges and no test notices (gap register G01,
S13-D65).

This file walks ``build_parser()`` - every command, every sub-action, every
alias - and holds each row to a table that says what the command IS (its
capability) and therefore what each role gets. A row missing from the table
fails the suite.

Rows the gate lets through although the role text denies their capability are
BUG-49. They are stated here as what they should be and marked
``xfail(strict)``, so the day the gate learns one of them the marker expires
loudly. Which of them the owner wants denied is the owner's decision; the
rows that are allowed today and stay allowed are pinned as they are.

WHERE THE TABLE IS THE ROLE TEXT, AND WHERE IT IS ONLY TODAY'S BEHAVIOUR
    ``mmr_cli._ROLE_CAPABILITIES`` describes the proposer as "reads/scans,
    propose, reject, and risk-REDUCERS (cancel/close) only" and the approver
    as "approve, reject, reads". The DENY entries of ``VERDICT`` are that
    text. Three of its ALLOW entries are not: the text grants neither role
    LOCAL (research and upkeep of the local store - which includes
    ``data migrate-*`` / ``compact``, ``universe delete``, ``backtests
    delete``, ``strategies create`` / ``gauntlet``), grants the approver no
    REDUCE (``cancel``, ``close``, ``protect``, ``close-all-positions``) and
    neither role ``proposals expire`` (RETIRE beyond ``reject``). The gate
    allows all of them, and those rows are pinned here AS WHAT THE GATE DOES
    TODAY, not as what the role text says. Whether each should stay allowed
    belongs to the same owner decision as BUG-49 (gap register, decision 11).
"""

import argparse
import os

from typing import Dict, List, NamedTuple, Optional, Tuple
from unittest import mock

import pytest

from trader import mmr_cli


ROLES = ('proposer', 'approver')
ALLOW, DENY = 'allow', 'deny'

# ----------------------------------------------------------------------------- capabilities

READ = 'read'                    # shows something; the REPL's own help / exit
LOCAL = 'local'                  # research and upkeep of the local store: no order, gate, limit or roster
PROPOSE = 'propose'              # writes a PENDING proposal
APPROVE = 'approve'              # turns a proposal into an order
RETIRE = 'retire'                # ends a proposal without an order (reject, expire)
REDUCE = 'reduce'                # cancels working orders or reduces a held position
OPEN = 'open'                    # places an order that may open exposure
REPLACE = 'replace-order'        # cancels a working order and re-issues it at market, whichever side
RESIZE = 'resize'                # rescales the whole book
STRATEGY_CONTROL = 'strategy-control'   # changes which strategies run, or what the executor believes
OPERATOR_ACT = 'operator-act'    # changes a limit, a filter, sizing, the ledger, or releases a fail-closed block

# What each role gets for each capability. The DENY entries are the role text
# (mmr_cli._ROLE_CAPABILITIES); the ALLOW entries for LOCAL, for the approver's
# REDUCE and for RETIRE beyond `reject` are what the gate does today (see the
# module docstring).
VERDICT: Dict[str, Tuple[str, str]] = {
    #                   proposer  approver
    READ:              (ALLOW,    ALLOW),
    LOCAL:             (ALLOW,    ALLOW),
    PROPOSE:           (ALLOW,    DENY),
    APPROVE:           (DENY,     ALLOW),
    RETIRE:            (ALLOW,    ALLOW),
    REDUCE:            (ALLOW,    ALLOW),
    OPEN:              (DENY,     DENY),
    REPLACE:           (DENY,     DENY),
    RESIZE:            (DENY,     DENY),
    STRATEGY_CONTROL:  (DENY,     DENY),
    OPERATOR_ACT:      (DENY,     DENY),
}

# ----------------------------------------------------------------------------- the table
# (command, sub-action) under its FIRST name; aliases are found by the walk.
# sub-action None = the command given with no sub-action.

SURFACE: Dict[Tuple[str, Optional[str]], str] = {}


def _classify(capability: str, *rows) -> None:
    for row in rows:
        key = (row, None) if isinstance(row, str) else row
        assert key not in SURFACE, f'{key} classified twice'
        SURFACE[key] = capability


_classify(
    READ,
    'account', 'depth', 'exit', 'help', 'ideas', 'listen', 'logs', 'market-hours', 'movers',
    'news', 'news-enrich', 'news-fetch', 'news-search', 'news-universe', 'orders', 'portfolio',
    'portfolio-diff', 'portfolio-risk', 'portfolio-snapshot', 'positions', 'preflight', 'reconcile',
    'resolve', 'scan', 'snapshot', 'snapshot-batch', 'status', 'stream', 'trades', 'verify', 'watch',
    ('backtests', None), ('backtests', 'compare'), ('backtests', 'confidence'), ('backtests', 'help'),
    ('backtests', 'list'), ('backtests', 'show'),
    ('data', None), ('data', 'audit'), ('data', 'query'), ('data', 'status'), ('data', 'summary'),
    ('diagnose', None), ('diagnose', 'portfolio'),
    ('filter', None), ('filter', 'show'),
    ('financials', None), ('financials', 'balance'), ('financials', 'cashflow'), ('financials', 'filing'),
    ('financials', 'income'), ('financials', 'ratios'),
    ('forex', None), ('forex', 'convert'), ('forex', 'movers'), ('forex', 'quote'), ('forex', 'snapshot'),
    ('forex', 'snapshot-all'),
    ('group', None), ('group', 'list'), ('group', 'show'),
    ('history', None), ('history', 'list'),
    ('options', None), ('options', 'chain'), ('options', 'expirations'), ('options', 'implied'),
    ('options', 'snapshot'),
    ('proposals', None), ('proposals', 'show'),
    ('reservations', None), ('reservations', 'list'),
    ('session', None), ('session', 'limits'),
    ('strategies', None), ('strategies', 'available'), ('strategies', 'fills'), ('strategies', 'inspect'),
    ('strategies', 'intents'), ('strategies', 'pnl'), ('strategies', 'signals'),
    ('sweep', None), ('sweep', 'list'), ('sweep', 'overfit'), ('sweep', 'show'), ('sweep', 'watch'),
    ('universe', None), ('universe', 'list'), ('universe', 'show'),
)
_classify(
    LOCAL,
    'backtest', 'bt-sweep', 'walk-forward',
    ('backtests', 'archive'), ('backtests', 'delete'), ('backtests', 'unarchive'),
    ('data', 'backup'), ('data', 'compact'), ('data', 'dedup-daily'), ('data', 'download'),
    ('data', 'migrate-symbols'), ('data', 'migrate-timezone'), ('data', 'quarantine-bad-bars'),
    ('data', 'refresh'),
    ('group', 'add'), ('group', 'create'), ('group', 'delete'), ('group', 'remove'), ('group', 'set'),
    ('history', 'ib'), ('history', 'massive'), ('history', 'twelvedata'),
    ('strategies', 'backtest'), ('strategies', 'create'), ('strategies', 'gauntlet'),
    ('sweep', 'run'),
    ('universe', 'add'), ('universe', 'create'), ('universe', 'delete'), ('universe', 'import'),
    ('universe', 'remove'),
)
_classify(PROPOSE, 'propose')
_classify(APPROVE, 'approve')
_classify(RETIRE, 'reject', ('proposals', 'expire'))
_classify(REDUCE, 'cancel', 'cancel-all', 'close', 'close-all-positions', 'protect')
_classify(OPEN, 'buy', 'sell', ('options', 'buy'), ('options', 'sell'))
_classify(REPLACE, 'to-market')
_classify(RESIZE, 'resize-positions')
_classify(
    STRATEGY_CONTROL,
    ('strategies', 'adopt'), ('strategies', 'deploy'), ('strategies', 'disable'), ('strategies', 'enable'),
    ('strategies', 'reload'), ('strategies', 'resolve-intent'), ('strategies', 'undeploy'),
)
_classify(
    OPERATOR_ACT,
    ('filter', 'allow'), ('filter', 'deny'), ('filter', 'remove'), ('filter', 'reset'), ('filter', 'set'),
    ('reservations', 'settle'),
    ('session', 'reset'), ('session', 'set'),
    ('strategies', 'exclude-fill'), ('strategies', 'include-fill'),
)

# Two commands are a read or an act depending on their ARGUMENTS, so they are
# classified per spelling, each parsed by the real parser.
BY_ARGUMENT: Dict[str, List[Tuple[Tuple[str, ...], str]]] = {
    'risk': [
        (('risk',), READ),
        (('risk', '--max-open-orders', '500'), OPERATOR_ACT),
        (('risk', '--max-daily-loss', '1000000'), OPERATOR_ACT),
        (('risk', '--max-position-size-pct', '1.0'), OPERATOR_ACT),
        (('risk', '--max-signals-per-hour', '100000'), OPERATOR_ACT),
        (('risk', '--max-leverage', '4.0'), OPERATOR_ACT),
        (('risk', '--min-margin-cushion', '0.0'), OPERATOR_ACT),
    ],
    'restore-ack': [
        (('restore-ack', '--status'), READ),
        (('restore-ack',), OPERATOR_ACT),
        (('restore-ack', '--reason', 'reconciled against IB', '--attest'), OPERATOR_ACT),
        (('restore-ack', '--status', '--reason', 'reconciled against IB', '--attest'), OPERATOR_ACT),
    ],
}

# BUG-49: capabilities the role text denies and the gate lets through.
_BUG_49 = ('BUG-49: the MMR_ROLE gate is a deny-list and does not name this command, so proposer '
           'and approver are allowed it')
UNGATED = {
    ('strategies', 'deploy'), ('strategies', 'undeploy'),
    ('filter', 'allow'), ('filter', 'deny'), ('filter', 'remove'), ('filter', 'reset'), ('filter', 'set'),
    ('session', 'reset'), ('session', 'set'),
    ('strategies', 'exclude-fill'), ('strategies', 'include-fill'),
    ('to-market', None),
}

# ----------------------------------------------------------------------------- the walk

class Row(NamedTuple):
    command: str                 # as typed (may be an alias)
    sub: Optional[str]           # as typed (may be an alias)
    dest: Optional[str]          # the namespace attribute the sub-action lands in
    key: Tuple[str, Optional[str]]   # the table key: first names


def _subparsers(parser) -> Optional[argparse._SubParsersAction]:
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            return action
    return None


def _first_names(action: argparse._SubParsersAction) -> Dict[str, str]:
    """choice -> the first name registered for the same parser (its aliases follow it)."""
    first: Dict[int, str] = {}
    return {name: first.setdefault(id(parser), name) for name, parser in action.choices.items()}


def _walk() -> List[Row]:
    top = _subparsers(mmr_cli.build_parser())
    assert top is not None and top.dest == 'command'
    names = _first_names(top)
    rows = []
    for command, parser in top.choices.items():
        nested = _subparsers(parser)
        rows.append(Row(command, None, nested.dest if nested else None, (names[command], None)))
        if nested is not None:
            inner = _first_names(nested)
            for sub in nested.choices:
                rows.append(Row(command, sub, nested.dest, (names[command], inner[sub])))
    return rows


WALKED = _walk()


def _namespace(row: Row) -> argparse.Namespace:
    """What ``dispatch`` hands the gate for this row."""
    namespace = argparse.Namespace(command=row.command, json=False)
    if row.dest:
        setattr(namespace, row.dest, row.sub)
    return namespace


def _verdict(command, namespace, role: str) -> str:
    with mock.patch.dict(os.environ, {'MMR_ROLE': role}):
        return DENY if mmr_cli._role_allows(command, namespace) else ALLOW


def test_the_walk_finds_the_whole_surface():
    """Guard the guard: 218 (command, sub-action) rows were counted at a46ee8a."""
    with_sub = [row for row in WALKED if row.sub is not None or row.dest is None]
    assert len(with_sub) == 218
    assert len({row.key for row in WALKED}) == 154
    assert {'buy', 'approve', 'strategies', 'strat', 'to-market', 'risk'} <= {row.command for row in WALKED}


def test_every_command_and_sub_action_is_classified():
    """A command added without a row is, today, allowed to every role. It fails here instead."""
    walked = {row.key for row in WALKED}
    unclassified = sorted(walked - set(SURFACE) - {(command, None) for command in BY_ARGUMENT},
                          key=lambda key: (key[0], key[1] or ''))
    assert unclassified == [], (
        f'CLI rows with no classification: {unclassified}. Decide what each one is (read, reduce, '
        f'open, operator act ...) and add it to SURFACE; if a role must not have it, the gate in '
        f'mmr_cli._role_allows has to name it.')
    stale = sorted(set(SURFACE) - walked, key=lambda key: (key[0], key[1] or ''))
    assert stale == [], f'classified rows that no longer exist: {stale}'
    assert set(BY_ARGUMENT) <= {command for command, sub in walked if sub is None}
    assert not set(BY_ARGUMENT) & {command for command, _ in SURFACE}


def test_the_known_gaps_are_rows_the_role_text_denies():
    for key in UNGATED:
        assert VERDICT[SURFACE[key]] == (DENY, DENY), key


def _cases():
    cases = []
    for row in WALKED:
        if row.key[0] in BY_ARGUMENT:
            continue
        capability = SURFACE.get(row.key)
        if capability is None:
            continue        # reported by test_every_command_and_sub_action_is_classified
        for index, role in enumerate(ROLES):
            marks = ([pytest.mark.xfail(strict=True, reason=_BUG_49)]
                     if row.key in UNGATED else [])
            cases.append(pytest.param(row, role, VERDICT[capability][index], marks=marks,
                                      id=f'{role}: {row.command}{" " + row.sub if row.sub else ""}'))
    return cases


@pytest.mark.parametrize('row,role,expected', _cases())
def test_a_role_gets_exactly_what_its_capabilities_allow(row, role, expected):
    """Every command, sub-action and alias, for both restricted roles."""
    assert _verdict(row.command, _namespace(row), role) == expected, (
        f'MMR_ROLE={role}: `mmr {row.command}{" " + row.sub if row.sub else ""}` is '
        f'{SURFACE[row.key]!r} and should be {expected}ed')


def _argument_cases():
    cases = []
    for command, spellings in BY_ARGUMENT.items():
        for argv, capability in spellings:
            for index, role in enumerate(ROLES):
                expected = VERDICT[capability][index]
                ungated = command == 'risk' and capability == OPERATOR_ACT
                marks = [pytest.mark.xfail(strict=True, reason=_BUG_49)] if ungated else []
                cases.append(pytest.param(argv, role, expected, marks=marks,
                                          id=f'{role}: {" ".join(argv)}'))
    return cases


@pytest.mark.parametrize('argv,role,expected', _argument_cases())
def test_a_command_that_reads_or_acts_by_its_arguments_is_judged_by_them(argv, role, expected):
    namespace = mmr_cli.build_parser().parse_args(list(argv))
    assert _verdict(namespace.command, namespace, role) == expected


# ----------------------------------------------------------------------------- the other roles

@pytest.mark.parametrize('role', ['operator', 'OPERATOR', ' operator ', ''])
def test_the_operator_is_refused_nothing(role):
    for row in WALKED:
        assert _verdict(row.command, _namespace(row), role) == ALLOW, row


def test_no_role_set_is_the_operator():
    with mock.patch.dict(os.environ):
        os.environ.pop('MMR_ROLE', None)
        assert all(mmr_cli._role_allows(row.command, _namespace(row)) is None for row in WALKED)


@pytest.mark.parametrize('role', ['auditor', 'proposer,approver', 'operator2', 'root', 'none', '*'])
def test_an_unknown_role_is_refused_everything(role):
    """Fail closed: a typo in MMR_ROLE must not become the operator."""
    for row in WALKED:
        assert _verdict(row.command, _namespace(row), role) == DENY, (role, row)


# ----------------------------------------------------------------------------- the refusal is final

@pytest.mark.parametrize('role', ROLES)
def test_a_refused_command_never_reaches_a_handler_or_the_sdk(role):
    """For EVERY row the gate refuses: dispatch returns and nothing was asked of the SDK."""
    refused = 0
    for row in WALKED:
        namespace = _namespace(row)
        if _verdict(row.command, namespace, role) != DENY:
            continue
        sdk = mock.MagicMock()
        with mock.patch.dict(os.environ, {'MMR_ROLE': role}):
            assert mmr_cli.dispatch(sdk, namespace) is True
        assert sdk.mock_calls == [], (role, row, sdk.mock_calls)
        refused += 1
    assert refused >= 14, 'the gate refused almost nothing: the loop above checked nothing'


# ----------------------------------------------------------------------------- BUG-49, the shape of it

@pytest.mark.xfail(strict=True, reason=(
    'BUG-49: the MMR_ROLE gate allows whatever it does not name, so a command added to the '
    'parser is available to proposer and approver by default'))
@pytest.mark.parametrize('role', ROLES)
def test_a_command_the_gate_has_never_heard_of_is_refused_to_a_restricted_role(role):
    namespace = argparse.Namespace(command='flatten-and-reverse', json=False)
    assert _verdict('flatten-and-reverse', namespace, role) == DENY
