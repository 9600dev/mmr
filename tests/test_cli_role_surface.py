"""Every CLI command is classified for every role.

``MMR_ROLE`` removes capabilities from the ``mmr`` command surface: a
``proposer`` may read, propose, reject and reduce risk; an ``approver`` may
approve, reject and read; neither may open, resize or control strategies. The
gate (``mmr_cli._role_allows``) was a DENY-LIST: it named what a role may not
do and let everything else through, so a command added to the parser was
allowed to every role the day it merged and no test noticed (gap register
G01, S13-D65; BUG-49). By the owner's decision 13 (2026-12-13) it is an
ALLOW-LIST: ``mmr_cli._ROLE_TABLE`` gives every command and sub-action of the
parser one capability, ``mmr_cli._ROLE_GRANTS`` gives each restricted role its
capabilities, and a command with no row is refused to a restricted role.

This file walks ``build_parser()`` - every command, every sub-action, every
alias - and holds each row to a table OF ITS OWN that says what the command IS
(its capability) and therefore what each role gets. A row missing from the
table fails the suite. The second half holds the production table to the
parser both ways and to its grants, row by row.

The rows the deny-list let through although the role text denied their
capability were BUG-49 (``UNGATED``, and `risk` with a limit). They were
stated here as what they should be under ``xfail(strict)``; the allow-list
refuses them and the markers are gone.

WHERE THE TABLE IS THE ROLE TEXT, AND WHERE IT IS THE OWNER'S DECISION
    The DENY entries of ``VERDICT`` are the role text
    (``mmr_cli._ROLE_CAPABILITIES``). Three of its ALLOW entries were once
    only what the gate happened to do: LOCAL for both roles (research and
    upkeep of the local store - which includes ``data migrate-*`` /
    ``compact``, ``universe delete``, ``backtests delete``, ``strategies
    create`` / ``gauntlet``), REDUCE for the approver (``cancel``, ``close``,
    ``protect``, ``close-all-positions``) and ``proposals expire`` for both
    (RETIRE beyond ``reject``). They are allowed by decision 13: the answer
    lists what the two roles lose, these are not on it, and "cancel/close/
    protect stay".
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
# REDUCE and for RETIRE beyond `reject` are by decision 13 (see the module
# docstring).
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
    'account', 'depth', 'exit', 'glance', 'help', 'ideas', 'listen', 'logs', 'market-hours', 'movers',
    'news', 'news-enrich', 'news-fetch', 'news-search', 'news-universe', 'orders', 'portfolio',
    'portfolio-diff', 'portfolio-risk', 'portfolio-snapshot', 'positions', 'preflight', 'reconcile',
    'recent', 'resolve', 'scan', 'snapshot', 'snapshot-batch', 'status', 'stream', 'trades', 'fees', 'verify', 'watch',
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
    ('triggers', None), ('triggers', 'list'), ('triggers', 'calls'), ('triggers', 'results'), ('triggers', 'prompt'),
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
    # What an agent is told, and when: its own inbox, no order and no policy. An attached command only reads.
    ('triggers', 'add'), ('triggers', 'remove'), ('triggers', 'wait'), ('triggers', 'limit'),
    ('triggers', 'run'),        # what it calls runs in this shell, with this shell's role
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

# BUG-49: capabilities the role text denies and the deny-list let through (with
# `risk` given a limit, below). Refused to both roles by the allow-list.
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
    """Guard the guard: 218 (command, sub-action) rows were counted at bb94882, and nine of `triggers` and `recent` came since."""
    with_sub = [row for row in WALKED if row.sub is not None or row.dest is None]
    assert len(with_sub) == 230
    assert len({row.key for row in WALKED}) == 167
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
            cases.append(pytest.param(row, role, VERDICT[capability][index],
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
                cases.append(pytest.param(argv, role, expected, id=f'{role}: {" ".join(argv)}'))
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

@pytest.mark.parametrize('role', ROLES)
def test_a_command_the_gate_has_never_heard_of_is_refused_to_a_restricted_role(role):
    namespace = argparse.Namespace(command='flatten-and-reverse', json=False)
    assert _verdict('flatten-and-reverse', namespace, role) == DENY


# ----------------------------------------------------------------------------- the production table (decision 13)
#
# Everything above judges the gate by this file's own classification. What
# follows holds the gate's table - mmr_cli._ROLE_TABLE, _ROLE_GRANTS and the two
# functions over them - to the parser and to the owner's answer.

# The owner's answer, written out: what each restricted role has. Not read from
# the code - a grant added there fails here.
GRANTS = {
    'proposer': {'READ', 'LOCAL', 'PROPOSE', 'RETIRE', 'REDUCE'},
    'approver': {'READ', 'LOCAL', 'APPROVE', 'RETIRE', 'REDUCE'},
}
CAPABILITIES = {'READ', 'LOCAL', 'PROPOSE', 'APPROVE', 'RETIRE', 'REDUCE', 'OPERATOR'}

# What the answer says both roles lose, by the names the parser gives them.
OPERATOR_ONLY = {
    ('buy', None), ('sell', None), ('options', 'buy'), ('options', 'sell'), ('resize-positions', None),
    ('to-market', None),
    ('strategies', 'enable'), ('strategies', 'disable'), ('strategies', 'reload'), ('strategies', 'adopt'),
    ('strategies', 'resolve-intent'), ('strategies', 'deploy'), ('strategies', 'undeploy'),
    ('strategies', 'exclude-fill'), ('strategies', 'include-fill'),
    ('filter', 'deny'), ('filter', 'allow'), ('filter', 'remove'), ('filter', 'reset'), ('filter', 'set'),
    ('session', 'reset'), ('session', 'set'),
    ('reservations', 'settle'),
    ('risk', None), ('restore-ack', None),          # unless their arguments make them a read
}


def test_the_gates_table_has_exactly_the_parsers_rows():
    """Both ways: a command or sub-action added to the parser without a row fails
    here (and is refused to a restricted role until it has one); a row whose
    command is gone fails here too."""
    walked = {row.key for row in WALKED}
    table = set(mmr_cli._ROLE_TABLE)
    by_name = lambda key: (key[0], key[1] or '')                                    # noqa: E731
    assert sorted(walked - table, key=by_name) == [], 'parser rows with no row in mmr_cli._ROLE_TABLE'
    assert sorted(table - walked, key=by_name) == [], 'rows of mmr_cli._ROLE_TABLE the parser does not have'
    assert set(mmr_cli._ROLE_TABLE.values()) == CAPABILITIES
    assert set(mmr_cli._ROLE_BY_ARGUMENT) == set(BY_ARGUMENT)


def test_the_grants_are_the_owners_answer():
    assert {role: set(granted) for role, granted in mmr_cli._ROLE_GRANTS.items()} == GRANTS
    assert 'operator' not in mmr_cli._ROLE_GRANTS            # the operator is not looked up at all


def test_what_both_roles_lose_is_what_the_answer_lists():
    """`OPERATOR` rows, by name: "strategy deploy and undeploy, risk-limit, filter and
    session changes, fill annotation and to-market" beside the opens, the resize, strategy
    control and the reconciliation acts both roles were already refused."""
    assert {key for key, capability in mmr_cli._ROLE_TABLE.items() if capability == 'OPERATOR'} == OPERATOR_ONLY
    for key in ('cancel', 'cancel-all', 'close', 'close-all-positions', 'protect'):
        assert mmr_cli._ROLE_TABLE[(key, None)] == 'REDUCE'          # "cancel/close/protect stay"
    assert mmr_cli._ROLE_TABLE[('approve', None)] == 'APPROVE'
    assert mmr_cli._ROLE_TABLE[('propose', None)] == 'PROPOSE'
    assert {key for key, capability in mmr_cli._ROLE_TABLE.items() if capability == 'RETIRE'} == {
        ('reject', None), ('proposals', 'expire')}


def test_the_two_tables_agree_on_every_row():
    """This file's classification and the gate's are written independently; a row
    one of them allows a role and the other does not is a mistake in one of them."""
    for key, capability in SURFACE.items():
        for index, role in enumerate(ROLES):
            mine = VERDICT[capability][index]
            theirs = ALLOW if mmr_cli._ROLE_TABLE[key] in GRANTS[role] else DENY
            assert mine == theirs, (key, role, capability, mmr_cli._ROLE_TABLE[key])


@pytest.mark.parametrize('role', ROLES)
def test_every_row_is_judged_by_its_capability_and_nothing_else(role):
    """Exhaustive, role x row, aliases included: the gate allows exactly the rows
    whose capability the role is granted. (The by-argument commands are judged
    below, spelling by spelling; here they are what their row says.)"""
    for row in WALKED:
        namespace = _namespace(row)
        capability = mmr_cli._capability_of(row.command, namespace)
        if row.key[0] in BY_ARGUMENT:
            assert capability in ('READ', 'OPERATOR'), row
        else:
            assert capability == mmr_cli._ROLE_TABLE[row.key], row
        expected = ALLOW if capability in GRANTS[role] else DENY
        assert _verdict(row.command, namespace, role) == expected, (role, row, capability)
        assert (mmr_cli.role_verdict(role, capability) is None) == (expected == ALLOW)


@pytest.mark.parametrize('capability', sorted(CAPABILITIES) + [None])
def test_the_verdict_over_every_role_and_capability(capability):
    assert mmr_cli.role_verdict('operator', capability) is None
    for role in ROLES:
        refused = mmr_cli.role_verdict(role, capability) is not None
        assert refused == (capability not in GRANTS[role])
    for unknown in ('intern', 'auditor', '', 'proposer,approver', 'Proposer', ' proposer'):
        assert mmr_cli.role_verdict(unknown, capability) is not None      # the caller normalises; nothing else is a role


ALIASES = {'p': 'portfolio', 'c': 'close', 'strat': 'strategies', 'opt': 'options', 'fx': 'forex',
           'u': 'universe', 'bts': 'backtests', 'resize': 'resize-positions', 'w': 'watch',
           'mh': 'market-hours', 'fin': 'financials', 'bt': 'backtest', 'pos': 'positions',
           'snap': 'snapshot', 'prisk': 'portfolio-risk', 'psnap': 'portfolio-snapshot',
           'pdiff': 'portfolio-diff', 'scan-ideas': 'ideas'}


def test_an_alias_gets_its_commands_verdict():
    """A command reached by its short name is the same command. (`strat deploy`
    allowed where `strategies deploy` is refused would be the deny-list again.)"""
    walked = {(row.command, row.sub): row for row in WALKED}
    assert {row.command for row in WALKED if row.command != row.key[0]} - {'h', '?', 'quit', 'q'} == set(ALIASES)
    checked = 0
    for (command, sub), row in walked.items():
        if command not in ALIASES:
            continue
        full = walked[(ALIASES[command], sub)]
        assert row.key == full.key
        assert mmr_cli._capability_of(command, _namespace(row)) == mmr_cli._capability_of(
            full.command, _namespace(full)) is not None
        for role in ROLES:
            assert _verdict(command, _namespace(row), role) == _verdict(full.command, _namespace(full), role)
        checked += 1
    assert checked > 60
    # a sub-action's own alias, under the command's alias
    for command, sub, full in [('strat', 'list-files', 'available'), ('opt', 'exp', 'expirations'),
                               ('fx', 'snap', 'snapshot'), ('bts', 'metrics', 'help'), ('history', 'td', 'twelvedata')]:
        namespace = _namespace(walked[(command, sub)])
        assert mmr_cli._capability_of(command, namespace) == mmr_cli._ROLE_TABLE[(walked[(command, sub)].key[0], full)]
    for role in ROLES:
        assert _verdict('strat', _namespace(walked[('strat', 'deploy')]), role) == DENY
        assert _verdict('opt', _namespace(walked[('opt', 'buy')]), role) == DENY
        assert _verdict('resize', _namespace(walked[('resize', None)]), role) == DENY


@pytest.mark.parametrize('role', ROLES)
def test_a_sub_action_the_parser_does_not_have_is_refused(role):
    """No row, no command: a sub-action that is not the parser's is not read as the
    bare command (a READ) nor as anything else."""
    for command, dest in (('strategies', 'strat_action'), ('strat', 'strat_action'), ('data', 'data_action'),
                          ('proposals', 'proposals_action'), ('universe', 'uni_action')):
        for made_up in ('arm', 'flatten', 'Enable', 'list-all', '', 7):
            namespace = argparse.Namespace(command=command, json=False, **{dest: made_up})
            assert mmr_cli._capability_of(command, namespace) is None, (command, made_up)
            assert _verdict(command, namespace, role) == DENY, (command, made_up)
    # the one an older test of the gate used: `strategies` has no `list`
    namespace = argparse.Namespace(command='strategies', json=False, strat_action='list')
    assert _verdict('strategies', namespace, role) == DENY


def _risk_limit_flags() -> list:
    """Every option the real `risk` parser declares."""
    parser = _subparsers(mmr_cli.build_parser()).choices['risk']
    return [action.option_strings[-1] for action in parser._actions
            if action.option_strings and not isinstance(action, argparse._HelpAction)]


def test_risk_is_an_operator_act_with_any_limit_flag_its_parser_has():
    """Walked off the parser, so a limit added to `mmr risk` is covered the day it
    is added: with any of them the command SETS a live gate threshold."""
    flags = _risk_limit_flags()
    assert {spelling[1] for spelling, capability in BY_ARGUMENT['risk'] if capability == OPERATOR_ACT} == set(flags)
    parser = mmr_cli.build_parser()
    for flag in flags:
        for value in ('0', '1'):
            namespace = parser.parse_args(['risk', flag, value])
            assert mmr_cli._capability_of('risk', namespace) == 'OPERATOR', (flag, value)
            for role in ROLES:
                assert _verdict('risk', namespace, role) == DENY, (role, flag, value)
    bare = parser.parse_args(['risk'])
    assert mmr_cli._capability_of('risk', bare) == 'READ'
    assert all(_verdict('risk', bare, role) == ALLOW for role in ROLES)


@pytest.mark.parametrize('status', [False, True])
@pytest.mark.parametrize('reason', [None, 'reconciled against IB'])
@pytest.mark.parametrize('attest', [False, True])
def test_restore_ack_is_a_read_only_as_a_bare_status(status, reason, attest):
    argv = ['restore-ack'] + (['--status'] if status else []) + (['--reason', reason] if reason else []) + (
        ['--attest'] if attest else [])
    namespace = mmr_cli.build_parser().parse_args(argv)
    is_read = status and reason is None
    assert mmr_cli._capability_of('restore-ack', namespace) == ('READ' if is_read else 'OPERATOR')
    for role in ROLES:
        assert _verdict('restore-ack', namespace, role) == (ALLOW if is_read else DENY)


def test_a_refusal_says_which_role_and_which_command():
    """The shape callers and people read: "MMR_ROLE=<role>: <reason> — command <cmd> refused"."""
    parser = mmr_cli.build_parser()
    for role, argv in (('proposer', ['approve', '3']), ('approver', ['propose', 'BHP', 'BUY', '--market']),
                       ('proposer', ['to-market', '12']), ('approver', ['strategies', 'deploy', 'orb']),
                       ('proposer', ['risk', '--max-open-orders', '500'])):
        namespace = parser.parse_args(argv)
        with mock.patch.dict(os.environ, {'MMR_ROLE': role}):
            refusal = mmr_cli._role_allows(namespace.command, namespace)
        assert refusal.startswith(f'MMR_ROLE={role}: ') and refusal.endswith(f'command {argv[0]!r} refused'), refusal
    with mock.patch.dict(os.environ, {'MMR_ROLE': 'proposer'}):
        assert 'approve capability is absent from the proposer role' in mmr_cli._role_allows(
            'approve', parser.parse_args(['approve', '3']))
        assert 'no row' in mmr_cli._role_allows('flatten-and-reverse', argparse.Namespace(command='flatten-and-reverse'))
