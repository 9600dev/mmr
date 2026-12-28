"""Which commands change something, as the helpers know it. (BUG-75)

When the budget a helper gave its command runs out, the helper answers one of two
ways: a READ is answered as it always was ("ERROR: Command timed out after 30s -
trader_service may be unresponsive ...", or `{"data": null, "error": ...,
"timed_out": true}`), and a command that CHANGES something is answered UNKNOWN,
worded for what the command does. Which is which is a table in the helper module
(`_COMMAND_CLASS`, `_SUB_ACTION_CLASS`), written out by name: the helpers run in
an agent's process and cannot import the CLI's parser.

A table that is written out can go stale, in both directions and silently:

* a command the parser has and the table does not - it is then state-changing
  (the default), which is safe and is still a row somebody forgot to look at;
* a row the parser no longer has - a read row there means that a command of that
  name, the day it comes back as something that places an order, is answered
  "unresponsive: check connectivity, try again".

So the table is held to `build_parser()` here, both ways, with every alias; what
the helper reads as the command and sub-action of an argv is held to what the
real parser reads; and the two answers are pinned for every row.

Three ways to get this wrong that each fail a test below:

1. the value of a flag read as a sub-action (`backtests --sort-by score`: the
   listing, sorted - not something called `score`, which would be "never heard
   of" and state-changing);
2. a command the table has never heard of treated as a read;
3. an alias missing from the table's side of a state-changing command
   (`c`, `opt buy`, `strat enable`).
"""
from __future__ import annotations

import argparse
import asyncio
import contextlib
import io

import pytest
from hypothesis import assume, given, settings
from hypothesis import strategies as st

from agent_surface_harness import (PARSER, STATE_CHANGING_COMMANDS, cli_rows, command_of,  # noqa: F401 (fixtures)
                                   load_helpers, no_role_from_the_shell, nothing_leaves_the_process,
                                   outlives_its_budget, takes_a_number)

MODULE, _ = load_helpers(respond=outlives_its_budget)
READ, ORDER, CONTROL, OTHER = MODULE._READ, MODULE._ORDER, MODULE._CONTROL, MODULE._OTHER
ROWS = cli_rows()

# What a read whose budget ran out has always been answered, whole.
READ_EXPIRED = 'ERROR: Command timed out after {budget}s — trader_service may be unresponsive (check IB Gateway connectivity)'


def _read_expired_document(budget) -> dict:
    return {'data': None, 'error': f'timed out after {budget}s', 'timed_out': True}


def _subparsers(parser: argparse.ArgumentParser):
    return next((action for action in parser._actions if isinstance(action, argparse._SubParsersAction)), None)


TOP = _subparsers(PARSER).choices                          # command -> its parser, aliases included


def _options(parser: argparse.ArgumentParser) -> dict:
    """option string -> the number of values it takes, for the options of one parser."""
    return {name: (0 if action.nargs == 0 else 1)
            for action in parser._actions if action.option_strings
            and not isinstance(action, argparse._HelpAction) for name in action.option_strings}


def _canonical(command: str) -> str:
    return MODULE._COMMAND_ALIASES.get(command, command)


def _class_of(row) -> str:
    return MODULE._command_class(row.argv)


# --------------------------------------------------------------------------- the table against the parser

def test_every_command_of_the_parser_is_in_exactly_one_table():
    """Parser -> table: each command name the parser takes, aliases included, is
    classified by name - in the table of plain commands, or (itself or through
    its alias) in the table of commands whose sub-action decides."""
    plain, families = set(MODULE._COMMAND_CLASS), set(MODULE._SUB_ACTION_CLASS)
    assert not plain & families and not plain & set(MODULE._COMMAND_ALIASES)
    assert {_canonical(name) for name in TOP if name not in plain} == families
    assert plain <= set(TOP)


def test_every_row_of_the_tables_is_a_command_of_the_parser():
    """Table -> parser: no row names a command, an alias or a sub-action the parser
    does not have."""
    assert set(MODULE._COMMAND_CLASS) | set(MODULE._SUB_ACTION_CLASS) | set(MODULE._COMMAND_ALIASES) <= set(TOP)
    for alias, command in MODULE._COMMAND_ALIASES.items():
        assert TOP[alias] is TOP[command], f'{alias} is not an alias of {command}'


@pytest.mark.parametrize('command', sorted(MODULE._SUB_ACTION_CLASS))
def test_a_family_names_every_sub_action_of_its_command_and_no_other(command):
    """Both ways, per command: the sub-actions in the table are the parser's, each
    alias a row of its own; and the command alone (None) is classified too."""
    nested = _subparsers(TOP[command])
    named = set(MODULE._SUB_ACTION_CLASS[command])
    assert None in named
    assert named - {None} == (set(nested.choices) if nested is not None else set())


def test_the_commands_with_sub_actions_are_the_families_and_one_more():
    """`risk` has no sub-action in the parser and is a family all the same: alone it
    shows the limits, and every argument it takes sets one."""
    with_sub_actions = {name for name, parser in TOP.items() if _subparsers(parser) is not None}
    assert {_canonical(name) for name in with_sub_actions} == set(MODULE._SUB_ACTION_CLASS) - {'risk'}
    assert MODULE._SUB_ACTION_CLASS['risk'] == {None: READ}
    assert set(_options(TOP['risk'])) and not [a for a in TOP['risk']._actions
                                               if not a.option_strings]      # options only, each sets a limit


def test_the_options_that_may_stand_before_a_sub_action_are_the_parsers():
    """The helper skips them - and their values - on its way to the sub-action. Both
    ways: the two commands that take options of their own before a sub-action, with
    the number of values each takes; and the options before the command."""
    theirs = {_canonical(name): _options(parser) for name, parser in TOP.items()
              if _subparsers(parser) is not None and _options(parser)}
    assert theirs == MODULE._OPTIONS_BEFORE_SUB_ACTION
    assert set(_options(PARSER)) == MODULE._GLOBAL_OPTIONS and set(_options(PARSER).values()) == {0}


@pytest.mark.parametrize('row', ROWS, ids=lambda row: row.label)
def test_the_helper_reads_the_command_and_sub_action_the_parser_reads(row):
    """Every (command, sub-action) the parser knows, in the shortest argv it accepts
    - also behind `--json`: what the helper takes for the command and its
    sub-action is what the real parser makes of it."""
    command, action = command_of(row.argv)
    assert MODULE._command_words(row.argv) == (_canonical(command), action)
    assert MODULE._command_words(['--json', *row.argv]) == (_canonical(command), action)
    assert MODULE._command_words(['--debug', '--json', *row.argv]) == (_canonical(command), action)


# --------------------------------------------------------------------------- a flag's value is not a sub-action

_FAMILIES_WITH_OPTIONS = sorted(name for name, parser in TOP.items()
                                if _subparsers(parser) is not None and _options(parser))
_WORDS = ['show', 'expire', 'list', 'archive', 'delete', 'score', 'time', 'PENDING', 'orb', 'BHP', '7']


@st.composite
def _argv_with_options_before_the_sub_action(draw):
    command = draw(st.sampled_from(_FAMILIES_WITH_OPTIONS))
    parser = TOP[command]
    argv = [command]
    for action in draw(st.lists(st.sampled_from([a for a in parser._actions if a.option_strings
                                                 and not isinstance(a, argparse._HelpAction)]), max_size=5)):
        if action.nargs == 0:
            argv.append(action.option_strings[0])
            continue
        value = (draw(st.sampled_from(sorted(action.choices))) if action.choices
                 else str(draw(st.integers(1, 99))) if takes_a_number(action) else draw(st.sampled_from(_WORDS)))
        argv.extend([f'{action.option_strings[0]}={value}'] if draw(st.booleans())
                    else [action.option_strings[0], value])
    tail = draw(st.sampled_from([row for row in ROWS if row.command == command]))
    return argv + list(tail.argv[1:])


def test_the_families_with_options_of_their_own_are_these():
    assert _FAMILIES_WITH_OPTIONS == ['backtests', 'bts', 'proposals']


@settings(max_examples=300, deadline=None)
@given(argv=_argv_with_options_before_the_sub_action())
def test_whatever_options_stand_before_it_the_sub_action_is_the_one_the_parser_reads(argv):
    """`backtests --sort-by show --limit 7 delete 1`, `proposals --status=EXPIRED
    expire`: for ANY options of the command, with values that are themselves names
    of sub-actions, the helper finds the sub-action the real parser finds - and so
    files the argv in the same class as the plain command."""
    try:
        with contextlib.redirect_stderr(io.StringIO()):
            command, action = command_of(argv)
    except SystemExit:                                   # a pair the parser refuses (--all with --archived)
        assume(False)
    assert MODULE._command_words(argv) == (_canonical(command), action)
    assert MODULE._command_class(argv) == MODULE._SUB_ACTION_CLASS[_canonical(command)][action]


@pytest.mark.parametrize('argv', [
    ['backtests', '--sort-by', 'score', '--limit', '20'], ['--json', 'backtests', '--sort-by', 'score'],
    ['bts', '--strategy', 'delete'], ['proposals', '--status', 'EXPIRED'], ['proposals', '--all'],
    ['proposals', '--limit=5'], ['backtests', '--sweep', '7', '--archived'],
], ids=' '.join)
def test_a_listing_with_options_is_a_read(argv):
    """The value of a flag is never taken for a sub-action: these are listings."""
    assert MODULE._command_words(argv)[1] is None and MODULE._command_class(argv) == READ


@pytest.mark.parametrize('argv', [
    ['proposals', '--all', 'expire'], ['proposals', '--status', 'PENDING', 'expire'],
    ['backtests', '--sort-by', 'time', 'delete', '7'], ['bts', '--all', 'archive', '7'],
], ids=' '.join)
def test_a_change_behind_options_is_still_a_change(argv):
    assert MODULE._command_class(argv) == OTHER


# --------------------------------------------------------------------------- what the table says

def test_every_command_the_harness_calls_state_changing_is_one_here():
    """The harness's own list (the commands that change something at the broker, in
    the proposal store or in the strategy roster, aliases included) - every one is
    a change in the helper's table, under the alias as under the name."""
    for row in ROWS:
        if (row.command, row.action) in STATE_CHANGING_COMMANDS:
            assert _class_of(row) != READ, row.label


# The brief's two named classes, by the names an agent can type.
PLACES_ORDERS = {('buy', None), ('sell', None), ('approve', None), ('close', None), ('c', None),
                 ('close-all-positions', None), ('resize-positions', None), ('resize', None), ('to-market', None),
                 ('protect', None), ('options', 'buy'), ('options', 'sell'), ('opt', 'buy'), ('opt', 'sell')}
TAKES_EFFECT = ({('cancel', None), ('cancel-all', None), ('reject', None)}
                | {(command, action) for command in ('strategies', 'strat')
                   for action in ('enable', 'disable', 'reload', 'deploy', 'undeploy')})


def test_the_two_named_classes_are_exactly_these_commands():
    by_class: dict = {}
    for row in ROWS:
        by_class.setdefault(_class_of(row), set()).add((row.command, row.action))
    assert by_class[ORDER] == PLACES_ORDERS
    assert by_class[CONTROL] == TAKES_EFFECT
    assert set(by_class) == {READ, ORDER, CONTROL, OTHER}


# The reads, by name: a row that moves in or out of this list is looked at.
READS = {
    'portfolio', 'p', 'positions', 'pos', 'orders', 'trades', 'fees', 'snapshot', 'snap', 'snapshot-batch', 'recent', 'glance', 'depth',
    'resolve', 'listen', 'watch', 'w', 'account', 'status', 'verify', 'preflight', 'market-hours', 'mh', 'logs',
    'news', 'news-fetch', 'news-search', 'news-enrich', 'news-universe', 'movers', 'scan', 'ideas', 'scan-ideas',
    'portfolio-risk', 'prisk', 'reconcile', 'portfolio-snapshot', 'psnap', 'portfolio-diff', 'pdiff', 'stream',
    'help', 'h', '?', 'exit', 'quit', 'q', 'risk',
    'strategies', 'strategies intents', 'strategies available', 'strategies avail', 'strategies list-files',
    'strategies inspect', 'strategies signals', 'strategies pnl', 'strategies fills',
    'diagnose', 'diagnose portfolio', 'filter', 'filter show', 'session', 'session limits',
    'history', 'history list', 'history ls',
    'financials', 'financials balance', 'financials income', 'financials cashflow', 'financials ratios',
    'financials filing',
    'options', 'options expirations', 'options exp', 'options chain', 'options snapshot', 'options snap',
    'options implied',
    'forex', 'forex snapshot', 'forex snap', 'forex snapshot-all', 'forex movers', 'forex quote', 'forex convert',
    'proposals', 'proposals show', 'group', 'group list', 'group show',
    'triggers', 'triggers list', 'triggers calls', 'triggers results', 'triggers prompt', 'reservations', 'reservations list',
    'universe', 'universe list', 'universe show', 'sweep', 'sweep list', 'sweep show', 'sweep overfit',
    'sweep watch', 'backtests', 'backtests list', 'backtests show', 'backtests confidence', 'backtests compare',
    'backtests help', 'backtests metrics', 'data', 'data summary', 'data query', 'data status',
}


def _named(row) -> str:
    return ' '.join(word for word in (_canonical(row.command), row.action) if word)


def test_the_reads_are_these_and_every_other_command_changes_something():
    assert {_named(row) for row in ROWS if _class_of(row) == READ} == READS


def test_risk_with_a_limit_to_set_is_not_a_read():
    assert MODULE._command_class(['risk']) == READ and MODULE._command_class(['--json', 'risk']) == READ
    assert MODULE._command_class(['risk', '--max-open-orders', '5']) == OTHER
    assert MODULE._command_class(['risk', '--max-leverage=2']) == OTHER


@pytest.mark.parametrize('argv', [
    [], ['--json'], ['liquidate'], ['Buy', 'BHP'], ['strategies', 'arm', 'orb'], ['data', 'purge'],
    ['--jso', 'portfolio'], ['backtests', '--sort', 'score'], ['options', '--expiration', '2027-01-15', 'buy'],
    ['universe', 'drop', 'x'], ['portfolio-snapshots'],
], ids=lambda argv: ' '.join(argv) or '(nothing)')
def test_what_the_table_has_never_heard_of_is_state_changing(argv):
    """A new command, a mistyped one, an option the tables do not know where a
    sub-action is expected, no command at all: never a read. Its expiry is the
    verdict, not "unresponsive"."""
    assert MODULE._command_class(argv) == OTHER
    verdict = MODULE._unknown_verdict(argv, 30)
    assert verdict.startswith('UNKNOWN: ') and 'unresponsive' not in verdict
    assert MODULE._run_cli_sync(*argv, timeout=30) == verdict


# --------------------------------------------------------------------------- the two answers, for every row

@pytest.mark.parametrize('row', [row for row in ROWS if _class_of(row) == READ], ids=lambda row: row.label)
def test_a_read_whose_budget_ran_out_is_answered_as_it_always_was(row):
    """Byte for byte, in both forms, whatever the budget: no UNKNOWN, no new field."""
    assert MODULE._unknown_verdict(row.argv, 30) is None
    assert MODULE._run_cli_sync(*row.argv, timeout=30) == READ_EXPIRED.format(budget=30)
    assert MODULE._run_cli_sync(*row.argv, timeout=12) == READ_EXPIRED.format(budget=12)
    assert MODULE._run_cli_json_sync(*row.argv, timeout=60) == _read_expired_document(60)


_FOLLOWS = {ORDER: 'MAY HAVE BEEN EXECUTED', CONTROL: 'MAY HAVE TAKEN EFFECT', OTHER: 'may have completed'}


@pytest.mark.parametrize('row', [row for row in ROWS if _class_of(row) != READ], ids=lambda row: row.label)
def test_a_change_whose_budget_ran_out_is_answered_unknown_in_the_words_of_its_class(row):
    """Every state-changing row, in both forms: one line that opens with UNKNOWN and
    names the command, says what may have happened in the words of its class, and
    never the old diagnosis. The document keeps the three fields a timeout always
    had and gains the verdict."""
    text = MODULE._run_cli_sync(*row.argv, timeout=90)
    assert text.startswith(f'UNKNOWN: `{_named(row)}` timed out after 90s in the helper, ') and '\n' not in text
    assert _FOLLOWS[_class_of(row)] in text
    assert [phrase for phrase in _FOLLOWS.values() if phrase in text] == [_FOLLOWS[_class_of(row)]]
    assert 'Do NOT retry blindly' in text and 'reconcile' in text
    assert 'unresponsive' not in text and 'connectivity' not in text
    assert MODULE._run_cli_json_sync(*row.argv, timeout=90) == {
        'data': None, 'error': 'timed out after 90s', 'timed_out': True, 'outcome': 'UNKNOWN', 'message': text}


_ANYTHING_AFTER = st.lists(st.one_of(
    st.sampled_from(['--market', '--quantity', '300', '--yes', '--json', 'BHP', '--reason', 'timed out', 'status',
                     'portfolio', '--dry-run', 'show', 'list', '--limit', '171.25', 'unresponsive?', '-q', '5']),
    st.text(alphabet='abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 -_=.:/"\'', max_size=12)),
    max_size=6)


@settings(max_examples=400, deadline=None)
@given(row=st.sampled_from([row for row in ROWS if _class_of(row) != READ]), more=_ANYTHING_AFTER,
       budget=st.integers(1, 14400), as_json=st.booleans())
def test_whatever_follows_a_state_changing_command_its_expiry_is_the_verdict(row, more, budget, as_json):
    """For EVERY state-changing command and ANY arguments after it (words that name
    reads among them), at any budget: the answer contains UNKNOWN and `retry` and
    neither `unresponsive` nor `connectivity`, and what the caller typed is not in
    it - only the command's name is."""
    argv = [*row.argv, *more]
    answer = (MODULE._run_cli_json_sync(*argv, timeout=budget)['message'] if as_json
              else MODULE._run_cli_sync(*argv, timeout=budget))
    assert answer == MODULE._unknown_verdict(row.argv, budget)
    assert answer.startswith('UNKNOWN: ') and 'retry' in answer
    assert 'unresponsive' not in answer and 'connectivity' not in answer


@settings(max_examples=200, deadline=None)
@given(row=st.sampled_from([row for row in ROWS if _class_of(row) == READ and row.command != 'risk'
                            and _canonical(row.command) not in MODULE._SUB_ACTION_CLASS]),
       more=_ANYTHING_AFTER, budget=st.integers(1, 14400))
def test_whatever_follows_a_plain_read_it_never_receives_the_verdict(row, more, budget):
    """A read that takes no sub-action stays a read whatever is typed after it
    (`snapshot buy`, `listen cancel-all`): the answer is the one it always was."""
    argv = [*row.argv, *more]
    assert MODULE._run_cli_sync(*argv, timeout=budget) == READ_EXPIRED.format(budget=budget)
    assert MODULE._run_cli_json_sync(*argv, timeout=budget) == _read_expired_document(budget)


# --------------------------------------------------------------------------- the helpers that read

def _expired(call):
    module, fake = load_helpers(respond=outlives_its_budget)
    answer = asyncio.run(call(module.MMRHelpers))
    (run,) = fake.runs
    return answer, run


@pytest.mark.parametrize('name,call,argv', [
    ('backtests_list', lambda h: h.backtests_list(), ['--json', 'backtests', '--sort-by', 'score', '--limit', '25']),
    ('backtests_list by sharpe', lambda h: h.backtests_list(sort_by='sharpe', limit=5, strategy='show'),
     ['--json', 'backtests', '--sort-by', 'sharpe', '--limit', '5', '--strategy', 'show']),
    ('risk', lambda h: h.risk(), ['--json', 'risk']),
    ('session_status', lambda h: h.session_status(), ['--json', 'session']),
    ('portfolio', lambda h: h.portfolio(), ['--json', 'portfolio']),
    ('orders', lambda h: h.orders(), ['--json', 'orders']),
    ('proposals', lambda h: h.proposals(all_statuses=True), ['--json', 'proposals', '--all']),
    ('sweeps_list', lambda h: h.sweeps_list(), ['--json', 'sweep', 'list', '--limit', '25']),
], ids=lambda value: value if isinstance(value, str) else None)
def test_a_helper_that_reads_a_document_answers_an_expiry_as_it_always_did(name, call, argv):
    """The helpers the first version of this repair got wrong, and their neighbours:
    the same command on the same budget, and the three fields - nothing added."""
    answer, run = _expired(call)
    assert run.cli_argv == argv and run.timeout == 30
    assert answer == {'data': None, 'error': 'timed out after 30s', 'timed_out': True}


@pytest.mark.parametrize('name,call,argv', [
    ('session_limits', lambda h: h.session_limits(), ['session', 'limits']),
    ('positions', lambda h: h.positions(), ['positions']),
    ('account', lambda h: h.account(), ['account']),
    ('universe_list', lambda h: h.universe_list(), ['universe', 'list']),
    ('options_expirations', lambda h: h.options_expirations('AAPL'), ['options', 'expirations', 'AAPL']),
    ('cli: listen', lambda h: h.cli('listen AMD --topic ticker'), ['listen', 'AMD', '--topic', 'ticker']),
    ('cli: watch', lambda h: h.cli('watch'), ['watch']),
    ('cli: history ls', lambda h: h.cli('history ls'), ['history', 'ls']),
    ('cli: opt exp', lambda h: h.cli('opt exp AAPL'), ['opt', 'exp', 'AAPL']),
    ('cli: strat avail', lambda h: h.cli('strat avail'), ['strat', 'avail']),
    ('cli: reservations list', lambda h: h.cli('reservations list'), ['reservations', 'list']),
    ('cli: filter show', lambda h: h.cli('filter show'), ['filter', 'show']),
    ('cli: sweep overfit', lambda h: h.cli('sweep overfit 7'), ['sweep', 'overfit', '7']),
    ('cli: fin ratios', lambda h: h.cli('fin ratios AAPL'), ['fin', 'ratios', 'AAPL']),
    ('cli: fx quote', lambda h: h.cli('fx quote EUR USD'), ['fx', 'quote', 'EUR', 'USD']),
    ('cli: mh', lambda h: h.cli('mh'), ['mh']),
    ('cli: u show', lambda h: h.cli('u show portfolio'), ['u', 'show', 'portfolio']),
    ('cli: bts', lambda h: h.cli('bts --sort-by time'), ['bts', '--sort-by', 'time']),
], ids=lambda value: value if isinstance(value, str) else None)
def test_a_helper_that_reads_text_answers_an_expiry_as_it_always_did(name, call, argv):
    """A read through a text helper or the escape hatch - by name and by alias: the
    same command, the same 30 s, the same sentence."""
    answer, run = _expired(call)
    assert run.cli_argv == argv and run.timeout == 30
    assert answer == 'ERROR: Command timed out after 30s — trader_service may be unresponsive ' \
                     '(check IB Gateway connectivity)'


@pytest.mark.parametrize('name,call,command', [
    ('universe_create', lambda h: h.universe_create('mining'), 'universe create'),
    ('universe_remove', lambda h: h.universe_remove('mining', 'BHP'), 'universe remove'),
    ('group_delete', lambda h: h.group_delete('mining'), 'group delete'),
    ('group_add', lambda h: h.group_add('mining', ['BHP', 'RIO']), 'group add'),
    ('cli: close', lambda h: h.cli('close BHP --yes'), 'close'),
    ('cli: c', lambda h: h.cli('c 1'), 'c'),
    ('cli: to-market', lambda h: h.cli('to-market 12345'), 'to-market'),
    ('cli: protect', lambda h: h.cli('protect BHP --stop 40'), 'protect'),
    ('cli: opt sell', lambda h: h.cli('opt sell AAPL -e 2027-01-15 -s 250 -r C -q 5 --market'), 'options sell'),
    ('cli: strat enable', lambda h: h.cli('strat enable orb'), 'strategies enable'),
    ('cli: session set', lambda h: h.cli('session set base_position_size_pct 0.02'), 'session set'),
    ('cli: u delete', lambda h: h.cli('u delete mining'), 'universe delete'),
], ids=lambda value: value if isinstance(value, str) else None)
def test_a_helper_that_changes_something_answers_an_expiry_unknown(name, call, command):
    """Changes that have no row in the tables of the verdict file - catalogue writes,
    and orders and strategy control typed into the escape hatch under an alias."""
    answer, _ = _expired(call)
    assert answer.startswith(f'UNKNOWN: `{command}` timed out after ') and 'unresponsive' not in answer


def test_universe_remove_states_a_conid_only_when_it_is_given_one():
    """`universe_remove(name, symbol)` types what it always typed; with `conid=` it adds
    `--conid N`, which the command needs when the ticker has two listings in that universe
    (BUG-97, decision 9). The option is the parser's, and still a state-changing command."""
    _, run = _expired(lambda h: h.universe_remove('mining', 'BHP'))
    assert run.cli_argv == ['universe', 'remove', 'mining', 'BHP']
    answer, run = _expired(lambda h: h.universe_remove('mining', 'BHP', conid=4036812))
    assert run.cli_argv == ['universe', 'remove', 'mining', 'BHP', '--conid', '4036812']
    assert answer.startswith('UNKNOWN: `universe remove` timed out after ')
    assert PARSER.parse_args(run.cli_argv).conid == 4036812
    _, run = _expired(lambda h: h.universe_remove('mining', 'BHP', conid=0))
    assert run.cli_argv == ['universe', 'remove', 'mining', 'BHP', '--conid', '0']


def test_a_document_helper_that_changes_something_keeps_its_three_fields_and_gains_the_verdict():
    """`data download`, through the helper that hands back the JSON text."""
    import json
    answer, run = _expired(lambda h: h.data_download(['BHP'], days=30, progress=False))
    document = json.loads(answer)
    assert (document['data'], document['error'], document['timed_out']) == (None, f'timed out after {run.timeout}s',
                                                                             True)
    assert document['outcome'] == 'UNKNOWN' and document['message'].startswith('UNKNOWN: `data download` timed out')
    assert set(document) == {'data', 'error', 'timed_out', 'outcome', 'message'}
