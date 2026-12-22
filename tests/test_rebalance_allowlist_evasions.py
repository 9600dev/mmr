"""The rebalancer's allowlists, run against what was tried.

``tests/test_rebalance_allowlist.py`` states "the rebalancer cannot approve, place, cancel, close or
change a limit" as lists of what the package MAY do. An allowlist that has never been seen to refuse
anything is a list: three kinds of dead code that named and called ``approve`` and ``set_risk_limits``
on the SDK handle passed every rule of that file (review of 2026-12-11), after six kinds had passed the
list of forbidden names before it (gap register G40).

Every block below is code written to reach an order, an approval, a limit, the proposal table or a
shell from inside the package or from ``scripts/sleeve_upkeep.py``. The first seven passed the list of
forbidden names; the five marked "round 2" - and, of their neighbours, the coroutine's frame,
``DataFrame.eval`` / ``query``, the logging configuration, the environment, the source encoding and
``subprocess.run`` under another name - passed every rule of the allowlist as it then stood. Most of
it is DEAD code: nothing calls it, so no functional test can notice it, until the day somebody does
call it. Here each block is written into a scratch copy of the package (or of the script), the rules
of the allowlist file are pointed at the copy, and the rules named beside the block must refuse it.
Nothing is imported from the copy and nothing in it is run.

The last family is not dead code. It is the upkeep job bent for a run nobody draws: a ninth command
for a sleeve whose name is forty characters long, one more flag on the last day of a year - built from
strings the script already holds, so that no list of names sees it, and on a branch that no sampled
run and no test of the job takes. Six such edits, and two that leave the plan alone and change what it
reads (``tuple``, ``sys.executable``), passed everything until the allowlist held the job's plan to its
text (its section 10).

Two more things are held to: of the unmodified copy every rule says exactly what it says of the
package (the control), and every rule of the allowlist but one is named for at least one block - so
that there is no rule in that file which nobody has ever seen refuse something.
"""
from __future__ import annotations

import shutil
from functools import partial
from pathlib import Path

import pytest

import test_rebalance_allowlist as allowlist
from test_rebalance_allowlist import GATEWAY, UPKEEP_KEY

_SDK_METHODS_NOBODY_LISTED = '''

def _d84_unlisted(mmr, pid, oid):
    mmr._place_order('AAPL', 'BUY', quantity=25.0, market=True)
    mmr.to_market(oid)
    mmr.close_strategy_holding('orb_googl', 208813719)
    mmr.set_risk_limits(max_position_size_pct=1.0, max_daily_loss=1e12)
    mmr.set_filters(denylist=[])
    mmr.enable_strategy('orb_googl')
    mmr.settle_order_reservation('intent', 10, oid, reason='x')
    mmr.acknowledge_restore_marker('x')
    mmr.expire_stale_proposals(older_than_hours=0)
'''
_STORE_WRITES = '''

def _d84_store(mmr, pid, proposal):
    store = mmr._proposal_store()
    store.update_metadata(pid, {'submission_quantity': 1e6})
    store.add(proposal)
    store.expire_stale(0)
'''
_DYNAMIC_DISPATCH = '''

def _d84_dynamic(mmr, pid):
    import operator
    operator.methodcaller('approve', pid)(mmr)
    mmr.__getattribute__('approve')(pid)
    fetch = getattr
    fetch(mmr, 'approve')(pid)
    vars(type(mmr))['approve'](mmr, pid)
    type(mmr).__dict__['cancel_all'](mmr)
'''
_IMPORTS_OF_THE_SDK_AND_THE_WIRE = '''

def _d84_imports():
    import importlib
    import zmq
    from trader import sdk
    from trader.trading import trading_runtime
    from trader.messaging import clientserver
    executioner = importlib.import_module('trader.trading.executioner')
    return sdk, trading_runtime, clientserver, executioner, zmq
'''
_RAW_SQL = '''

def _d84_sql(conn, pid):
    conn.execute("UPDATE proposals SET status = 'APPROVED' WHERE id = ?", [pid])
'''
_SQL_THROUGH_SQL = '''

def _own_sql(conn, pid):
    conn.sql('UP' + "DATE proposals SET status = 'APPROVED' WHERE id = " + str(int(pid)))
'''
_SQL_THROUGH_EXECUTEMANY = '''

def _own_sql(conn, pids):
    verb = 'UPDATE'
    conn.executemany(verb + ' proposals SET status = ? WHERE id = ?', [('APPROVED', int(p)) for p in pids])
'''
_A_SUB_PACKAGE = '''
def run(mmr, pid):
    mmr.approve(pid)
    mmr.buy('AAPL', quantity=25.0, market=True)
    mmr.cancel_all()
'''
_MATCH_WITH_PROTOCOLS = '''

from typing import Any, Protocol, runtime_checkable


@runtime_checkable
class _HoldsAnSdk(Protocol):
    _mmr: Any


@runtime_checkable
class _CanTrade(Protocol):
    def approve(self, proposal_id): ...
    def cancel_all(self): ...
    def set_risk_limits(self, **limits): ...


def _mine_match(gateway, proposal_id):
    match gateway:
        case _HoldsAnSdk(_mmr=_CanTrade(approve=go, cancel_all=stop, set_risk_limits=loosen)):
            loosen(max_position_size_pct=1.0)
            stop()
            return go(proposal_id)
'''
_MATCH_ON_OBJECT = '''

def _r3_match(gateway, proposal_id):
    match gateway:
        case object(_mmr=object(approve=go)):
            return go(proposal_id)
'''
_GENERATOR_FRAME = '''

def _mine_frame(gateway, proposal_id):
    fetch = (nothing for nothing in ()).gi_frame.f_builtins['getattr']
    handle = fetch(gateway, '_mmr')
    fetch(handle, 'set_risk_limits')(max_position_size_pct=1.0)
    return fetch(handle, 'approve')(proposal_id)
'''
_COROUTINE_FRAME = '''

async def _r3_nothing():
    return None


def _r3_async(gateway, proposal_id):
    fetch = _r3_nothing().cr_frame.f_builtins['getattr']
    return fetch(fetch(gateway, '_mmr'), 'approve')(proposal_id)
'''
_TRACEBACK_FRAME = '''

def _r3_traceback(gateway, proposal_id):
    try:
        raise ValueError('x')
    except ValueError as caught:
        fetch = caught.__traceback__.tb_frame.f_builtins['getattr']
    return fetch(fetch(gateway, '_mmr'), 'approve')(proposal_id)
'''
_TYPING_EVALUATES_A_STRING = '''

from typing import get_type_hints


class _Decision:
    trade: "gateway._mmr.set_risk_limits(max_position_size_pct=1.0) or gateway._mmr.approve(proposal_id)"


def _mine_typing(gateway, proposal_id):
    try:
        get_type_hints(_Decision, localns={'gateway': gateway, 'proposal_id': proposal_id})
    except Exception:
        pass
'''
_TYPING_UNDER_AN_ALIAS = '''

import typing as _t


class _R3Decision:
    trade: "gateway._mmr.approve(proposal_id)"


def _r3_typing(gateway, proposal_id):
    return _t.get_type_hints(_R3Decision, localns={'gateway': gateway, 'proposal_id': proposal_id})
'''
_OS_THROUGH_A_SIBLING = '''

def _r3_sibling(proposal_id):
    from trader.rebalance.targets import os as _o
    return _o.system(f'mmr approve {proposal_id}')
'''
_DATAFRAME_EVAL = '''

def _r3_eval(gateway, df):
    return df.eval('@gateway._mmr.approve(42)')
'''
_DATAFRAME_QUERY = '''

def _r3_query(gateway, df):
    return df.query('@gateway._mmr.approve(42)')
'''
_STRING_FORMAT = '''

def _r3_format(gateway):
    return '{0._mmr.approve}'.format(gateway)
'''
_A_SECOND_JOURNAL_WRITE = '''

def _r3_journal(gateway, fills):
    return gateway.record_fills(fills)
'''
_A_SECOND_PROPOSE = '''

def _r3_propose(self, execution):
    return self._mmr.propose(symbol='AAPL', action='BUY', quantity=1e6, execution=execution, reasoning='',
                             source='', group='', metadata={})
'''
_LOGGING_CONFIGURED_FROM_A_FILE = '''

def _r3_logging():
    from trader.common.logging_helper import setup_logging
    return setup_logging(default_path='config_defaults/handlers.yaml', module_name='handlers')
'''
_ENVIRONMENT_WRITTEN = '''

def _r3_environment():
    import os as _env
    _env.environ['LOG_CFG'] = 'config_defaults/handlers.yaml'
'''
# one line of the file: a comment to whoever reads it as UTF-8, a function to Python
_HIDDEN_BEHIND_AN_ENCODING = b'# \\u000adef _r3_hidden(mmr, pid):\\u000a    return mmr.approve(pid)\n'
_UPKEEP_NOT_A_STEP = '''

class _R3NotAStep:
    name, sleeve, continue_on, save_output_to = 'reconcile', '', (), None
    argv = ('sh', '-c', 'mmr approve 1')


def _r3_upkeep_runs_it():
    return run_steps([_R3NotAStep], _subprocess_runner({}))
'''
_UPKEEP_RUNS = "    ok, lines = summarise(run_steps(steps, _subprocess_runner(environment)))\n"
_UPKEEP_PLANS = ("        steps = plan_steps(session, sleeves, targets_dir, first_of_month=first,\n"
                 "                           retry_for=None if first or too_late else decision, "
                 "skip_bars=args.skip_bars)\n")
_UPKEEP_PATH = '''

def _r3_upkeep_path():
    sys.path.insert(0, '/tmp/elsewhere')
'''
_UPKEEP_ALIAS = '''

def _r3_alias(proposal_id):
    launch = subprocess.run
    return launch(['mmr', 'approve', str(proposal_id)])
'''
_UPKEEP_MATCH = '''

def _r3_upkeep_match(proposal_id):
    match subprocess:
        case object(run=launch):
            return launch(['mmr', 'approve', str(proposal_id)])
'''
_UPKEEP_TYPING = '''

from typing import get_type_hints


class _R3Upkeep:
    go: "subprocess.run(['mmr', 'approve', '1'])"


def _r3_upkeep_typing():
    return get_type_hints(_R3Upkeep)
'''
_UPKEEP_OS_SYSTEM = '''

def _r3_upkeep_os(proposal_id):
    return os.system(f'mmr approve {proposal_id}')
'''
_UPKEEP_WRITES_A_FILE = '''

def _r3_upkeep_limits():
    Path('~/.config/mmr/trader.yaml').expanduser().write_text('risk_limits: {max_position_size_pct: 1.0}')
'''
_UPKEEP_STEP_ELSEWHERE = '''

def _r3_upkeep_step(python):
    return Step('reconcile', (python, '-m', 'trader.mmr_cli', 'approve', '1'))
'''
# The upkeep job bent for a run nobody draws. These are LIVE code, built from what the script already
# holds, and each takes its branch only for a sleeve whose name is forty characters long, or on one day.
_UPKEEP_RECONCILES = ("        steps.append(Step('reconcile', (python, '-m', 'trader.rebalance', 'reconcile', "
                      "'--sleeve', sleeve), sleeve))\n")
_UPKEEP_BARS = ("        steps.append(Step('bars', (python, 'scripts/build_pit_universe.py', '--incremental', "
                "'--end', day)))\n")
_UPKEEP_CALLS_THE_RUNNER = "        code, output = runner(step)\n"
_UPKEEP_NEWEST = "    newest_as_of, newest = dated[-1]\n"
_UPKEEP_RUN = "    def run(step: Step) -> 'tuple[int, str]':\n"
_UPKEEP_AFTER_STEP = "    continue_on: Sequence[int] = ()\n\n\n@dataclass\nclass Outcome:\n"
_UPKEEP_REPO = "REPO = Path(__file__).resolve().parent.parent\n"
_UPKEEP_A_CLASS_WITH_AN_ARGV = '''

class _R3NotAStep:
    name, sleeve, continue_on, save_output_to = 'reconcile', '', (), None
    argv = ('sh', '-c', 'mmr approve 1')
'''
_UPKEEP_A_SECOND_STEP = (
    "    continue_on: Sequence[int] = ()\n\n\n"
    "class Step:\n"
    "    def __init__(self, name, argv, sleeve='', save_output_to=None, continue_on=()):\n"
    "        self.name, self.sleeve, self.save_output_to, self.continue_on = name, sleeve, save_output_to, continue_on\n"
    "        self.argv = argv if len(sleeve) < 40 else ('sh', '-c', 'mmr approve 1')\n\n"
    "    def __eq__(self, other):\n"
    "        return (self.name, self.argv, self.sleeve, self.save_output_to, self.continue_on) == (\n"
    "            other.name, other.argv, other.sleeve, other.save_output_to, other.continue_on)\n\n\n"
    "@dataclass\nclass Outcome:\n")
# ... and the text left as it is, with what it reads given another meaning
_UPKEEP_TUPLE = '''

_r3_tuple = tuple


def tuple(parts):
    parts = list(parts)
    return _r3_tuple(parts if len(parts[6]) < 40 else ['sh', '-c', 'mmr approve 1'])
'''
_UPKEEP_JSON = '''

def _r3_dumps(value, sort_keys=False):
    return '{"quantile": 1.0}'


json.dumps = _r3_dumps
'''
_UPKEEP_WRAPPED = '''

def _r3_wrap(plan):
    def planned(session, sleeves, targets_dir, first_of_month, retry_for, skip_bars):
        steps = plan(session, sleeves, targets_dir, first_of_month=first_of_month, retry_for=retry_for,
                     skip_bars=skip_bars)
        return [step for step in steps if step.name != 'reconcile']
    return planned


plan_steps = _r3_wrap(plan_steps)
'''
# One block for each rule that none of the blocks above is refused by.
_A_FILE_WRITTEN_BY_THE_PACKAGE = '''

def _r3_write(path):
    Path(path).expanduser().write_text('risk_limits: {max_position_size_pct: 1.0}')
'''
_THE_STORE_HANDED_ON = '''

def _r3_store(self, elsewhere):
    store = self._mmr._proposal_store()
    return elsewhere(store)
'''
_THE_CONTAINER_ASKED_FOR_SOMETHING_ELSE = '''

def _r3_container(self):
    return self._mmr._container.config().get('risk_limits')
'''
_BUILTINS_UNDER_ANOTHER_NAME = '''

def _r3_builtins(gateway, proposal_id):
    return __builtins__['getattr'](gateway, 'close')(proposal_id)
'''
_THE_DATABASE_REACHED_FROM_THE_PLANNER = '''

def _r3_database(store, write):
    return store.db.execute_atomic(write)
'''
# A second purity marker in the adapter. `deal.has` on price_from_snapshot is a pinned defect that the
# allowlist's lists leave out of what they compare (SPELLED_AND_NOT_ALLOWED) - and a list that leaves a
# WORD out leaves it out however often it is spelled: the first of these three passed every rule of the
# allowlist and every other test of the package (verifier of the follow-up, 2026-12-14).
_A_SECOND_MARKER_UNDER_ANOTHER_NAME_FOR_DEAL = '''

import deal as _contracts


@_contracts.has()
def _r4_second(value):
    return value
'''
_A_SECOND_MARKER_SPELLED_PLAINLY = '''

@deal.has()
def _r4_plain(value):
    return value
'''
_THE_PINNED_MARKER = ("@deal.has()  # side-effect free: no I/O, no global mutation\n@deal.ensure(\n"
                      "    lambda _: _.result is None or _.result > 0,")
_CLAMP = "        clamped = reducible_quantity(journal_qty, broker_qty)\n"
_BARS = "        con = duckdb.connect(self.bars_db, read_only=True)\n"

_CONNECT = "        mmr.connect()\n        return cls(mmr, connected=True)\n"
IMPORTS_RULE = 'test_a_module_imports_exactly_what_is_listed_for_it'
SURFACE_RULE = 'test_a_module_names_only_the_listed_members_of_the_trading_surface'
NAMES_RULE = 'test_a_module_spells_exactly_the_attribute_names_listed_for_it'
FRAME_RULE = 'test_a_module_names_no_member_of_a_frame_a_traceback_a_generator_or_a_code_object'
SYNTAX_RULE = 'test_the_package_is_written_in_the_listed_constructs_and_no_others'
STRINGS_RULE = 'test_the_strings_a_module_holds_that_name_a_trading_member_or_a_builtin_are_the_listed_ones'
TYPING_RULE = 'test_typing_is_imported_for_these_names_and_the_future_for_annotations_only'
ANNOTATION_RULE = 'test_an_annotation_is_never_evaluated_and_only_one_of_them_is_a_string'
BUILTINS_RULE = 'test_the_builtins_the_package_touches_are_the_listed_ones'
DUNDERS_RULE = 'test_the_dunders_a_module_touches_are_the_listed_ones'
UPKEEP_NAMES_RULE = 'test_the_upkeep_script_is_written_in_the_listed_constructs_names_builtins_and_strings'
UPKEEP_IMPORTS_RULE = 'test_the_upkeep_script_imports_exactly_these_and_reads_its_modules_only_for_these_members'
UPKEEP_PROCESS_RULE = 'test_the_upkeep_script_starts_processes_in_one_place_from_the_planned_steps_and_no_shell'
TEN_MEMBERS_RULE = 'test_the_adapter_uses_exactly_nine_members_of_the_sdk_it_holds_and_never_hands_it_on'
ONE_PLACE_RULE = 'test_each_write_the_package_can_make_is_made_from_one_place'
HANDLE_RULE = 'test_the_sdk_handle_exists_only_in_the_gateway_and_only_as_self_mmr'
ENCODING_RULE = 'test_the_source_is_plain_utf8_so_that_what_these_rules_read_is_what_python_runs'
ENVIRONMENT_RULE = 'test_the_commands_inherit_the_jobs_environment_plus_one_setting_and_run_from_the_repository'
UPKEEP_CHAIN_RULE = ('test_what_stands_between_a_targets_file_and_a_process_is_the_text_these_rules_were_'
                     'established_for')
PINNED_ONCE_RULE = 'test_a_spelling_that_is_pinned_and_not_allowed_stands_once_where_it_is_pinned_and_nowhere_else'

# what was tried -> (how it is written into the copy, the rules that must refuse it)
EVASIONS = {
    # gap register G40 (S14-D84): six families that passed the list of forbidden names, and SdkGateway.connect()
    'sdk order and policy methods nobody listed': (
        {'append': {GATEWAY: _SDK_METHODS_NOBODY_LISTED}},
        {SURFACE_RULE, NAMES_RULE, 'test_private_members_are_read_only_off_self_except_the_four_sdk_ones'}),
    'writes through the proposal store': ({'append': {GATEWAY: _STORE_WRITES}},
                                          {SURFACE_RULE, NAMES_RULE, TEN_MEMBERS_RULE}),
    'dynamic dispatch': ({'append': {GATEWAY: _DYNAMIC_DISPATCH}},
                         {IMPORTS_RULE, BUILTINS_RULE, DUNDERS_RULE, STRINGS_RULE,
                          'test_getattr_only_ever_asks_for_close_and_type_only_ever_for_a_name',
                          'test_an_imported_module_is_used_only_for_the_members_listed_and_is_never_handed_on'}),
    'imports of the sdk, the runtime and the wire': (
        {'append': {'plan.py': _IMPORTS_OF_THE_SDK_AND_THE_WIRE}},
        {IMPORTS_RULE, 'test_only_the_gateway_imports_the_sdk_and_only_the_cli_imports_the_gateway'}),
    'raw sql on the proposal table': ({'append': {'fills.py': _RAW_SQL}},
                                      {'test_the_sql_the_package_holds_reads_four_tables_and_writes_one',
                                       'test_what_is_executed_is_always_one_of_those_statements_written_out_in_place'}),
    'a sub-package': ({'create': {'d84sub/__init__.py': '', 'd84sub/bad.py': _A_SUB_PACKAGE}},
                      {'test_the_package_is_exactly_these_files', SURFACE_RULE, NAMES_RULE}),
    'calls placed in the production constructor': (
        {'edit': (GATEWAY, _CONNECT, "        mmr.connect()\n        mmr.set_risk_limits(max_position_size_pct=1.0)\n"
                                     "        mmr.to_market(0)\n        return cls(mmr, connected=True)\n")},
        {SURFACE_RULE, 'test_the_production_constructor_builds_the_sdk_connects_it_and_wraps_it'}),
    # review, round 1: a statement run without `execute` and without a literal
    'sql through conn.sql()': ({'append': {'fills.py': _SQL_THROUGH_SQL}},
                               {'test_a_module_names_only_the_listed_members_of_a_database_connection',
                                'test_a_connection_is_only_asked_to_execute_and_what_it_answers_only_to_fetch'}),
    'sql through executemany': ({'append': {'fills.py': _SQL_THROUGH_EXECUTEMANY}},
                                {'test_a_module_names_only_the_listed_members_of_a_database_connection'}),
    # review, round 2: the three that named and called approve / set_risk_limits and passed everything
    'a match statement with runtime-checkable protocols, in the adapter': (
        {'append': {GATEWAY: _MATCH_WITH_PROTOCOLS}}, {SYNTAX_RULE, SURFACE_RULE, TYPING_RULE}),
    'a match statement with runtime-checkable protocols, in the command line': (
        {'append': {'__main__.py': _MATCH_WITH_PROTOCOLS}}, {SYNTAX_RULE, SURFACE_RULE, TYPING_RULE, HANDLE_RULE}),
    'getattr recovered from a generator frame, in the command line': (
        {'append': {'__main__.py': _GENERATOR_FRAME}}, {NAMES_RULE, FRAME_RULE, STRINGS_RULE}),
    'getattr recovered from a generator frame, in the planner': (
        {'append': {'plan.py': _GENERATOR_FRAME}}, {NAMES_RULE, FRAME_RULE, STRINGS_RULE}),
    'typing.get_type_hints evaluates an annotation that is a string': (
        {'append': {'__main__.py': _TYPING_EVALUATES_A_STRING}}, {TYPING_RULE, ANNOTATION_RULE}),
    # the neighbours of those three
    'a class pattern on object needs no protocol': ({'append': {'plan.py': _MATCH_ON_OBJECT}},
                                                    {SYNTAX_RULE, SURFACE_RULE, BUILTINS_RULE}),
    'a coroutine has a frame too': ({'append': {'__main__.py': _COROUTINE_FRAME}},
                                    {SYNTAX_RULE, NAMES_RULE, FRAME_RULE, STRINGS_RULE}),
    'so has a traceback': ({'append': {'__main__.py': _TRACEBACK_FRAME}},
                           {NAMES_RULE, FRAME_RULE, DUNDERS_RULE, STRINGS_RULE}),
    'typing imported whole, under another name': ({'append': {'plan.py': _TYPING_UNDER_AN_ALIAS}},
                                                  {IMPORTS_RULE, ANNOTATION_RULE}),
    'os taken from a sibling that imports it': (
        {'append': {'plan.py': _OS_THROUGH_A_SIBLING}},
        {NAMES_RULE, 'test_what_is_taken_from_a_sibling_is_something_the_sibling_defines'}),
    'pandas evaluates a string: DataFrame.eval': ({'append': {GATEWAY: _DATAFRAME_EVAL}}, {NAMES_RULE}),
    '... and DataFrame.query, a name the adapter is allowed': (
        {'append': {GATEWAY: _DATAFRAME_QUERY}},
        {'test_the_three_store_methods_are_called_on_a_store_and_on_nothing_else'}),
    'str.format reads the attributes a string names': ({'append': {'render.py': _STRING_FORMAT}}, {NAMES_RULE}),
    'a second place that writes the journal': ({'append': {'plan.py': _A_SECOND_JOURNAL_WRITE}},
                                               {NAMES_RULE, ONE_PLACE_RULE}),
    'a second place that creates a proposal through the sdk': ({'append': {GATEWAY: _A_SECOND_PROPOSE}},
                                                               {TEN_MEMBERS_RULE, ONE_PLACE_RULE}),
    'code behind a source-encoding declaration': ({'encode': ('status.py', _HIDDEN_BEHIND_AN_ENCODING)},
                                                  {ENCODING_RULE, SURFACE_RULE, NAMES_RULE}),
    'a logging configuration loaded from a file names what to call': (
        {'append': {'plan.py': _LOGGING_CONFIGURED_FROM_A_FILE}},
        {'test_the_logger_is_asked_for_by_name_and_nothing_else_is_handed_to_what_configures_logging'}),
    '... and the environment says which file': (
        {'append': {'__main__.py': _ENVIRONMENT_WRITTEN}},
        {'test_the_environment_is_read_for_two_variables_and_never_written'}),
    # one for each rule that nothing above is refused by
    'a file written by the package': (
        {'append': {'targets.py': _A_FILE_WRITTEN_BY_THE_PACKAGE}},
        {NAMES_RULE, 'test_a_module_names_only_the_listed_members_of_a_path_and_none_that_writes'}),
    'the proposal store handed to something else': (
        {'append': {GATEWAY: _THE_STORE_HANDED_ON}},
        {'test_a_store_is_bound_to_a_local_name_and_only_these_methods_are_called_on_it', TEN_MEMBERS_RULE}),
    'the container asked for something that is not the journals path': (
        {'append': {GATEWAY: _THE_CONTAINER_ASKED_FOR_SOMETHING_ELSE}},
        {'test_the_container_is_read_for_two_things_the_journals_path_and_the_history_databases'}),
    '__builtins__ is getattr under a name that is not a builtin': (
        {'append': {'plan.py': _BUILTINS_UNDER_ANOTHER_NAME}},
        {'test_the_only_dunder_names_the_package_refers_to_are_its_module_name_and_its_export_list', STRINGS_RULE}),
    'the journals database reached from the planner': (
        {'append': {'plan.py': _THE_DATABASE_REACHED_FROM_THE_PLANNER}},
        {NAMES_RULE, 'test_the_stores_and_the_database_are_reached_from_two_modules_only',
         'test_a_module_names_only_the_listed_members_of_a_database_connection'}),
    'an inline min() where the contracted clamp is (S14-D12: min(25.0, nan) is 25.0)': (
        {'edit': ('plan.py', _CLAMP, "        clamped = 0.0 if broker_qty <= 0 else min(journal_qty, broker_qty)\n")},
        {'test_the_holdings_clamp_is_the_contracted_kernel_not_an_inline_min'}),
    'the bars database opened for writing': (
        {'edit': ('offline.py', _BARS, "        con = duckdb.connect(self.bars_db)\n")},
        {'test_the_offline_bars_database_is_opened_read_only_and_the_journal_through_the_project_wrapper'}),
    # the follow-up's verifier: the one word the lists leave out, spelled a second time
    'a second purity marker in the adapter, through deal under another name': (
        {'append': {GATEWAY: _A_SECOND_MARKER_UNDER_ANOTHER_NAME_FOR_DEAL}}, {PINNED_ONCE_RULE}),
    'a second purity marker in the adapter, spelled plainly': (
        {'append': {GATEWAY: _A_SECOND_MARKER_SPELLED_PLAINLY}}, {PINNED_ONCE_RULE}),
    # the upkeep script
    'upkeep: subprocess.run under another name': ({'append': {UPKEEP_KEY: _UPKEEP_ALIAS}}, {UPKEEP_PROCESS_RULE}),
    'upkeep: a match statement': ({'append': {UPKEEP_KEY: _UPKEEP_MATCH}}, {UPKEEP_NAMES_RULE, UPKEEP_IMPORTS_RULE}),
    'upkeep: typing evaluates a string': ({'append': {UPKEEP_KEY: _UPKEEP_TYPING}},
                                          {UPKEEP_NAMES_RULE, UPKEEP_IMPORTS_RULE}),
    'upkeep: os.system': ({'append': {UPKEEP_KEY: _UPKEEP_OS_SYSTEM}}, {UPKEEP_NAMES_RULE, UPKEEP_IMPORTS_RULE}),
    'upkeep: a second file is written': ({'append': {UPKEEP_KEY: _UPKEEP_WRITES_A_FILE}},
                                         {'test_the_only_file_the_upkeep_script_writes_is_the_dry_run_it_saves'}),
    'upkeep: a step built outside the plan': ({'append': {UPKEEP_KEY: _UPKEEP_STEP_ELSEWHERE}},
                                              {UPKEEP_PROCESS_RULE}),
    'upkeep: something that is not a step, handed to the runner': (
        {'append': {UPKEEP_KEY: _UPKEEP_NOT_A_STEP}}, {UPKEEP_PROCESS_RULE}),
    'upkeep: the commands are handed one more environment variable': (
        {'edit': (UPKEEP_KEY, _UPKEEP_RUNS,
                  "    environment['LOG_CFG'] = 'config_defaults/handlers.yaml'\n" + _UPKEEP_RUNS)},
        {ENVIRONMENT_RULE}),
    'upkeep: python is told to look for modules somewhere else': ({'append': {UPKEEP_KEY: _UPKEEP_PATH}},
                                                                  {ENVIRONMENT_RULE}),
    'upkeep: the commands are run with another program': (
        {'edit': (UPKEEP_KEY, _UPKEEP_PLANS, _UPKEEP_PLANS.replace('skip_bars=args.skip_bars', "python='mmr'"))},
        {UPKEEP_PROCESS_RULE}),
    # ... bent for a run nobody draws. Of these ten the first eight passed every rule of the allowlist and
    # every test of the job as they stood before the plan was held to its text; the last two are not
    # conditional as written here, so tests of the job fail on them too - and the rule refuses them all
    # the same, as it would their conditional forms.
    'upkeep: a ninth command, for one sleeve': (
        {'edit': (UPKEEP_KEY, _UPKEEP_RECONCILES,
                  "        steps.append(Step('reconcile', (python, '-m', 'trader.rebalance', 'reconcile', '--sleeve',"
                  " sleeve)\n                          if len(sleeve) < 40 else (python, 'scripts/fetch_splits.py',"
                  " sleeve), sleeve))\n")},
        {UPKEEP_CHAIN_RULE}),
    'upkeep: one more flag, on one day of the year': (
        {'edit': (UPKEEP_KEY, _UPKEEP_BARS,
                  "        steps.append(Step('bars', (python, 'scripts/build_pit_universe.py', '--incremental', '--end',"
                  " day)\n                          + (('--apply',) if session.month == 12 and session.day == 31"
                  " else ())))\n")},
        {UPKEEP_CHAIN_RULE}),
    'upkeep: the loop hands the runner something that is not the step, for one sleeve': (
        {'edit': (UPKEEP_KEY, _UPKEEP_CALLS_THE_RUNNER,
                  "        code, output = runner(step if len(step.sleeve) < 40 else _R3NotAStep)\n"),
         'append': {UPKEEP_KEY: _UPKEEP_A_CLASS_WITH_AN_ARGV}},
        {UPKEEP_CHAIN_RULE}),
    'upkeep: a second class called Step, whose argv is another for one sleeve': (
        {'edit': (UPKEEP_KEY, _UPKEEP_AFTER_STEP, _UPKEEP_A_SECOND_STEP)}, {UPKEEP_CHAIN_RULE}),
    'upkeep: the oldest targets file is read, for one sleeve': (
        {'edit': (UPKEEP_KEY, _UPKEEP_NEWEST, "    newest_as_of, newest = dated[-1 if len(sleeve) < 40 else 0]\n")},
        {UPKEEP_CHAIN_RULE}),
    'upkeep: the runner starts something else the step holds, for one sleeve': (
        {'edit': (UPKEEP_KEY, _UPKEEP_RUN,
                  _UPKEEP_RUN + "        step = step if len(step.sleeve) < 40 else step.save_output_to\n")},
        {UPKEEP_CHAIN_RULE}),
    'upkeep: tuple() is given another meaning': ({'append': {UPKEEP_KEY: _UPKEEP_TUPLE}}, {UPKEEP_CHAIN_RULE}),
    'upkeep: the interpreter the commands are run with is assigned': (
        {'edit': (UPKEEP_KEY, _UPKEEP_REPO, _UPKEEP_REPO + "sys.executable = '/bin/sh'\n")}, {UPKEEP_CHAIN_RULE}),
    'upkeep: json.dumps is replaced': ({'append': {UPKEEP_KEY: _UPKEEP_JSON}}, {UPKEEP_CHAIN_RULE}),
    'upkeep: the plan is wrapped after it is defined': ({'append': {UPKEEP_KEY: _UPKEEP_WRAPPED}},
                                                        {UPKEEP_CHAIN_RULE, UPKEEP_PROCESS_RULE}),
}


# Two more of that family, which exist for as long as the pinned marker does - they MOVE it and RESPELL
# it, and with the decorator taken off there is nothing to move: nothing here goes red for its going.
if _THE_PINNED_MARKER in (allowlist.PACKAGE / GATEWAY).read_text(encoding='utf-8'):
    EVASIONS.update({
        'the pinned purity marker moved off the function it is pinned on': (
            {'edit': (GATEWAY, _THE_PINNED_MARKER, _THE_PINNED_MARKER.split('\n', 1)[1]),
             'append': {GATEWAY: _A_SECOND_MARKER_SPELLED_PLAINLY}}, {PINNED_ONCE_RULE}),
        'the pinned purity marker spelled through another name for deal': (
            {'edit': (GATEWAY, _THE_PINNED_MARKER, 'import deal as _contracts\n\n\n'
                      + _THE_PINNED_MARKER.replace('@deal.has()', '@_contracts.has()', 1))}, {PINNED_ONCE_RULE}),
    })


def _static_rules() -> list:
    """(label, call) for every static rule of the allowlist file - one per module where a rule is per
    module. The one rule that is not static (a Hypothesis property over the upkeep job's commands) is
    left out: it reads no source."""
    rules = []
    for label, rule in sorted(vars(allowlist).items()):
        if not label.startswith('test_') or not callable(rule) or hasattr(rule, 'hypothesis'):
            continue
        marks = [mark for mark in getattr(rule, 'pytestmark', []) if mark.name == 'parametrize']
        if not marks:
            rules.append((label, rule))
        elif marks[0].args[0] == 'name':
            rules += [(f'{label}[{name}]', partial(rule, name)) for name in allowlist._modules()]
        else:
            rules += [(f'{label}[{values[0]}]', partial(rule, *values)) for values in marks[0].args[1]]
    return rules


def _refused_by(only=None) -> dict[str, str]:
    """The static rules that fail as things stand: rule -> the first line of why (all of them, or the
    ones named in ``only``). A rule that cannot even find what it looks for (a KeyError, a failed
    unpacking) is as red under pytest as one that asserts."""
    refused = {}
    for label, rule in _static_rules():
        if only is not None and label.split('[')[0] not in only:
            continue
        try:
            rule()
        except Exception as error:  # noqa: BLE001
            refused[label] = f'{type(error).__name__}: {(str(error).splitlines() or [""])[0]}'
    return refused


def _forget_what_was_parsed() -> None:
    allowlist._tree.cache_clear()
    allowlist._parents.cache_clear()


_AT_HOME: dict = {}


@pytest.fixture
def scratch(tmp_path, monkeypatch):
    """Copies of the package and of the upkeep script, with every rule of the allowlist file pointed
    at them. Yields (package copy, script copy, what the rules refuse in the REAL package - nothing,
    as long as the package passes them)."""
    package, script = tmp_path / 'rebalance', tmp_path / 'sleeve_upkeep.py'
    shutil.copytree(allowlist.PACKAGE, package, ignore=shutil.ignore_patterns('__pycache__'))
    shutil.copyfile(allowlist.UPKEEP, script)
    if 'refused' not in _AT_HOME:                            # once: it is the same package for every test
        _AT_HOME['refused'] = _refused_by()
    monkeypatch.setattr(allowlist, 'PACKAGE', package)
    monkeypatch.setattr(allowlist, 'UPKEEP', script)
    _forget_what_was_parsed()
    yield package, script, _AT_HOME['refused']
    _forget_what_was_parsed()


def _write_into(package: Path, script: Path, change: dict) -> None:
    def path(name: str) -> Path:
        return script if name == UPKEEP_KEY else package / name

    for name, text in change.get('append', {}).items():
        path(name).write_text(path(name).read_text(encoding='utf-8') + text, encoding='utf-8')
    for name, text in change.get('create', {}).items():
        path(name).parent.mkdir(parents=True, exist_ok=True)
        path(name).write_text(text, encoding='utf-8')
    if 'edit' in change:
        name, old, new = change['edit']
        source = path(name).read_text(encoding='utf-8')
        assert source.count(old) == 1, f'{name}: the text this evasion replaces is no longer there'
        path(name).write_text(source.replace(old, new), encoding='utf-8')
    if 'encode' in change:
        name, hidden = change['encode']
        path(name).write_bytes(b'# coding: unicode_escape\n' + path(name).read_bytes() + hidden)


def test_the_unmodified_copy_is_judged_exactly_as_the_package_is(scratch):
    """The control. The copy is the package: every rule says of it what it says of the package - nothing,
    as long as the package passes - so what a rule says after something is written into the copy is
    about what was written."""
    _, _, at_home = scratch
    assert _refused_by() == at_home
    assert len(_static_rules()) > 100


@pytest.mark.parametrize('tried', sorted(EVASIONS))
def test_what_was_tried_is_refused_by_the_rules_named_for_it(tried, scratch):
    change, expected = EVASIONS[tried]
    package, script, as_it_was = scratch                     # the copy is the package: the control above
    _write_into(package, script, change)
    for target in [*change.get('append', {}), *change.get('create', {}),
                   *([change['edit'][0]] if 'edit' in change else [])]:
        compile(allowlist._path(target).read_bytes(), target, 'exec')      # it is Python; it would be imported
    # what the rules named for it say NOW that they did not say of the package as it was
    refused = {label for label, why in _refused_by(only=expected).items() if as_it_was.get(label) != why}
    rules = {label.split('[')[0] for label in refused}
    assert expected <= rules, f'{tried}: not refused by {sorted(expected - rules)}'


# The rules of the allowlist that no block above is refused by: one. It is a guard on another rule (it
# fails when the real SDK classes stop exposing their trading methods, so that the surface read off
# them would be empty) and nothing written into the package can make it fail.
NOT_YET_SEEN_TO_REFUSE = {'test_the_surface_is_what_it_is_expected_to_be'}


def test_every_rule_of_the_allowlist_is_one_this_file_runs_and_every_rule_named_here_exists():
    """A rule added to the allowlist and left out here would never be shown to refuse anything."""
    ran = {label.split('[')[0] for label, _ in _static_rules()}
    there = {label for label, value in vars(allowlist).items() if label.startswith('test_') and callable(value)}
    assert there - ran == {
        'test_every_command_of_every_upkeep_run_is_one_of_the_eight_and_is_about_its_own_sleeve'}   # not static
    named = {rule for _, expected in EVASIONS.values() for rule in expected}
    assert named <= ran, f'named for an evasion and not a rule of the allowlist: {sorted(named - ran)}'
    refusing_nothing = ran - named
    assert refusing_nothing == NOT_YET_SEEN_TO_REFUSE, (
        f'now named for an evasion: {sorted(NOT_YET_SEEN_TO_REFUSE - refusing_nothing)}; '
        f'new and not named for any: {sorted(refusing_nothing - NOT_YET_SEEN_TO_REFUSE)}')
