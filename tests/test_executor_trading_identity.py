"""The executor opens under live rules unless the trader states a paper account and its own
mode is paper (fix unit D23, owner decision 14a, BUG-86).

THE HARM
    strategy_service and trader_service are two processes, started at two instants, each from
    an environment of its own. An executor resolved for paper beside a trader pinned to a
    LIVE account opened real positions without the second arm (``MMR_AUTO_EXECUTE_LIVE=1``),
    ``paper_only`` strategies included: nothing compared what the two had resolved.

WHAT IS HELD HERE, rule by rule of the unit's brief
    1. trader_service answers ``get_trading_identity`` with ``{account, paper_account, mode,
       boot_id}`` - no I/O - and the SDK hands it on, or None.
    2. The executor decides a BUY on its own flag first and asks the trader only when that
       decision is "open": once then, once more just before approval. A BUY that would not
       open costs no call. PAPER rules need all three - the executor's own mode, the trader's
       mode, the trader's account; otherwise LIVE rules: the arm is required and a
       ``paper_only`` strategy does not open.
    3. An answer that cannot be read refuses the open, as a refused decision; nothing is
       proposed.
    4. A SELL, a time exit, an operator close: the trader is not asked.
       (tests/test_trading_identity_exits_at_the_broker.py holds what reaches the broker.)
    5. PAPER_TRADING: tests/test_identity_precedence.py.
    6. Nothing is remembered between two opens; a changed answer is said once.

    ``signal_decision.opening_rules`` is the pure rule: its whole table is section A.
"""
import inspect
import itertools
import logging
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest

from test_intent_support import CONID, OWNER, SnapshotSDK, TS, build_executor, make_work
from trading_identity_support import LIVE_IDENTITY, PAPER_IDENTITY
from trader.messaging.trader_service_api import TraderServiceApi
from trader.objects import Action
from trader.sdk import MMR
from trader.strategy import auto_executor as auto_executor_module
from trader.strategy import strategy_runtime as runtime_module
from trader.strategy.auto_executor import AutoExecutor, read_trader_identity
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading import trading_runtime
from trader.trading.signal_decision import identity_is_readable, opening_rules
from trader.trading.trading_runtime import Trader


# ═════════════════════════════════════════════════════════════════════════════════════════════
# A. The rule, over its whole table
# ═════════════════════════════════════════════════════════════════════════════════════════════

MODES = ['paper', 'live', 'Paper', '', None, 7]
PAPER_ACCOUNT_FLAGS = [True, False, None, 1, 'true']
ACCOUNTS = ['DU1', 'U1', '', None]
BOOT_IDS = ['b', '', None]
SHAPES = ['a mapping', 'None', 'a list', 'no account', 'no paper_account', 'no mode', 'no boot_id']


def _statement(shape, mode, paper_account, account, boot_id):
    whole = {'account': account, 'paper_account': paper_account, 'mode': mode, 'boot_id': boot_id}
    if shape == 'a mapping':
        return whole
    if shape == 'None':
        return None
    if shape == 'a list':
        return list(whole.items())
    del whole[shape[3:]]
    return whole


TABLE = [(own, shape, mode, flag, account, boot_id)
         for own in (True, False) for shape in SHAPES for mode in MODES
         for flag in PAPER_ACCOUNT_FLAGS for account in ACCOUNTS for boot_id in BOOT_IDS]


def _by_the_brief(own, shape, mode, flag, account, boot_id) -> str:
    """The answer, written out a second time and sharing nothing with the function."""
    whole = shape == 'a mapping'
    says_who = whole and account in ('DU1', 'U1') and boot_id == 'b'
    says_what = whole and mode in ('paper', 'live') and (flag is True or flag is False) and type(flag) is bool
    consistent = says_who and says_what and flag == (account == 'DU1')
    if not consistent:
        return 'unreadable'
    return 'paper' if (own and mode == 'paper' and flag is True) else 'live'


class TestTheRule:
    def test_every_cell_of_the_table_gets_the_answer_written_out_here(self):
        assert len(TABLE) == 2 * 7 * 6 * 5 * 4 * 3 == 5040
        wrong = [(cell, opening_rules(cell[0], _statement(*cell[1:]))[0], _by_the_brief(*cell))
                 for cell in TABLE if opening_rules(cell[0], _statement(*cell[1:]))[0] != _by_the_brief(*cell)]
        assert not wrong, f'{len(wrong)} cells, e.g. {wrong[:3]}'

    def test_paper_rules_are_one_family_of_cells_and_no_other(self):
        """All three, and a statement that is whole: the executor's own mode, the trader's
        mode, the trader's account."""
        paper = [cell for cell in TABLE if opening_rules(cell[0], _statement(*cell[1:]))[0] == 'paper']
        assert paper == [(True, 'a mapping', 'paper', True, 'DU1', 'b')]

    def test_every_kind_of_answer_is_in_the_table(self):
        answers = [opening_rules(cell[0], _statement(*cell[1:]))[0] for cell in TABLE]
        assert {name: answers.count(name) for name in ('paper', 'live', 'unreadable')} == {
            'paper': 1, 'live': 7, 'unreadable': 5032}

    @pytest.mark.parametrize('own', [True, False])
    @pytest.mark.parametrize('statement', [
        dict(PAPER_IDENTITY, mode='live'),                              # the mode alone says live
        dict(PAPER_IDENTITY, account='U11111111', paper_account=False),  # the account alone says live
        LIVE_IDENTITY,
    ], ids=['mode live on a paper account', 'mode paper on a live account', 'live on live'])
    def test_one_of_mode_and_account_is_not_enough(self, own, statement):
        assert opening_rules(own, statement)[0] == 'live'

    @pytest.mark.parametrize('statement', [
        dict(PAPER_IDENTITY, paper_account=True, account='U11111111'),  # says paper of a U account
        dict(PAPER_IDENTITY, paper_account=False),                      # says not-paper of a D account
        dict(PAPER_IDENTITY, paper_account=1), dict(PAPER_IDENTITY, mode='Paper'), dict(PAPER_IDENTITY, mode=' paper'),
        dict(PAPER_IDENTITY, account=''), dict(PAPER_IDENTITY, boot_id=''),
        {key: value for key, value in PAPER_IDENTITY.items() if key != 'boot_id'},
        None, 'paper', 7, [], MagicMock(), {'error': 'no such method get_trading_identity'},
    ])
    def test_a_statement_that_contradicts_itself_or_is_not_one_is_unreadable_for_either_executor(self, statement):
        assert not identity_is_readable(statement)
        for own in (True, False):
            rules, why = opening_rules(own, statement)
            assert rules == 'unreadable' and 'could not be read' in why and 'closes unaffected' in why

    def test_the_two_identities_the_tests_share_are_what_they_say(self):
        assert opening_rules(True, PAPER_IDENTITY)[0] == 'paper'
        assert opening_rules(False, PAPER_IDENTITY)[0] == 'live'
        assert opening_rules(True, LIVE_IDENTITY)[0] == 'live'


# ═════════════════════════════════════════════════════════════════════════════════════════════
# B. What the trader states, and how it reaches the executor
# ═════════════════════════════════════════════════════════════════════════════════════════════

def _trader(account, paper_trading) -> Trader:
    trader = object.__new__(Trader)
    trader.ib_account, trader.paper_trading = account, paper_trading
    return trader


class TestWhatTheTraderStates:
    @pytest.mark.parametrize('account, paper_trading, expected', [
        ('DU1234567', True, ('DU1234567', True, 'paper')),
        ('U12345678', False, ('U12345678', False, 'live')),
        ('DF1234567', True, ('DF1234567', True, 'paper')),
        ('U12345678', True, ('U12345678', False, 'paper')),      # not yet refused by its pin: said as it is
        ('DU1234567', False, ('DU1234567', True, 'live')),
        ('', True, ('', False, 'paper')),
        (None, False, ('', False, 'live')),
    ])
    def test_the_account_whether_it_is_a_paper_account_the_mode_and_the_boot_id(self, account, paper_trading, expected):
        stated = _trader(account, paper_trading).trading_identity()
        assert (stated['account'], stated['paper_account'], stated['mode']) == expected
        assert stated['boot_id'] == trading_runtime._BOOT_ID and len(stated['boot_id']) == 32
        assert set(stated) == {'account', 'paper_account', 'mode', 'boot_id'}

    def test_a_paper_account_is_the_one_the_pin_calls_paper(self):
        """``paper_account`` is the rule ``_assert_account_pinned`` enforces: a trader whose
        pin passes states a paper account exactly when its mode is paper."""
        for account, paper_trading in itertools.product(['DU1234567', 'DF1234567', 'U1234567', 'F1234567'], [True, False]):
            trader = _trader(account, paper_trading)
            try:
                trader._assert_account_pinned([account])
            except trading_runtime.AccountNotPinnedError:
                continue
            stated = trader.trading_identity()
            assert stated['paper_account'] is paper_trading and stated['mode'] == ('paper' if paper_trading else 'live')
            assert identity_is_readable(stated)

    def test_the_rpc_answers_what_the_trader_states_and_is_an_rpc_method(self):
        trader = _trader('DU1234567', True)
        api = TraderServiceApi(trader)
        assert api.get_trading_identity() == trader.trading_identity()
        assert not inspect.iscoroutinefunction(TraderServiceApi.get_trading_identity)
        assert vars(TraderServiceApi)['get_trading_identity']._is_rpc_method is True


class _Client:
    is_setup = True

    def __init__(self, answer=None, error=None):
        self.answer, self.error, self.calls = answer, error, []

    def rpc(self, return_type=None, *, timeout=None):
        self.calls.append({'return_type': return_type, 'timeout': timeout})
        return self

    def get_trading_identity(self):
        if self.error is not None:
            raise self.error
        return self.answer


def _sdk(client) -> MMR:
    sdk = object.__new__(MMR)
    sdk._client = client
    return sdk


class TestTheSdkHandsItOn:
    def test_the_dict_as_the_service_sent_it_in_one_call_of_two_seconds(self):
        client = _Client(dict(PAPER_IDENTITY))
        assert _sdk(client).trading_identity() == PAPER_IDENTITY
        assert client.calls == [{'return_type': dict, 'timeout': 2.0}]

    @pytest.mark.parametrize('error', [TimeoutError('no reply'), ConnectionError('refused'),
                                       AttributeError('get_trading_identity'), ValueError('unknown method')])
    def test_a_service_that_does_not_answer_or_predates_the_call_is_none(self, error):
        assert _sdk(_Client(error=error)).trading_identity() is None

    @pytest.mark.parametrize('answer', [None, 'paper', ['account', 'DU1'], 7])
    def test_an_answer_that_is_not_a_dict_is_none(self, answer):
        assert _sdk(_Client(answer)).trading_identity() is None

    def test_trading_mode_is_as_it_was(self):
        """The REPL prompt's call is not the new one and still asks for the account."""
        assert 'get_ib_account' in inspect.getsource(MMR.trading_mode)


class TestTheProductionReader:
    def test_it_is_the_default_of_the_executor_and_what_the_service_builds_with(self, monkeypatch):
        assert inspect.signature(AutoExecutor.__init__).parameters['trader_identity'].default is read_trader_identity
        built = {}

        class Recorded:
            def __init__(self, **kwargs):
                built.update(kwargs)

        monkeypatch.setattr(runtime_module, 'AutoExecutor', Recorded)
        runtime = SimpleNamespace(duckdb_path='x.duckdb', trading_mode='paper', event_store=None,
                                  _opening_authorized=lambda name, generation: True)
        StrategyRuntime._build_auto_executor(runtime)
        assert built['trader_identity'] is auto_executor_module.read_trader_identity, 'a constant, or nothing, was passed'
        assert built['paper_trading'] is True

    def test_it_reads_through_the_sdk_it_is_handed(self):
        sdk = SimpleNamespace(trading_identity=lambda: dict(LIVE_IDENTITY))
        assert read_trader_identity(sdk) == LIVE_IDENTITY

    @pytest.mark.parametrize('sdk', [
        SimpleNamespace(),                                                     # an SDK with no such call
        SimpleNamespace(trading_identity=None),
        SimpleNamespace(trading_identity=lambda: (_ for _ in ()).throw(TimeoutError('no reply'))),
    ], ids=['no such method', 'not callable', 'the call raises'])
    def test_an_sdk_that_cannot_be_asked_is_none(self, sdk):
        assert read_trader_identity(sdk) is None

    def test_an_executor_not_built_by_init_reads_the_trader_all_the_same(self):
        bare = object.__new__(AutoExecutor)
        bare.paper_trading = True
        bare._sdk = SimpleNamespace(trading_identity=lambda: dict(PAPER_IDENTITY))
        assert bare._opening_rules()[0] == 'paper'
        bare._sdk = SimpleNamespace()
        assert bare._opening_rules()[0] == 'unreadable'


# ═════════════════════════════════════════════════════════════════════════════════════════════
# C. Through the real executor
# ═════════════════════════════════════════════════════════════════════════════════════════════

class _Raises:
    """The trader does not answer: the call itself fails."""


class StatedTrader(SnapshotSDK):
    """The shared stand-in, with a trader behind it whose statement the test chooses.
    ``statements`` (when given) is consumed one answer per read; after it, ``statement``."""

    def __init__(self, statement=PAPER_IDENTITY):
        super().__init__()
        self.statement = statement
        self.statements = []
        self.identity_reads = 0

    def trading_identity(self, timeout=2.0):
        self.identity_reads += 1
        statement = self.statements.pop(0) if self.statements else self.statement
        if statement is _Raises:
            raise TimeoutError('trader_service did not answer get_trading_identity')
        return dict(statement) if isinstance(statement, dict) else statement


UNREADABLE = {
    'no answer': None,
    'the call raises': _Raises,
    'a field is missing': {'account': 'DUM000001', 'paper_account': True, 'mode': 'paper'},
    'the mode is not a mode': dict(PAPER_IDENTITY, mode='Paper'),
    'it contradicts itself': dict(PAPER_IDENTITY, account='U11111111'),
    'not a dict': 'paper',
}


def _executor(tmp_path, monkeypatch, statement=PAPER_IDENTITY, *, paper_trading=True, armed=False, name='executor'):
    trader = StatedTrader(statement)
    if armed:
        monkeypatch.setenv(AutoExecutor.LIVE_ARM_ENV, '1')
    else:
        monkeypatch.delenv(AutoExecutor.LIVE_ARM_ENV, raising=False)
    ex, _ = build_executor(tmp_path, trader, monkeypatch, name=name)
    ex.paper_trading = paper_trading
    ex._reconciled = True
    return ex, trader


def _decisions(ex) -> list:
    rows = ex.state.db.execute(
        'SELECT action, decision, reason FROM auto_exec_bar_log ORDER BY created', fetch='all')
    return [tuple(row) for row in rows]


class TestAnOpenIsDecidedOnWhatTheTraderStates:
    def test_paper_beside_a_paper_trader_opens_and_the_trader_was_asked_twice(self, tmp_path, monkeypatch):
        ex, trader = _executor(tmp_path, monkeypatch)
        ex._process_signal(make_work(quantity=140))
        assert [call['action'] for call in trader.propose_calls] == ['BUY'] and len(trader.approve_calls) == 1
        assert ex.state.open_position(OWNER, CONID)['quantity'] == 140
        assert trader.identity_reads == 2, 'once when the decision was "open", once more just before approval'

    def test_the_two_start_instants_unarmed_a_buy_proposes_nothing(self, tmp_path, monkeypatch):
        """BUG-86: a strategy_service resolved for paper, a trader pinned to a live account,
        MMR_AUTO_EXECUTE_LIVE not set. This opened a real position."""
        ex, trader = _executor(tmp_path, monkeypatch, LIVE_IDENTITY)
        ex._process_signal(make_work(quantity=140))
        assert trader.propose_calls == [] and trader.approve_calls == [] and trader.protective_calls == []
        assert ex.state.open_position(OWNER, CONID) is None and ex.intents.all() == []
        assert _decisions(ex) == [('BUY', 'skip',
                                   'live auto-execute not armed (set MMR_AUTO_EXECUTE_LIVE=1) — '
                                   'opens refused, closes unaffected')]

    def test_the_two_start_instants_armed_it_opens(self, tmp_path, monkeypatch):
        ex, trader = _executor(tmp_path, monkeypatch, LIVE_IDENTITY, armed=True)
        ex._process_signal(make_work(quantity=140))
        assert [call['action'] for call in trader.propose_calls] == ['BUY'] and len(trader.approve_calls) == 1

    @pytest.mark.parametrize('armed', [False, True])
    def test_the_two_start_instants_a_paper_only_strategy_never_opens(self, tmp_path, monkeypatch, armed):
        ex, trader = _executor(tmp_path, monkeypatch, LIVE_IDENTITY, armed=armed)
        ex._process_signal(make_work(quantity=140, paper_only=True))
        assert trader.propose_calls == [] and ex.intents.all() == []
        assert _decisions(ex) == [('BUY', 'skip', 'paper_only strategy in live trading mode')]

    def test_a_paper_only_strategy_opens_beside_a_paper_trader(self, tmp_path, monkeypatch):
        ex, trader = _executor(tmp_path, monkeypatch)
        ex._process_signal(make_work(quantity=140, paper_only=True))
        assert [call['action'] for call in trader.propose_calls] == ['BUY']

    @pytest.mark.parametrize('statement', [dict(PAPER_IDENTITY, mode='live'),
                                           dict(LIVE_IDENTITY, mode='paper')],
                             ids=['mode live on a paper account', 'mode paper on a live account'])
    def test_one_of_the_traders_mode_and_account_is_not_enough(self, tmp_path, monkeypatch, statement):
        ex, trader = _executor(tmp_path, monkeypatch, statement)
        ex._process_signal(make_work(quantity=140))
        assert trader.propose_calls == []

    def test_an_executor_whose_own_mode_is_live_needs_the_arm_beside_a_paper_trader_too(self, tmp_path, monkeypatch):
        """The other half of "all three": its own flag decides first, as it always did."""
        ex, trader = _executor(tmp_path, monkeypatch, PAPER_IDENTITY, paper_trading=False)
        ex._process_signal(make_work(quantity=140))
        assert trader.propose_calls == [] and trader.identity_reads == 0      # skipped on its own flag: no call

    def test_a_live_executor_armed_beside_a_live_trader_opens_as_it_did(self, tmp_path, monkeypatch):
        ex, trader = _executor(tmp_path, monkeypatch, LIVE_IDENTITY, paper_trading=False, armed=True)
        ex._process_signal(make_work(quantity=140))
        assert [call['action'] for call in trader.propose_calls] == ['BUY'] and trader.identity_reads == 2

    @pytest.mark.parametrize('kind', list(UNREADABLE))
    @pytest.mark.parametrize('paper_trading, armed', [(True, False), (True, True), (False, True)])
    def test_an_identity_that_cannot_be_read_refuses_the_open(self, tmp_path, monkeypatch, kind, paper_trading, armed):
        """Not paper by default, and not "live and armed, so go": refused, as a refused
        decision, with nothing proposed and no intent left behind."""
        ex, trader = _executor(tmp_path, monkeypatch, UNREADABLE[kind], paper_trading=paper_trading, armed=armed)
        ex._process_signal(make_work(quantity=140))
        assert trader.propose_calls == [] and trader.approve_calls == [] and ex.intents.all() == []
        assert _decisions(ex) == [('BUY', 'refused',
                                   "the trader's account and mode could not be read (get_trading_identity) - "
                                   'opens refused, closes unaffected')]
        assert trader.identity_reads == 1

    def test_a_stand_in_that_states_nothing_is_a_trader_that_cannot_be_read(self, tmp_path, monkeypatch):
        """Why the shared stand-ins state an identity: a MagicMock answers every call, and
        its answer is not a statement."""
        sdk = MagicMock()
        ex = AutoExecutor(str(tmp_path / 'mock.duckdb'), paper_trading=True, sdk_factory=lambda: sdk)
        assert ex._opening_rules()[0] == 'unreadable'


class TestTheTraderIsAskedOnceMoreJustBeforeApproval:
    """The pre-approval re-check of an opening (deployment authority, the kill switch, the arm)
    read the executor's own flag for the arm. It reads the trader again: what the trader
    states at THAT moment decides, and an answer that cannot be read approves nothing."""

    @staticmethod
    def _opening(ex):
        (intent,) = ex.intents.all(kind='OPEN')
        return intent

    @pytest.mark.parametrize('second, armed', [
        (LIVE_IDENTITY, False),                 # restarted on a live account between the two reads, not armed
        (None, False), (None, True),            # gone between the two reads: the arm does not help
        (_Raises, True),
        (dict(PAPER_IDENTITY, mode='Paper'), True),
    ], ids=['live and not armed', 'no answer', 'no answer, armed', 'the call raises, armed', 'damaged, armed'])
    def test_an_answer_that_no_longer_permits_the_open_approves_nothing(self, tmp_path, monkeypatch, second, armed):
        ex, trader = _executor(tmp_path, monkeypatch, armed=armed)
        trader.statements = [PAPER_IDENTITY, second]
        ex._process_signal(make_work(quantity=140))
        assert trader.identity_reads == 2
        assert len(trader.propose_calls) == 1 and trader.approve_calls == [], 'approved on the first answer'
        assert trader.protective_calls == [] and trader.broker.get(CONID, 0) == 0
        intent = self._opening(ex)
        assert intent['status'] == 'REJECTED'
        assert intent['payload']['error'] == 'opening authority revoked before approval'
        assert ex.state.open_position(OWNER, CONID) is None

    def test_live_at_the_second_read_and_armed_is_approved_under_live_rules(self, tmp_path, monkeypatch):
        ex, trader = _executor(tmp_path, monkeypatch, armed=True)
        trader.statements = [PAPER_IDENTITY, LIVE_IDENTITY]
        ex._process_signal(make_work(quantity=140))
        assert len(trader.approve_calls) == 1 and ex.state.open_position(OWNER, CONID)['quantity'] == 140

    def test_a_local_refusal_is_decided_first_and_costs_no_second_call(self, tmp_path, monkeypatch):
        """Deployment authority revoked between the decision and the approval: refused as it
        always was, and the trader is not asked a second time."""
        ex, trader = _executor(tmp_path, monkeypatch)
        answers = iter([True, False])
        ex.authority_check = lambda strategy, generation: next(answers)
        ex._process_signal(make_work(quantity=140, deployment_generation='g1'))
        assert trader.identity_reads == 1 and trader.approve_calls == []
        assert self._opening(ex)['status'] == 'REJECTED'

    def test_a_close_passes_the_same_place_without_a_read(self, tmp_path, monkeypatch):
        ex, trader = _executor(tmp_path, monkeypatch)
        ex._process_signal(make_work(quantity=140))
        trader.statement = None
        reads = trader.identity_reads
        ex._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
        assert trader.identity_reads == reads and len(trader.approve_calls) == 2


class TestABuyThatWouldNotOpenCostsNoCall:
    """Every BUY of every strategy is handed to the executor, and bar work shares its queue:
    a read per BUY would put the RPC's two seconds in front of the next bar's time exit
    whenever the trader is slow or gone."""

    @staticmethod
    def _never_answers(tmp_path, monkeypatch, **kwargs):
        ex, trader = _executor(tmp_path, monkeypatch, _Raises, **kwargs)
        return ex, trader

    @pytest.mark.parametrize('work, reason', [
        (dict(auto_execute=False), 'auto_execute is false'),
        (dict(state_running=False), 'strategy is not RUNNING'),
        (dict(bar_ts=TS - pd.Timedelta(hours=3)), 'stale_bar'),
        (dict(bar_size_seconds=0.0), 'stale_bar'),
    ])
    def test_skipped_on_the_executors_own_decision(self, tmp_path, monkeypatch, work, reason):
        ex, trader = self._never_answers(tmp_path, monkeypatch)
        ex._process_signal(make_work(quantity=140, **work))
        assert trader.identity_reads == 0 and trader.propose_calls == []
        (action, decision, said), = _decisions(ex)
        assert decision == 'skip' and reason in said

    def test_the_kill_switch(self, tmp_path, monkeypatch):
        ex, trader = self._never_answers(tmp_path, monkeypatch)
        monkeypatch.setenv(AutoExecutor.KILL_SWITCH_ENV, '1')
        ex._process_signal(make_work(quantity=140))
        assert trader.identity_reads == 0 and trader.propose_calls == []

    def test_a_live_executor_that_is_not_armed(self, tmp_path, monkeypatch):
        ex, trader = self._never_answers(tmp_path, monkeypatch, paper_trading=False)
        ex._process_signal(make_work(quantity=140))
        assert trader.identity_reads == 0
        assert 'live auto-execute not armed' in _decisions(ex)[0][2]

    def test_the_bar_already_executed_the_cooldown_and_already_holding(self, tmp_path, monkeypatch):
        ex, trader = _executor(tmp_path, monkeypatch)
        ex._process_signal(make_work(quantity=140))                          # opens: two reads
        assert trader.identity_reads == 2
        trader.statement = _Raises                                           # from here on the trader is gone
        ex._process_signal(make_work(quantity=140))                          # the same bar again
        ex._process_signal(make_work(quantity=140, bar_ts=TS + pd.Timedelta(seconds=1)))    # already holding
        ex._process_signal(make_work(quantity=140, conid=CONID, strategy_name=OWNER,
                                     bar_ts=TS + pd.Timedelta(seconds=2), pyramid_max_adds=2))   # an add, in the cooldown
        assert trader.identity_reads == 2, [row[2] for row in _decisions(ex)]
        assert len(trader.propose_calls) == 1

    def test_twelve_strategies_that_cannot_open_are_served_without_asking_once(self, tmp_path, monkeypatch):
        ex, trader = self._never_answers(tmp_path, monkeypatch)
        for number in range(12):
            ex._process_signal(make_work(quantity=140, strategy_name=f'idle_{number}', auto_execute=False))
        assert trader.identity_reads == 0 and len(_decisions(ex)) == 12


class TestNoCloseAsksTheTrader:
    """Rule 4. What reaches the broker, exit by exit and statement by statement, is in
    tests/test_trading_identity_exits_at_the_broker.py; here: the SELL goes out and the
    reader is never called, for every statement, unreadable ones included."""

    @pytest.mark.parametrize('kind', ['a live identity', *UNREADABLE])
    def test_a_sell_of_an_attributed_holding_goes_out_and_reads_nothing(self, tmp_path, monkeypatch, kind):
        ex, trader = _executor(tmp_path, monkeypatch)
        ex._process_signal(make_work(quantity=140))
        trader.statement = LIVE_IDENTITY if kind == 'a live identity' else UNREADABLE[kind]
        reads = trader.identity_reads
        ex._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
        assert trader.identity_reads == reads
        assert [(call['action'], call['quantity']) for call in trader.propose_calls] == [('BUY', 140), ('SELL', 140)]
        assert len(trader.approve_calls) == 2 and trader.broker[CONID] == 0
        assert ex.state.open_position(OWNER, CONID) is None

    def test_a_paper_only_strategys_sell_is_decided_on_the_executors_own_flag_as_it_was(self, tmp_path, monkeypatch):
        """The one exit-adjacent consequence the decision's brief named does not arise: for a
        SELL the flag is the executor's own, so beside a live trader a paper_only strategy of
        a paper executor still closes."""
        ex, trader = _executor(tmp_path, monkeypatch)
        ex._process_signal(make_work(quantity=140, paper_only=True))
        trader.statement = LIVE_IDENTITY
        ex._process_signal(make_work(action=Action.SELL, paper_only=True, bar_ts=TS + pd.Timedelta(minutes=1)))
        assert [call['action'] for call in trader.propose_calls] == ['BUY', 'SELL']
        assert ex.state.open_position(OWNER, CONID) is None

    def test_the_reader_is_not_reached_by_a_sell_even_when_it_would_fail_the_test(self, tmp_path, monkeypatch):
        ex, trader = _executor(tmp_path, monkeypatch)
        ex._process_signal(make_work(quantity=140))

        def must_not_be_called(sdk):
            raise AssertionError('the identity was read for a close')
        ex._trader_identity = must_not_be_called
        ex._process_signal(make_work(action=Action.SELL, bar_ts=TS + pd.Timedelta(minutes=1)))
        ex.manage_positions()
        assert ex.state.open_position(OWNER, CONID) is None


class TestNothingIsRememberedBetweenTwoOpens:
    def test_a_trader_restarted_on_a_live_account_is_asked_again_by_the_next_open(self, tmp_path, monkeypatch, caplog):
        """No cache to invalidate: the first open was under a paper trader; the trader is
        restarted on a live account; the next open is decided on what it states NOW."""
        ex, trader = _executor(tmp_path, monkeypatch)
        ex._process_signal(make_work(quantity=140))
        assert len(trader.propose_calls) == 1
        trader.statement = LIVE_IDENTITY                                    # another boot, another account
        with caplog.at_level(logging.WARNING):
            for minute in (10, 11, 12):
                ex._process_signal(make_work(quantity=140, strategy_name='other', bar_ts=TS + pd.Timedelta(seconds=minute)))
        assert len(trader.propose_calls) == 1, 'opened under the answer of an earlier open'
        said = [record for record in caplog.records if 'the trader states' in record.getMessage()]
        assert len(said) == 1 and said[0].levelno == logging.ERROR, 'once per answer, however many opens meet it'
        assert 'mode live on account U11111111' in said[0].getMessage()
        assert 'LIVE rules' in said[0].getMessage() and 'closes unaffected' in said[0].getMessage()

    def test_a_trader_that_comes_back_on_paper_is_believed_again(self, tmp_path, monkeypatch, caplog):
        ex, trader = _executor(tmp_path, monkeypatch, None)
        with caplog.at_level(logging.WARNING):
            ex._process_signal(make_work(quantity=140))
            ex._process_signal(make_work(quantity=140, bar_ts=TS + pd.Timedelta(seconds=1)))
            assert trader.propose_calls == []
            trader.statement = dict(PAPER_IDENTITY, boot_id='another-boot')
            ex._process_signal(make_work(quantity=140, bar_ts=TS + pd.Timedelta(seconds=2)))
        assert [call['action'] for call in trader.propose_calls] == ['BUY']
        said = [record.getMessage() for record in caplog.records if 'the trader now states' in record.getMessage()]
        assert len(said) == 2 and 'nothing that can be read' in said[0] and 'opens are refused' in said[0]
        assert 'mode paper on account DUM000001' in said[1] and 'paper rules' in said[1]
        assert all(record.levelno == logging.WARNING for record in caplog.records
                   if 'the trader now states' in record.getMessage())

    def test_the_same_answer_twice_is_not_said_at_all_when_it_agrees(self, tmp_path, monkeypatch, caplog):
        ex, trader = _executor(tmp_path, monkeypatch)
        with caplog.at_level(logging.WARNING):
            ex._process_signal(make_work(quantity=140))
        assert not [record for record in caplog.records if 'the trader' in record.getMessage()]
