"""A strategy_runtime.yaml entry the runtime refuses (owner decision 22, BUG-15).

    "Apply the rest, retire it: well-formed entries applied, refused ones
    named; the refused entry's deployment retired (no more signals; time exits
    and stop remain); a file with no strategies list refused like an
    unparseable one; never stop the service."

Before it, an entry the loader could not even be offered - no ``bar_size``,
``module`` or ``class_name``, a ``pyramid_max_adds`` or ``trade_amount`` that
is not a number - raised out of ``config_loader`` in the middle of the file:
every entry behind it was skipped (a disarm included), the same pass was tried
again every 30 seconds, the reconcile pass returned before it had re-subscribed
a single feed, and a service that met such a file at its START did not start.
A file that was emptied was a WARNING and accepted, with everything armed.

The six rules of the unit, one section each:

1. such an entry is a REFUSED ENTRY: named at ERROR with its reason, the
   deployment loaded under its name retired, every other entry applied
   wherever the refused one stands;
2. the file then counts as applied: the refused entries are remembered, said
   once, shown by ``runtime_status`` and the pulse, and named - in ``warnings``
   of a SUCCESSFUL answer - by the reload RPC, which is what lets `strategies
   deploy` of another strategy confirm itself;
3. an entry that fails INSIDE the loader behaves as it did (pinned in
   tests/test_runtime_authority_lifecycle.py; one control here);
4. a file that cannot be attributed entry by entry - now also one that is
   empty, comment-only or has lost its ``strategies`` key - is refused WHOLE:
   nothing retired, nothing applied, offered again every pass;
5. after any refusal the reconcile pass GOES ON: the trader-boot check, the
   re-subscription of every loaded strategy, the holdings' exit feeds;
6. at start, neither ends the service.

What an exit does in each of these states is
tests/test_runtime_refused_entry_exits.py.
"""
import argparse
import asyncio
import hashlib
import json
import logging
import os
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest
import yaml

import trader.mmr_cli as mmr_cli
import trader.strategy.strategy_runtime as runtime_module
from test_runtime_authority_lifecycle import Service, _armed, _holds_no_authority
from test_runtime_authority_machine import LISTINGS, Stack, _asx, _environment  # noqa: F401  (autouse)
from test_runtime_disable_not_saved import HELD, _holding
from trader.messaging.strategy_service_api import StrategyServiceApi
from trader.strategy.strategy_runtime import StrategyEntriesRefused, StrategyRuntime, format_pulse
from trader.trading.strategy import StrategyState, refused_entries_in, refused_entry_warning

LOADER = 'invalid config. need name, bar_size, class_name and module specified'

# Each of these is refused before the loader starts on it, with this reason.
REFUSED = {
    'no bar_size': (dict(bar_size=...), 'strategy review requires bar_size'),
    'an empty bar_size': (dict(bar_size=''), 'strategy review requires bar_size'),
    'no module': (dict(module=...), LOADER),
    'no class_name': (dict(class_name=...), LOADER),
    'a pyramid_max_adds that is not a number': (dict(pyramid_max_adds='many'),
                                                "invalid literal for int() with base 10: 'many'"),
    'an infinite pyramid_max_adds': (dict(pyramid_max_adds=float('inf')), 'cannot convert float infinity to integer'),
    'a trade_amount that is not a number': (dict(trade_amount='a lot'), "could not convert string to float: 'a lot'"),
    'a trade_amount that is a list': (dict(trade_amount=[250]),
                                      "float() argument must be a string or a real number, not 'list'"),
}
WHERE = ['first', 'in the middle', 'last']


@pytest.fixture
def service(tmp_path, monkeypatch):
    monkeypatch.delenv('MMR_GAUNTLET_ENFORCE', raising=False)
    return Service(tmp_path)


def _errors(caplog):
    return [record.getMessage() for record in caplog.records if record.levelno >= logging.ERROR]


def _file_with(service, refused_entry, where):
    """Two sound entries that are new to the runtime - 'one', armed, and 'two',
    not - and the refused entry standing ``where`` among them."""
    sound = [service.entry(name='one'), service.entry(name='two', auto_execute=False)]
    position = WHERE.index(where)
    return sound[:position] + [refused_entry] + sound[position:]


# ---------------------------------------------------------------------------
# 1. A refused entry: named, retired, and the rest applied wherever it stands.
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('where', WHERE)
@pytest.mark.parametrize('shape', sorted(REFUSED))
def test_a_refused_entry_is_named_and_retired_and_every_other_entry_is_applied(service, shape, where, caplog):
    runtime, strategy, generation = _armed(service)
    changes, reason = REFUSED[shape]
    service.write(_file_with(service, service.entry(**changes), where))

    with caplog.at_level(logging.ERROR):
        runtime._reconcile_sync()

    said = [line for line in _errors(caplog) if 'entry review is REFUSED' in line]
    assert len(said) == 1 and reason in said[0], 'named at ERROR, with its reason'
    assert runtime.get_strategy('review') is None and strategy in runtime._retired_strategies
    assert strategy.state == StrategyState.DISABLED and strategy.ctx.auto_execute is False
    _holds_no_authority(runtime, strategy, generation)
    loaded = {s.name: s for s in runtime.strategy_implementations}
    assert sorted(loaded) == ['one', 'two'], 'the entries around it were applied'
    assert [loaded[name].ctx.auto_execute for name in ('one', 'two')] == [True, False]


def test_the_loader_itself_still_raises_for_whoever_calls_it_directly(service):
    service.write([])
    runtime = service.start()
    with pytest.raises(ValueError, match='invalid config'):
        runtime.load_strategy(name='review', bar_size_str='1 min', conids=[], universe=None, historical_days_prior=0,
                              module=str(service.module), class_name='', description='')


def test_what_config_loader_raises_says_which_entries_and_how_many_were_applied(service):
    runtime, _, _ = _armed(service)
    service.write([service.entry(name='b', module=...), service.entry(name='one'),
                   service.entry(name='a', bar_size=...), service.entry()])
    with pytest.raises(StrategyEntriesRefused) as raised:
        runtime.config_loader(str(service.config))
    assert isinstance(raised.value, ValueError), 'a caller that knows nothing of it does not take the file as accepted'
    assert list(raised.value.refused.items()) == [('b', LOADER), ('a', 'strategy a requires bar_size')], 'in file order'
    assert raised.value.applied == 2


# ---------------------------------------------------------------------------
# 2. The file counts as applied; the refused entries are remembered and shown.
# ---------------------------------------------------------------------------

class TestTheFileCountsAsApplied:
    def test_it_is_said_once_and_offered_again_only_when_the_file_changes(self, service, caplog):
        runtime, strategy, generation = _armed(service)
        applied = runtime._config_mtime
        service.write([service.entry(class_name=...), service.entry(name='one')])
        caplog.clear()
        with caplog.at_level(logging.INFO):
            for _ in range(5):
                runtime._reconcile_sync()
        assert runtime._config_mtime != applied, 'the timestamp advanced: the file is applied'
        assert len([line for line in _errors(caplog) if 'entry review is REFUSED' in line]) == 1
        assert sum('strategy config changed, reloading' in r.getMessage() for r in caplog.records) == 1
        assert not any('retrying failed strategy load' in r.getMessage() for r in caplog.records)
        assert runtime._refused_entries == {'review': LOADER}

        caplog.clear()
        service.write([service.entry(module=...), service.entry(name='one')])     # changed, and still refused
        with caplog.at_level(logging.ERROR):
            runtime._reconcile_sync()
        assert len([line for line in _errors(caplog) if 'entry review is REFUSED' in line]) == 1, 'said for the new file'

        service.write([service.entry(), service.entry(name='one')])               # the operator repairs it
        runtime._reconcile_sync()
        assert runtime._refused_entries == {}
        current = runtime.get_strategy('review')
        assert current is not None and current is not strategy
        _holds_no_authority(runtime, strategy, generation)

    def test_it_is_said_once_when_the_loader_runs_again_on_the_same_file(self, service, caplog):
        """The loader runs again, on a file that has not changed, for ANOTHER
        entry whose load is retried (a weekly bar: it fails inside the loader,
        three attempts) - and meets the same refused entry every time."""
        runtime, _, _ = _armed(service)
        service.write([service.entry(class_name=...), service.entry(name='broken', bar_size='1 week')])
        with caplog.at_level(logging.INFO):
            for _ in range(5):
                runtime._reconcile_sync()
        assert sum('retrying failed strategy load' in r.getMessage() for r in caplog.records) == 2, (
            'the loader ran three times on this file')
        assert runtime._load_failures['broken']['attempts'] == 3 and runtime._refused_entries == {'review': LOADER}
        assert len([line for line in _errors(caplog) if 'entry review is REFUSED' in line]) == 1

    def test_an_entry_that_was_waiting_for_a_load_retry_is_not_retried_once_it_is_refused(self, service, caplog):
        """It failed inside the loader (a bounded retry was pending) and was
        then edited into something the loader cannot be offered."""
        runtime, _, _ = _armed(service)
        service.write([service.entry(name='broken', bar_size='1 week'), service.entry()])
        runtime._reconcile_sync()
        assert runtime._load_retry_pending() == ['broken']
        service.write([service.entry(name='broken', class_name=...), service.entry()])
        runtime._reconcile_sync()
        assert runtime._load_retry_pending() == []
        with caplog.at_level(logging.INFO):
            runtime._reconcile_sync()
        assert not any('retrying failed strategy load' in r.getMessage() for r in caplog.records)

    def test_runtime_status_and_the_pulse_name_them(self, tmp_path):
        stack = Stack(tmp_path)
        try:
            healthy = format_pulse(stack.runtime.runtime_status())
            assert stack.runtime.runtime_status()['refused_entries'] == {} and 'refused=' not in healthy

            stack.entries = {'beta': stack.entry('beta', class_name=''), 'alpha': stack.entry('alpha')}
            stack.apply()
            status = stack.runtime.runtime_status()
            assert status['refused_entries'] == {'beta': LOADER}
            assert format_pulse(status).endswith(' refused=[beta]')
            assert format_pulse(status).startswith('pulse strategies=0/1 ')

            stack.entries['beta'] = stack.entry('beta')
            stack.apply()
            assert format_pulse(stack.runtime.runtime_status()) == healthy.replace('strategies=0/0', 'strategies=0/2')
        finally:
            stack.close()

    def test_the_pulse_of_a_status_that_has_no_such_field_is_what_it_was(self):
        assert format_pulse({}) == ('pulse strategies=0/0 ticks_60s=[] bar_age_s=[] trade_age_s=[] oos_bars=[] '
                                    'auto_exec_open=0')
        assert format_pulse({'refused_entries': {'b': 'x', 'a': 'y'}}).endswith('auto_exec_open=0 refused=[a,b]')


class TestTheReloadAnswer:
    def test_it_is_a_success_with_the_applied_snapshot_and_the_refused_entries_in_warnings(self, service):
        runtime, strategy, generation = _armed(service)
        service.write([service.entry(name='broken', class_name=...), service.entry(auto_execute=False),
                       service.entry(name='new')])

        answer = asyncio.run(StrategyServiceApi(runtime).reload_strategies())

        assert answer.is_success(), answer
        assert sorted(config.name for config in answer.obj) == ['new', 'review']
        assert refused_entries_in(answer.warnings) == {'broken': LOADER}
        assert all(isinstance(line, str) for line in answer.warnings), 'plain text: it crosses the wire as it is'
        assert runtime.get_strategy('review').ctx.auto_execute is False, 'the disarm behind it landed'
        _holds_no_authority(runtime, strategy, generation)

    def test_what_it_applied_is_subscribed_by_the_same_call(self, tmp_path):
        """The reload's reconcile runs whatever the load answered. After a
        clean load only, the strategy behind a refused entry would be loaded
        and deaf until the next 30 s pass."""
        stack = Stack(tmp_path)
        try:
            trader = stack.runtime.trader_client = _Trader()
            stack.entries = {'beta': stack.entry('beta', class_name=''), 'alpha': stack.entry('alpha')}
            stack.write()

            answer = asyncio.run(StrategyServiceApi(stack.runtime).reload_strategies())

            assert answer.is_success(), answer
            assert refused_entries_in(answer.warnings) == {'beta': LOADER}
            alpha = stack.runtime.get_strategy('alpha')
            assert alpha is not None
            assert sorted(trader.published) == sorted(LISTINGS), 'asked of the trader by this call'
            assert all(alpha in stack.runtime.strategies[conid] for conid in LISTINGS)
        finally:
            stack.close()

    def test_a_sound_file_answers_with_no_warning(self, service):
        runtime, _, _ = _armed(service)
        answer = asyncio.run(StrategyServiceApi(runtime).reload_strategies())
        assert answer.is_success() and answer.warnings == []

    @pytest.mark.parametrize('text', ['', 'strategies: {a: 1}\n', 'strategies: [\n'])
    def test_a_file_refused_whole_is_the_failure_it_was(self, service, text):
        runtime, strategy, generation = _armed(service)
        service.write_text(text)
        answer = asyncio.run(StrategyServiceApi(runtime).reload_strategies())
        assert not answer.is_success() and answer.error
        assert runtime.get_strategy('review') is strategy and runtime._opening_authorized('review', generation)

    @pytest.mark.parametrize('name', ['broken', 'a "quoted": name', 'two\nlines', 'x: y', ''])
    def test_a_warning_reads_back_as_the_entry_it_was_written_for(self, name):
        line = refused_entry_warning(name, 'reason: with a colon')
        assert refused_entries_in([line, 'some other warning', None, 7]) == {name: 'reason: with a colon'}

    def test_a_line_that_is_not_one_of_these_warnings_names_no_entry(self):
        assert refused_entries_in(None) == {} and refused_entries_in(['stop 12 replaced', '']) == {}


class TestTheAcknowledgmentJudgesItsOwnEntry:
    """`strategies deploy` / `undeploy` confirm themselves with a reload. With
    a refused entry anywhere in the file a FAILURE answer would make every one
    of them say "unconfirmed" although the runtime applied it."""

    def _reload(self, service, runtime, entries):
        service.write(entries)
        reply = asyncio.run(StrategyServiceApi(runtime).reload_strategies())
        return SimpleNamespace(reload_strategies=lambda: reply)

    def _deployed(self, service, name, **changes):
        entry = service.entry(name=name, historical_days_prior=0, **changes)
        return entry, hashlib.sha256(service.module.read_bytes()).hexdigest()

    def test_another_strategy_is_confirmed_and_the_refused_one_is_a_warning(self, service, capsys, monkeypatch):
        monkeypatch.setattr(mmr_cli, '_json_mode', False)
        runtime, _, _ = _armed(service)
        entry, source_hash = self._deployed(service, 'second')
        sdk = self._reload(service, runtime, [service.entry(name='broken', class_name=...), entry])

        assert mmr_cli._ack_strategy_config(sdk, 'second', present=True, expected=entry, source_hash=source_hash)

        printed = ' '.join(capsys.readouterr().out.split())
        assert 'entry broken is REFUSED by the runtime' in printed and LOADER in printed
        assert 'unconfirmed' not in printed

    def test_an_undeploy_of_another_strategy_is_confirmed_too(self, service, capsys, monkeypatch):
        monkeypatch.setattr(mmr_cli, '_json_mode', False)
        runtime, _, _ = _armed(service)
        sdk = self._reload(service, runtime, [service.entry(name='broken', class_name=...)])
        assert mmr_cli._ack_strategy_config(sdk, 'review', present=False)
        assert 'entry broken is REFUSED' in ' '.join(capsys.readouterr().out.split())

    def test_its_own_refused_entry_is_its_failure_with_the_loaders_reason(self, service, capsys, monkeypatch):
        monkeypatch.setattr(mmr_cli, '_json_mode', False)
        monkeypatch.setattr(mmr_cli, '_exit_code', mmr_cli._exit_code, raising=False)
        runtime, _, _ = _armed(service)
        entry, source_hash = self._deployed(service, 'second', class_name=...)
        sdk = self._reload(service, runtime, [entry, service.entry()])

        assert not mmr_cli._ack_strategy_config(sdk, 'second', present=True, expected=entry, source_hash=source_hash)

        printed = ' '.join(capsys.readouterr().out.split())
        assert 'Configuration saved for second' in printed and 'REFUSED the entry' in printed and LOADER in printed

    def test_with_json_the_warning_is_on_stderr_and_stdout_stays_one_document(self, service, capsys, monkeypatch):
        monkeypatch.setattr(mmr_cli, '_json_mode', True)
        runtime, _, _ = _armed(service)
        entry, source_hash = self._deployed(service, 'second')
        sdk = self._reload(service, runtime, [service.entry(name='broken', class_name=...), entry])
        assert mmr_cli._ack_strategy_config(sdk, 'second', present=True, expected=entry, source_hash=source_hash)
        captured = capsys.readouterr()
        assert 'entry broken is REFUSED by the runtime' in captured.err
        assert 'REFUSED by the runtime' not in ' '.join(captured.out.split())


class TestStrategiesReloadPrintsThem:
    def _reload(self, warnings):
        reply = SimpleNamespace(is_success=lambda: True, warnings=warnings, obj=[])
        mmr_cli._handle_strategies(SimpleNamespace(reload_strategies=lambda **keywords: reply),
                                   argparse.Namespace(strat_action='reload'))

    def test_as_text(self, capsys, monkeypatch):
        monkeypatch.setattr(mmr_cli, '_json_mode', False)
        self._reload([refused_entry_warning('broken', LOADER)])
        printed = ' '.join(capsys.readouterr().out.split())
        assert 'Strategies reloaded' in printed and 'entry broken is REFUSED by the runtime' in printed
        assert LOADER in printed

    def test_as_one_json_document(self, capsys, monkeypatch):
        monkeypatch.setattr(mmr_cli, '_json_mode', True)
        self._reload([refused_entry_warning('broken', LOADER)])
        assert json.loads(capsys.readouterr().out) == {
            'success': True, 'message': 'Strategies reloaded', 'refused_entries': {'broken': LOADER}}

    @pytest.mark.parametrize('json_mode', [False, True])
    def test_a_reload_with_nothing_refused_prints_what_it_did(self, capsys, monkeypatch, json_mode):
        monkeypatch.setattr(mmr_cli, '_json_mode', json_mode)
        self._reload([])
        printed = capsys.readouterr().out
        if json_mode:
            assert json.loads(printed) == {'success': True, 'message': 'Strategies reloaded'}
        else:
            assert printed.split() == ['Strategies', 'reloaded']


# ---------------------------------------------------------------------------
# 3. An entry that fails INSIDE the loader is the loader's, as before.
# ---------------------------------------------------------------------------

def test_control_an_entry_that_fails_inside_the_loader_is_not_a_refused_entry(service):
    runtime, strategy, generation = _armed(service)
    applied = runtime._config_mtime
    service.write([service.entry(bar_size='1 week'), service.entry(name='one')])
    runtime._reconcile_sync()
    assert runtime._refused_entries == {} and runtime._config_mtime != applied
    assert runtime._load_failures['review']['attempts'] == 1, 'recorded for its bounded retry'
    assert runtime.get_strategy('one') is not None
    _holds_no_authority(runtime, strategy, generation)


# ---------------------------------------------------------------------------
# 4. A file that cannot be attributed entry by entry is refused WHOLE.
# ---------------------------------------------------------------------------

NOTHING_TO_ATTRIBUTE = {
    'emptied': '',
    'comment-only': '# every strategy removed\n',
    'without its strategies key': 'other: 1\n',
    'a list at the top': '- name: review\n',
    'a text at the top': 'strategies\n',
    'unparseable': 'strategies: [\n',
}


@pytest.mark.parametrize('shape', sorted(NOTHING_TO_ATTRIBUTE))
def test_a_file_refused_whole_retires_nothing_applies_nothing_and_is_offered_again_every_pass(
        service, shape, caplog):
    runtime, strategy, generation = _armed(service)
    applied = runtime._config_mtime
    service.write_text(NOTHING_TO_ATTRIBUTE[shape])

    with caplog.at_level(logging.ERROR):
        for _ in range(3):
            runtime._reconcile_sync()

    assert len([line for line in _errors(caplog) if 'failed to reload strategy config' in line]) == 3
    assert runtime._config_mtime == applied, 'not accepted as applied'
    assert runtime.get_strategy('review') is strategy and runtime._retired_strategies == []
    assert strategy.state == StrategyState.RUNNING and runtime._opening_authorized('review', generation)

    service.write_text('strategies: []\n')              # THIS is how everything is retired
    runtime._reconcile_sync()
    assert runtime.strategy_implementations == [] and runtime._config_mtime != applied
    _holds_no_authority(runtime, strategy, generation)


def test_a_refusal_of_the_whole_file_leaves_the_refused_entries_of_the_applied_one_remembered(service):
    runtime, _, _ = _armed(service)
    service.write([service.entry(name='broken', class_name=...), service.entry()])
    runtime._reconcile_sync()
    service.write_text('')
    runtime._reconcile_sync()
    assert runtime._refused_entries == {'broken': LOADER}, 'what is applied is still the file before it'


# ---------------------------------------------------------------------------
# 5. After any refusal the reconcile pass goes on.
# ---------------------------------------------------------------------------

class _Trader:
    """A trader service: its boot id, and what it is asked to publish."""

    def __init__(self):
        self.boot, self.published = 'boot', []

    def rpc(self, *args, **kwargs):
        return self

    def get_status(self):
        return {'boot_id': self.boot}

    def resolve_symbol(self, conid):
        return [_asx(conid)] if conid in LISTINGS else []

    def publish_contract(self, contract, delayed=False):
        self.published.append(int(contract.conId))

    def restarts(self):
        self.boot, self.published = self.boot + "'", []


def _write_text(stack, text):
    stack.config.write_text(text)
    stack._mtime += 10
    os.utime(stack.config, (stack._mtime, stack._mtime))


def _refuse(stack, shape):
    if shape == 'an entry refused ahead of the others':
        stack.entries = {'beta': stack.entry('beta', class_name=''), **stack.entries}
        stack.write()
    else:
        _write_text(stack, {'the file emptied': '', 'the file unparseable': 'strategies: [\n',
                            'the file with no strategies key': 'other: 1\n'}[shape])


REFUSALS = ['an entry refused ahead of the others', 'the file emptied', 'the file unparseable',
            'the file with no strategies key']


@pytest.mark.parametrize('shape', REFUSALS)
class TestThePassGoesOn:
    def test_after_a_trader_restart_every_loaded_strategys_feed_is_asked_for_again(self, tmp_path, shape):
        stack = Stack(tmp_path)
        try:
            stack.entries['alpha'] = stack.entry('alpha')
            stack.apply()
            trader = stack.runtime.trader_client = _Trader()
            stack.runtime._reconcile_sync()
            assert trader.published == [], 'nothing to ask: the trader is publishing all three'

            _refuse(stack, shape)
            stack.runtime._reconcile_sync()
            trader.restarts()
            stack.runtime._reconcile_sync()

            assert sorted(trader.published) == sorted(LISTINGS), 'the pass did not return at the refusal'
        finally:
            stack.close()

    def test_and_so_is_the_exit_feed_of_a_holding(self, tmp_path, shape):
        stack = Stack(tmp_path)
        try:
            _holding(stack, max_hold_bars=30)
            _refuse(stack, shape)
            stack.runtime._reconcile_sync()
            trader = stack.runtime.trader_client = _Trader()
            trader.boot = 'another'
            stack.runtime._reconcile_sync()
            assert HELD in trader.published
        finally:
            stack.close()


UNPUBLISHABLE = 1111                                     # WDS: the first instrument 'alpha' declares


class _TraderThatFailsOnePublish(_Trader):
    """Its answer for one instrument a loaded strategy declares is an error
    that is neither a timeout nor a lost connection: the strategies' own
    re-subscription raises at it, before it has reached the held one."""

    def publish_contract(self, contract, delayed=False):
        if int(contract.conId) == UNPUBLISHABLE:
            raise RuntimeError('cannot publish {}'.format(contract.conId))
        super().publish_contract(contract, delayed)


@pytest.mark.parametrize('shape', REFUSALS + ['the strategies key holding a number', 'a sound file'])
def test_a_holdings_exit_feed_is_asked_for_again_when_the_strategies_own_resubscription_raises(tmp_path, shape):
    """The branch that returned after a refused configuration asked for the
    holdings' exit feeds before it returned, whatever the re-subscription of
    the loaded strategies would have done. The pass that goes on asks for them
    after that re-subscription - also when it raises, at every pass, for as
    long as the file is refused. (A sound file is the control: a holding's
    exit feed does not depend on the strategies' subscriptions there either.)"""
    assert UNPUBLISHABLE != HELD and sorted(LISTINGS).index(UNPUBLISHABLE) < sorted(LISTINGS).index(HELD)
    stack = Stack(tmp_path)
    try:
        _holding(stack, max_hold_bars=30)
        if shape == 'the strategies key holding a number':
            _write_text(stack, 'strategies: 5\n')
        elif shape != 'a sound file':
            _refuse(stack, shape)
        stack.runtime._reconcile_sync()
        assert stack.runtime.get_strategy('alpha') is not None

        trader = stack.runtime.trader_client = _TraderThatFailsOnePublish()
        for _ in range(3):
            trader.restarts()                            # trader_service starts again: it publishes nothing
            with pytest.raises(RuntimeError, match='cannot publish'):
                stack.runtime._reconcile_sync()          # the pass leaves with the error, as a clean pass does
            assert trader.published == [HELD], 'the holding has its bars back, and so its time exit'
    finally:
        stack.close()


def test_a_strategy_behind_a_refused_entry_is_subscribed_in_the_pass_that_loads_it(tmp_path):
    """Loaded and deaf is what an early return after the refusal would leave."""
    stack = Stack(tmp_path)
    try:
        trader = stack.runtime.trader_client = _Trader()
        stack.entries = {'beta': stack.entry('beta', class_name=''), 'alpha': stack.entry('alpha')}
        stack.apply()
        alpha = stack.runtime.get_strategy('alpha')
        assert alpha is not None
        assert sorted(trader.published) == sorted(LISTINGS)
        assert all(alpha in stack.runtime.strategies[conid] for conid in LISTINGS)
    finally:
        stack.close()


def test_an_error_of_any_other_kind_from_the_loader_does_not_end_the_pass_either(tmp_path, monkeypatch, caplog):
    """The handler used to name three exception types; a file the process may
    not read (PermissionError) left the pass through the top."""
    stack = Stack(tmp_path)
    try:
        stack.entries['alpha'] = stack.entry('alpha')
        stack.apply()
        applied = stack.runtime._config_mtime
        trader = stack.runtime.trader_client = _Trader()
        trader.boot = 'another'
        stack.write()

        def unreadable(self, config_file):
            raise PermissionError(13, 'Permission denied', config_file)
        monkeypatch.setattr(StrategyRuntime, 'config_loader', unreadable)
        with caplog.at_level(logging.ERROR):
            stack.runtime._reconcile_sync()

        assert any('failed to reload strategy config' in line for line in _errors(caplog))
        assert stack.runtime._config_mtime == applied
        assert sorted(trader.published) == sorted(LISTINGS)
    finally:
        stack.close()


# ---------------------------------------------------------------------------
# 6. At start, a refused file or entry does not end the service.
# ---------------------------------------------------------------------------

class _ServiceStopped(Exception):
    pass


class _Clock:
    """``asyncio`` as the runtime module sees it, with the 30-second sleep of
    the service's loop replaced: each one runs the next of ``between_passes``,
    and the one after the last stops the service."""

    def __init__(self, between_passes):
        self.between_passes, self.loops = list(between_passes), 0

    def __getattr__(self, name):
        return getattr(asyncio, name)

    async def sleep(self, seconds):
        if seconds != 30:
            return await asyncio.sleep(0)
        self.loops += 1
        if not self.between_passes:
            raise _ServiceStopped()
        self.between_passes.pop(0)()


class _Subscriber:
    def __class_getitem__(cls, item):
        return cls

    def __init__(self, *args, **kwargs):
        pass

    async def subscriber(self, topic):
        return SimpleNamespace(subscribe=lambda observer: None)


def _a_process_that_has_loaded_nothing(stack, monkeypatch):
    """A new strategy-service process over the stack's files, up to the point
    where ``_run_services`` takes over."""
    with monkeypatch.context() as patched:
        patched.setattr(StrategyRuntime, '_reconcile_sync', lambda self: None)
        stack.start()
    runtime = stack.runtime
    assert runtime.strategy_implementations == [] and runtime._config_mtime == 0.0
    runtime.zmq_messagebus_client.connect = AsyncMock()
    runtime.zmq_strategy_rpc_server = SimpleNamespace(serve=AsyncMock())
    runtime.trader_client = trader = _Trader()
    trader.connect = AsyncMock()
    runtime.zmq_pubsub_server_address, runtime.zmq_pubsub_server_port = 'tcp://nowhere', 1
    runtime.ib_server_address, runtime.ib_server_port, runtime.strategy_runtime_ib_client_id = 'nowhere', 1, 900
    runtime.get_historical_data = AsyncMock()

    async def no_management():
        await asyncio.Event().wait()
    runtime._management_loop = no_management
    return runtime, trader


def _serve(runtime, monkeypatch, *between_passes):
    """The real ``_run_services`` until its loop has slept once more than
    ``between_passes`` has steps. Returns how often the loop was reached."""
    clock = _Clock(between_passes)
    monkeypatch.setattr(runtime_module, 'asyncio', clock)
    monkeypatch.setattr(runtime_module, 'TopicPubSub', _Subscriber)
    monkeypatch.setattr(runtime_module, 'IBHistoryWorker', lambda *args: SimpleNamespace(connected=True))

    async def served():
        try:
            await runtime._run_services()
        except _ServiceStopped:
            pass
        finally:
            runtime._management_task.cancel()
    asyncio.run(served())
    return clock.loops


STARTS_ON = {
    'an emptied file': '',
    'a file with no strategies key': 'other: 1\n',
    'an unparseable file': 'strategies: [\n',
    'a file whose strategies is not a list': 'strategies: {alpha: 1}\n',
}


class TestAtStartTheServiceStaysUp:
    def test_control_a_sound_file_is_loaded_and_the_loop_is_entered(self, tmp_path, monkeypatch):
        stack = Stack(tmp_path)
        try:
            stack.entries['alpha'] = stack.entry('alpha')
            stack.write()
            runtime, trader = _a_process_that_has_loaded_nothing(stack, monkeypatch)
            assert _serve(runtime, monkeypatch) == 1
            assert runtime.get_strategy('alpha') is not None and runtime._configuration_loaded_once is True
            assert sorted(trader.published) == sorted(LISTINGS)
        finally:
            stack.close()

    @pytest.mark.parametrize('shape', sorted(STARTS_ON))
    def test_a_file_refused_whole_is_said_and_applied_by_the_first_pass_after_its_repair(
            self, tmp_path, monkeypatch, caplog, shape):
        stack = Stack(tmp_path)
        try:
            _write_text(stack, STARTS_ON[shape])
            runtime, trader = _a_process_that_has_loaded_nothing(stack, monkeypatch)

            def repair():
                stack.entries['alpha'] = stack.entry('alpha')
                stack.write()

            with caplog.at_level(logging.ERROR):
                loops = _serve(runtime, monkeypatch, lambda: None, repair)

            assert loops == 3, 'it reached its loop and went round it'
            said = [line for line in _errors(caplog) if 'strategy config' in line]
            assert 'failed to load strategy config at start' in said[0]
            assert len([line for line in said if 'failed to reload strategy config' in line]) == 1, (
                'offered again by the pass before the repair')
            assert runtime._configuration_loaded_once is True, 'a deferred time exit is said from now on'
            assert runtime.get_strategy('alpha') is not None, 'the repaired file was applied'
            assert sorted(trader.published) == sorted(LISTINGS)
        finally:
            stack.close()

    def test_a_file_that_is_not_there_is_said_and_loaded_once_it_appears(self, tmp_path, monkeypatch, caplog):
        stack = Stack(tmp_path)
        try:
            stack.config.unlink()
            runtime, _ = _a_process_that_has_loaded_nothing(stack, monkeypatch)

            def appear():
                stack.entries['alpha'] = stack.entry('alpha')
                stack.write()

            with caplog.at_level(logging.ERROR):
                assert _serve(runtime, monkeypatch, appear) == 2
            assert any('failed to load strategy config at start' in line for line in _errors(caplog))
            assert runtime.get_strategy('alpha') is not None
        finally:
            stack.close()

    def test_a_refused_entry_is_named_and_the_rest_of_the_file_runs(self, tmp_path, monkeypatch, caplog):
        stack = Stack(tmp_path)
        try:
            stack.entries = {'beta': stack.entry('beta', class_name=''), 'alpha': stack.entry('alpha')}
            stack.write()
            runtime, trader = _a_process_that_has_loaded_nothing(stack, monkeypatch)

            def repair():
                stack.entries['beta'] = stack.entry('beta')
                stack.write()

            caplog.clear()
            with caplog.at_level(logging.INFO):
                loops = _serve(runtime, monkeypatch, lambda: None, repair)

            assert loops == 3
            assert len([line for line in _errors(caplog) if 'entry beta is REFUSED' in line]) == 1
            assert sum('strategy config changed, reloading' in r.getMessage() for r in caplog.records) == 1, (
                'the file counted as applied until it was repaired')
            assert sorted(s.name for s in runtime.strategy_implementations) == ['alpha', 'beta']
            assert runtime._refused_entries == {} and set(trader.published) == set(LISTINGS)
        finally:
            stack.close()
