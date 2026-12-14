"""A declared conId the catalogue cannot answer is said in the strategy service's own log (BUG-304).

A strategy that is loaded or edited while the service runs, and declares a
conId the local catalogue has no row for (stale, mistyped, or its row removed
later), keeps running on its other instruments and never receives a bar for
that one. The reconcile pass used to skip it without a word: the only trace was
a WARNING in trader_service's log - another file - every thirty seconds and
without the strategy's name. The same condition at a service start has always
logged an ERROR.

Now, in the reconcile pass:

1. a declared conId for which the resolver answers nothing logs ONE ERROR per
   (strategy, declared value), naming both;
2. it is not repeated by the passes that follow;
3. when a row answers again, one WARNING says so - and a row that goes missing
   after that is a new finding, said again;
4. NOTHING ELSE CHANGES: the strategy keeps its other instruments, the conId is
   asked again at every pass, and a line that cannot be made stops neither the
   subscriptions nor the exit feeds behind them.

Report only. Whether the strategy should be stopped instead is the owner's
(decision 170); what a conId that is not an integer is answered with is
BUG-305, in tests/test_runtime_declared_conid_misanswered.py.

Real ``StrategyRuntime`` over temporary files (the harness of
tests/test_runtime_conid_identity.py); the trader service is a stand-in that
records what it is asked.
"""
from types import SimpleNamespace

import pytest

import trader.strategy.strategy_runtime as runtime_module
from test_runtime_conid_identity import AMD, Resolver, _apply, _file, _listing, _routed, _runtime
from trader.data.duckdb_store import DuckDBConnection


@pytest.fixture
def said(monkeypatch):
    """``said.errors`` / ``said.warnings``: what the runtime's own logger was
    handed at those levels, formatted. Spied at the logger (see ``runtime_log``
    in tests/test_runtime_conid_identity.py for why not caplog)."""
    lines = SimpleNamespace(errors=[], warnings=[])
    for level, into in (('error', lines.errors), ('warning', lines.warnings)):
        original = getattr(runtime_module.logging, level)

        def spy(message, *args, _original=original, _into=into, **kwargs):
            _into.append(str(message) % args if args else str(message))
            return _original(message, *args, **kwargs)
        monkeypatch.setattr(runtime_module.logging, level, spy)
    return lines


def declared(lines, name):
    """The lines about a conId the strategy ``name`` declares."""
    return [line for line in lines if f'strategy {name} declares conId' in line]


@pytest.fixture(autouse=True)
def _no_enforcement_and_no_leaked_connections(monkeypatch):
    monkeypatch.delenv('MMR_GAUNTLET_ENFORCE', raising=False)
    yield
    DuckDBConnection._instances.clear()


def _two_strategies(conids_a, conids_b):
    return _file(f'conids: {conids_a}', name='a') + ''.join(_file(f'conids: {conids_b}', name='b').splitlines(True)[1:])


class TestAReconcilePassSaysWhichDeclaredConIdNothingAnswers:
    def test_one_error_names_the_strategy_and_the_conid(self, tmp_path, said):
        trader = Resolver({AMD: [_listing(AMD, 'AMD')]})
        runtime = _runtime(tmp_path, trader)

        _apply(runtime, _file('conids: [4391, 404]', name='watcher'))

        line, = declared(said.errors, 'watcher')
        assert 'conId 404 ' in line and 'no row' in line and 'no bars' in line, line
        assert said.errors == [line], 'and nothing is said about the conId that resolved'

    def test_it_is_said_once_for_any_number_of_passes(self, tmp_path, said):
        trader = Resolver({AMD: [_listing(AMD, 'AMD')]})
        runtime = _runtime(tmp_path, trader)

        _apply(runtime, _file('conids: [4391, 404]', name='watcher'))
        for _ in range(3):
            runtime._reconcile_sync()

        assert len(declared(said.errors, 'watcher')) == 1, said.errors
        assert trader.asked.count(404) == 4, 'the conId is still asked at every pass: a row added later is found'

    def test_each_strategy_that_declares_it_gets_its_own_line(self, tmp_path, said):
        trader = Resolver({AMD: [_listing(AMD, 'AMD')]})
        runtime = _runtime(tmp_path, trader)

        _apply(runtime, _two_strategies('[404]', '[4391, 404, 405]'))
        runtime._reconcile_sync()

        assert len(declared(said.errors, 'a')) == 1 and 'conId 404 ' in declared(said.errors, 'a')[0]
        about_b = declared(said.errors, 'b')
        assert len(about_b) == 2 and 'conId 404 ' in about_b[0] and 'conId 405 ' in about_b[1], said.errors

    def test_when_a_row_answers_again_one_line_says_so_and_a_later_loss_is_said_again(self, tmp_path, said):
        trader = Resolver({AMD: [_listing(AMD, 'AMD')]})
        runtime = _runtime(tmp_path, trader)
        _apply(runtime, _file('conids: [4391, 404]', name='watcher'))
        assert len(declared(said.errors, 'watcher')) == 1 and declared(said.warnings, 'watcher') == []

        trader.rows[404] = [_listing(404, 'NEW')]            # the catalogue gains the row
        runtime._reconcile_sync()
        runtime._reconcile_sync()

        back, = declared(said.warnings, 'watcher')
        assert 'conId 404 ' in back and 'again' in back, back
        assert _routed(runtime, 'watcher') == [404, AMD] and len(declared(said.errors, 'watcher')) == 1

        del trader.rows[404]                                 # and loses it again: a new finding
        runtime._reconcile_sync()
        runtime._reconcile_sync()

        assert len(declared(said.errors, 'watcher')) == 2 and len(declared(said.warnings, 'watcher')) == 1

    def test_control_a_conid_that_resolves_says_nothing(self, tmp_path, said):
        trader = Resolver({AMD: [_listing(AMD, 'AMD')]})
        runtime = _runtime(tmp_path, trader)

        _apply(runtime, _file('conids: [4391]', name='watcher'))
        runtime._reconcile_sync()

        assert said.errors == [] and said.warnings == [] and _routed(runtime, 'watcher') == [AMD]


class TestNothingElseChanges:
    def test_the_strategy_keeps_running_on_its_other_instruments(self, tmp_path, said):
        """The owner's spec example (tests/invariants/test_tick_routing.py): the
        instrument nobody can resolve is not routed, the others are."""
        trader = Resolver({AMD: [_listing(AMD, 'AMD')], 11: [_listing(11)]})
        runtime = _runtime(tmp_path, trader)

        _apply(runtime, _file('conids: [11, 404, 4391]', name='watcher'))

        assert _routed(runtime, 'watcher') == [11, AMD] and trader.published == [11, AMD]
        assert trader.asked == [11, 404, AMD]
        assert runtime.get_strategy('watcher') is not None and len(declared(said.errors, 'watcher')) == 1

    def test_a_line_that_cannot_be_made_stops_neither_the_subscriptions_nor_the_exit_feeds(
            self, tmp_path, monkeypatch):
        """The line is made inside the pass that maintains every feed. If making
        it fails, the instruments after it are still subscribed and the feeds of
        the holdings are still restored."""
        trader = Resolver({AMD: [_listing(AMD, 'AMD')], 11: [_listing(11)]})
        runtime = _runtime(tmp_path, trader)
        restored = []
        runtime._restore_exit_feeds = lambda: restored.append(True)
        original = runtime_module.logging.error

        def broken(message, *args, **kwargs):
            if 'declares conId' in str(message):
                raise RuntimeError('the log cannot be written')
            return original(message, *args, **kwargs)
        monkeypatch.setattr(runtime_module.logging, 'error', broken)

        _apply(runtime, _file('conids: [404, 11, 4391]', name='watcher'))

        assert _routed(runtime, 'watcher') == [11, AMD] and trader.published == [11, AMD]
        assert restored == [True], 'the exit feeds of the holdings are restored by the same pass'
