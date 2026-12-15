"""A declared conId that is not an integer, or that another instrument answers, is said (BUG-305).

``strategy_runtime.yaml`` reaches the loader untyped and the resolver decides
what a value means by its TYPE: a quoted conId (``conids: ["4391"]``) is looked
up as a TICKER, and the strategy is subscribed to - and with ``auto_execute``
can trade - the listing whose ticker that is (the Tokyo stock 4391 instead of
AMD). The three places that resolve a configured conId - the reconcile pass,
the service's start, the history backfill - take the first row of the answer
without comparing its conId with the one asked, and nothing in the log said
what the lookup answered: the first sign of the mistake was the order.

THIS FILE WAS THE INTERIM (BUG-305): a line, and nothing else, while the row
that answered was still subscribed. The owner's decision 58 is built for the
SUBSCRIPTION since D75: at the reconcile pass and at the service's start a
strategy is subscribed only to the row whose conId is the one it declared.
The tests below keep their states and their lines; what they assert about the
subscription turned round, and nothing else. NOT built, and as before here:
the loader loads such an entry, and the history backfill fetches the row that
answered (the bars of a downtime reach a holding only through that fetch:
tests/test_runtime_conid_exits.py).

1. At each of the three places, a declared value that is not an integer, or a
   first row whose conId is not the value asked, logs ONE ERROR per (strategy,
   declared value, what answered) per process, naming the strategy, the value
   as it was written and the row that answered.
2. It is said once: not by the next pass, and not again by another of the
   three places.
3. A value that is not an integer and that NOTHING answers is named as such -
   by the reconcile pass in its one line about an unanswered conId (BUG-304),
   by the start and the backfill in a line of their own.
4. The four spellings that read as "no conIds at all" (``0``, ``false``, an
   empty text, an empty mapping) get NO line: they are decision 206, and a
   line for them would turn four strict expected failures of
   tests/test_runtime_conid_identity.py into passes.
5. THE ROW THAT ANSWERED IS NOT SUBSCRIBED OR PUBLISHED for the strategy
   (D75); its history is backfilled as before; every exit goes out as before
   (tests/test_runtime_declared_conid_report_exits.py: a holding has its own
   exit feed), the strategy carries on with its other instruments and is not
   put in ERROR, and a line that cannot be made stops nothing.

Real ``StrategyRuntime``: the harness of tests/test_runtime_conid_identity.py
for the reconcile pass and the backfill, the real start of
tests/test_runtime_executor_composition.py for the service's start.
"""
import pytest
import yaml

import trader.strategy.strategy_runtime as runtime_module
from test_runtime_conid_identity import (
    AMD, TOKYO, Catalogue, Resolver, _apply, _backfill, _file, _listing, _routed, _runtime)
from test_runtime_declared_conid_unanswered import declared, said  # noqa: F401  (said: a fixture)
from test_runtime_executor_composition import _row, _started, service  # noqa: F401  (service: a fixture)
from trader.data.duckdb_store import DuckDBConnection
from trader.trading.strategy import StrategyState


@pytest.fixture(autouse=True)
def _no_enforcement_and_no_leaked_connections(monkeypatch):
    monkeypatch.delenv('MMR_GAUNTLET_ENFORCE', raising=False)
    yield
    DuckDBConnection._instances.clear()


# A declared value that is not an integer and EQUALS one: the conids line as it
# is written, the conId of the row a lookup by equality answers it with, how
# the line names the value, and what the line says of the answer.
EQUAL_NUMBERS = [
    ('[2222.0]', 2222, 'conId 2222.0 (a float, not an integer',
     'the same number, but a conId is written as an integer'),
    ('[true]', 1, 'conId True (a bool, not an integer', 'not that instrument'),
]


def _tokyo():
    return _listing(TOKYO, '4391', 'TSEJ')


@pytest.fixture
def a_log_that_fails(monkeypatch):
    """The runtime's logger raises on every line about a declared conId."""
    original = runtime_module.logging.error

    def broken(message, *args, **kwargs):
        if 'declares conId' in str(message):
            raise RuntimeError('the log cannot be written')
        return original(message, *args, **kwargs)
    monkeypatch.setattr(runtime_module.logging, 'error', broken)


# ---------------------------------------------------------------------------
# The reconcile pass.
# ---------------------------------------------------------------------------

class TestTheReconcilePass:
    def test_a_quoted_conid_names_the_listing_that_answered_and_is_not_subscribed_to_it(self, tmp_path, said):
        """Against the real universe store: AMD is conId 4391 and '4391' is a Tokyo ticker."""
        trader = Catalogue(tmp_path)
        runtime = _runtime(tmp_path, trader)

        _apply(runtime, _file('conids: ["4391"]', name='watcher'))

        line, = declared(said.errors, 'watcher')
        assert 'conId "4391"' in line and 'not an integer' in line, line
        assert f'(conId {TOKYO}, 4391, TSEJ)' in line and 'not that instrument' in line, line
        assert 'NOT subscribed' in line, line
        assert _routed(runtime, 'watcher') == [] and trader.published == [], 'not subscribed (decision 58)'

    def test_it_is_said_once_for_two_passes_and_not_again_by_the_backfill(self, tmp_path, said):
        trader = Catalogue(tmp_path)
        runtime = _runtime(tmp_path, trader)

        _apply(runtime, _file('conids: [4391, "4391"]', name='watcher'))
        runtime._reconcile_sync()
        fetched = _backfill(runtime)

        assert len(declared(said.errors, 'watcher')) == 1, said.errors
        assert fetched == [(AMD, 'watcher'), (TOKYO, 'watcher')], 'the history of both is fetched, as today'

    def test_an_integer_answered_by_a_row_of_another_conid(self, tmp_path, said):
        trader = Resolver({2222: [_listing(999, 'OTHER')]})
        runtime = _runtime(tmp_path, trader)

        _apply(runtime, _file('conids: [2222]', name='watcher'))
        runtime._reconcile_sync()

        line, = declared(said.errors, 'watcher')
        assert 'conId 2222 ' in line and '(conId 999, OTHER, NASDAQ)' in line and 'not that instrument' in line
        assert 'not an integer' not in line, line
        assert _routed(runtime, 'watcher') == [] and trader.published == [], 'not subscribed (decision 58)'

    @pytest.mark.parametrize('written, conid, named, verdict', EQUAL_NUMBERS, ids=['a float', 'a bool'])
    def test_a_float_or_a_bool_answered_by_the_row_of_the_equal_number_is_not_subscribed_to_it(
            self, tmp_path, said, written, conid, named, verdict):
        """``2222.0 == 2222`` and ``True == 1``: a resolver that looks a value up
        by equality answers both with the row of the INTEGER, and that row's
        conId equals the value declared. It is still not the conId declared -
        only an integer is one, and a bool is not an integer here."""
        trader = Resolver({conid: [_listing(conid, 'BHP')]})
        runtime = _runtime(tmp_path, trader)

        _apply(runtime, _file(f'conids: {written}', name='watcher'))
        runtime._reconcile_sync()

        assert type(trader.asked[0]) is not int and trader.asked[0] == conid, 'asked as written; the row answered'
        assert _routed(runtime, 'watcher') == [] and trader.published == [], 'not subscribed (decision 58)'
        line, = declared(said.errors, 'watcher')
        assert named in line and f'(conId {conid}, BHP, NASDAQ)' in line and verdict in line, line
        assert 'NOT subscribed' in line, line
        assert said.warnings == [], 'and nothing says that the catalogue answers for it'

    def test_each_strategy_that_declares_it_gets_its_own_line(self, tmp_path, said):
        trader = Catalogue(tmp_path)
        runtime = _runtime(tmp_path, trader)
        both = _file('conids: ["4391"]', name='a') + ''.join(
            _file('conids: ["4391"]', name='b').splitlines(True)[1:])

        _apply(runtime, both)
        runtime._reconcile_sync()

        assert len(declared(said.errors, 'a')) == 1 and len(declared(said.errors, 'b')) == 1, said.errors

    @pytest.mark.parametrize('written, named', [
        ('["4391"]', 'conId "4391" (a text, not an integer'),
        ('[4391.0]', 'conId 4391.0 (a float, not an integer'),
        ('[true]', 'conId True (a bool, not an integer'),
    ])
    def test_a_value_that_is_not_an_integer_and_that_nothing_answers_is_named_in_the_one_line(
            self, tmp_path, said, written, named):
        """One line, not two: the reconcile pass's line about a conId nothing
        answers says that the value is not an integer."""
        trader = Resolver()
        runtime = _runtime(tmp_path, trader)

        _apply(runtime, _file(f'conids: {written}', name='watcher'))
        runtime._reconcile_sync()

        line, = declared(said.errors, 'watcher')
        assert named in line and 'no row' in line, line
        assert _routed(runtime, 'watcher') == []

    def test_a_listing_that_answers_later_is_said_then(self, tmp_path, said):
        """Nothing answered the quoted number when the entry was loaded; the
        catalogue then gains the listing whose ticker it is. THAT is the line
        an operator needs - and the strategy is not subscribed to it, and is
        not told that the catalogue answers for it again."""
        trader = Resolver()
        runtime = _runtime(tmp_path, trader)
        _apply(runtime, _file('conids: ["4391"]', name='watcher'))
        assert len(declared(said.errors, 'watcher')) == 1

        trader.rows['4391'] = [_tokyo()]
        runtime._reconcile_sync()
        runtime._reconcile_sync()

        first, second = declared(said.errors, 'watcher')
        assert f'(conId {TOKYO}, 4391, TSEJ)' in second and 'not that instrument' in second, second
        assert _routed(runtime, 'watcher') == [] and trader.published == [] and said.warnings == []

    @pytest.mark.parametrize('written', ['0', 'false', '""', '{}'])
    def test_the_spellings_that_read_as_no_conids_get_no_line(self, tmp_path, said, written):
        """Decision 206, not this line's: nothing is asked and nothing is said."""
        trader = Catalogue(tmp_path)
        runtime = _runtime(tmp_path, trader)

        _apply(runtime, _file(f'conids: {written}', name='watcher'))
        runtime._reconcile_sync()

        assert runtime.get_strategy('watcher') is not None
        assert trader.asked == [] and said.errors == [] and said.warnings == []

    def test_control_the_first_of_two_rows_is_the_one_asked(self, tmp_path, said):
        trader = Resolver({2222: [_listing(2222, 'BHP'), _listing(999, 'OTHER')]})
        runtime = _runtime(tmp_path, trader)

        _apply(runtime, _file('conids: [2222]', name='watcher'))
        runtime._reconcile_sync()

        assert said.errors == [] and _routed(runtime, 'watcher') == [2222]

    def test_the_second_of_two_rows_is_the_one_asked(self, tmp_path, said):
        """The row subscribed is the one whose conId was declared, wherever it stands in the answer."""
        trader = Resolver({2222: [_listing(999, 'OTHER'), _listing(2222, 'BHP')]})
        runtime = _runtime(tmp_path, trader)

        _apply(runtime, _file('conids: [2222]', name='watcher'))
        runtime._reconcile_sync()

        assert said.errors == [] and _routed(runtime, 'watcher') == [2222] and trader.published == [2222]

    def test_a_row_that_answers_after_nothing_did_is_subscribed_and_said_once_it_is_the_one_declared(
            self, tmp_path, said):
        """Nothing, then another instrument, then the row itself: only the last
        is subscribed, and only then is the catalogue said to answer again."""
        trader = Resolver()
        runtime = _runtime(tmp_path, trader)
        _apply(runtime, _file('conids: [2222]', name='watcher'))
        trader.rows[2222] = [_listing(999, 'OTHER')]
        runtime._reconcile_sync()
        assert _routed(runtime, 'watcher') == [] and said.warnings == []

        trader.rows[2222] = [_listing(2222, 'BHP')]
        runtime._reconcile_sync()
        runtime._reconcile_sync()

        assert _routed(runtime, 'watcher') == [2222] and trader.published == [2222]
        assert len([line for line in said.warnings if 'answers for it again' in line]) == 1, said.warnings

    def test_a_line_that_cannot_be_made_changes_nothing(self, tmp_path, a_log_that_fails):
        trader = Catalogue(tmp_path)
        runtime = _runtime(tmp_path, trader)
        restored = []
        runtime._restore_exit_feeds = lambda: restored.append(True)

        _apply(runtime, _file('conids: ["4391", 4391]', name='watcher'))

        assert _routed(runtime, 'watcher') == [AMD] and trader.published == [AMD]
        assert restored == [True], 'the exit feeds of the holdings are restored by the same pass'


# ---------------------------------------------------------------------------
# The history backfill.
# ---------------------------------------------------------------------------

class TestTheHistoryBackfill:
    def test_a_listing_first_answered_to_the_backfill_is_said_by_it_and_fetched_as_before(self, tmp_path, said):
        trader = Resolver({AMD: [_listing(AMD, 'AMD')]})
        runtime = _runtime(tmp_path, trader)
        _apply(runtime, _file('conids: [4391, "4391"]', name='watcher'))
        before = len(declared(said.errors, 'watcher'))       # the reconcile pass: nothing answered the text

        trader.rows['4391'] = [_tokyo()]
        fetched = _backfill(runtime)

        assert fetched == [(AMD, 'watcher'), (TOKYO, 'watcher')], 'as today (BUG-22)'
        line, = declared(said.errors, 'watcher')[before:]
        assert 'conId "4391"' in line and f'(conId {TOKYO}, 4391, TSEJ)' in line, line

    def test_a_value_that_is_not_an_integer_and_that_nothing_answers(self, tmp_path, said):
        trader = Resolver({AMD: [_listing(AMD, 'AMD')]})
        runtime = _runtime(tmp_path, trader)
        _apply(runtime, _file('conids: [4391, 4391.5]', name='watcher'))
        before = len(declared(said.errors, 'watcher'))

        fetched = _backfill(runtime)

        assert fetched == [(AMD, 'watcher')]
        line, = declared(said.errors, 'watcher')[before:]
        assert 'conId 4391.5 (a float, not an integer' in line and 'answered with nothing' in line, line

    def test_control_integers_answered_by_their_own_rows_say_nothing(self, tmp_path, said):
        trader = Catalogue(tmp_path)
        runtime = _runtime(tmp_path, trader)
        _apply(runtime, _file('conids: [4391]', name='watcher'))

        assert _backfill(runtime) == [(AMD, 'watcher')] and said.errors == []

    def test_a_line_that_cannot_be_made_changes_nothing(self, tmp_path, a_log_that_fails):
        trader = Catalogue(tmp_path)
        runtime = _runtime(tmp_path, trader)
        _apply(runtime, _file('conids: [4391, "4391"]', name='watcher'))
        runtime.__dict__.pop('_declared_conids_misanswered', None)     # as if the backfill were the first to see it

        assert _backfill(runtime) == [(AMD, 'watcher'), (TOKYO, 'watcher')]


# ---------------------------------------------------------------------------
# The service's start.
# ---------------------------------------------------------------------------

class TestTheStartOfTheService:
    def test_a_quoted_conid_names_the_listing_that_answered_and_is_not_subscribed_to_it(
            self, service, tmp_path, monkeypatch, said):
        rows = {'4391': [_row(999001, '4391')], 1111: [_row(1111, 'WDS')]}
        strategy, routed, published = _started(service(trading_mode='paper'), tmp_path, monkeypatch, rows,
                                               [1111, '4391'])

        line, = declared(said.errors, 'watcher')
        assert 'conId "4391"' in line and '(conId 999001, 4391, ASX)' in line and 'not that instrument' in line
        assert routed == [1111] and published == [1111], 'not subscribed (decision 58)'
        assert strategy.state != StrategyState.ERROR, 'and it carries on with the instrument it did declare'

    def test_an_integer_answered_by_a_row_of_another_conid(self, service, tmp_path, monkeypatch, said):
        rows = {2222: [_row(999, 'OTHER')]}
        strategy, routed, published = _started(service(trading_mode='paper'), tmp_path, monkeypatch, rows, [2222])

        line, = declared(said.errors, 'watcher')
        assert 'conId 2222 ' in line and '(conId 999, OTHER, ASX)' in line and 'not that instrument' in line
        assert routed == [] and published == [], 'not subscribed (decision 58)'
        assert strategy.state != StrategyState.ERROR

    @pytest.mark.parametrize('written, conid, named, verdict', EQUAL_NUMBERS, ids=['a float', 'a bool'])
    def test_a_float_or_a_bool_answered_by_the_row_of_the_equal_number_is_not_subscribed_to_it(
            self, service, tmp_path, monkeypatch, said, written, conid, named, verdict):
        """As in the reconcile pass: the row of the equal integer answers, and
        the start subscribes the strategy to its other instrument alone."""
        value, = yaml.safe_load(written)
        rows = {conid: [_row(conid, 'BHP')], 3333: [_row(3333, 'CSL')]}
        assert type(value) is not int and rows.get(value), 'the stand-in answers the value with that row'
        strategy, routed, published = _started(service(trading_mode='paper'), tmp_path, monkeypatch, rows,
                                               [value, 3333])

        assert routed == [3333] and published == [3333], 'not subscribed (decision 58)'
        line, = declared(said.errors, 'watcher')
        assert named in line and f'(conId {conid}, BHP, ASX)' in line and verdict in line, line
        assert 'NOT subscribed' in line, line
        assert strategy.state != StrategyState.ERROR, 'and it carries on with the instrument it did declare'

    def test_a_value_that_is_not_an_integer_and_that_nothing_answers(self, service, tmp_path, monkeypatch, said):
        """The start has always said that nothing answers and put the strategy
        in ERROR; the new line says that the value was not an integer."""
        rows = {1111: [_row(1111, 'WDS')]}
        strategy, routed, published = _started(service(trading_mode='paper'), tmp_path, monkeypatch, rows,
                                               [1111, '4391'])

        line, = declared(said.errors, 'watcher')
        assert 'conId "4391" (a text, not an integer' in line and 'answered with nothing' in line, line
        assert routed == [1111] and published == [1111] and strategy.state == StrategyState.ERROR, 'as today'

    def test_control_integers_answered_by_their_own_rows_say_nothing(self, service, tmp_path, monkeypatch, said):
        rows = {1111: [_row(1111, 'WDS')], 2222: [_row(2222, 'BHP'), _row(999, 'OTHER')]}
        strategy, routed, published = _started(service(trading_mode='paper'), tmp_path, monkeypatch, rows,
                                               [1111, 2222])

        assert declared(said.errors, 'watcher') == [] and routed == [1111, 2222]

    def test_a_line_that_cannot_be_made_changes_nothing(self, service, tmp_path, monkeypatch, a_log_that_fails):
        rows = {'4391': [_row(999001, '4391')], 1111: [_row(1111, 'WDS')], 3333: [_row(3333, 'CSL')]}
        strategy, routed, published = _started(service(trading_mode='paper'), tmp_path, monkeypatch, rows,
                                               [1111, '4391', 3333])

        assert routed == [1111, 3333] and published == [1111, 3333]
        assert strategy.state != StrategyState.ERROR
