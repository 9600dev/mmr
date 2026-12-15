"""What crosses the pipe between a strategy's child process and the parent (gap register G61).

A strategy's ``Signal`` is produced in a spawned child and is acted on in the
parent. Between the two it is flattened to JSON (``_signal_dict`` and
``_send_json`` in the child) and rebuilt and validated (``_signal_from_dict`` in
the parent). Until this file:

* none of the parent's refusals was executed by a test (shape, source_name /
  metadata types, finite numbers);
* ``close_by_time`` and ``max_hold_bars`` - the live flatten-by-time rule, which
  crosses this pipe with every open - were never sent through it;
* a NaN is stopped by two independent layers (the child's ``allow_nan=False``
  and the parent's finiteness check) and neither was tested through the real
  function; with both removed a NaN signal was delivered;
* what the SUPERVISOR does when the parent refuses a signal the child did send
  (a confidence of ``True``, a risk written as text) was pinned by nothing:
  catching that refusal and delivering "no signal" - the signal dropped, a SELL
  included, and the strategy left running - passed every test.

The functions are called through ``trader.strategy.callback_worker``, the path
the supervisor thread and the child take, and the second half of the file sends
real signals through real spawned workers. No broker, no network.

Two ``xfail(strict)`` statements stay, by decision (decision 8 of 2026-12-13:
"no order refused"). A ``max_hold_bars`` that is not a whole number of bars
(BUG-08) and a timezone-aware ``close_by_time`` (BUG-40) DO cross the pipe, and
the entry is placed. What was repaired is the record (unit D71): the fill is
applied and the holding is recorded without a rule that cannot be kept, with an
ERROR (tests/test_exit_rule_kept_or_none.py). The two tests still say what a
refusal at the pipe would be, and still fail: refusing there refuses the order.
"""
import ast
import asyncio
import datetime as dt
import hashlib
import json
import logging
import math
import queue
import textwrap
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import numpy as np
import pandas as pd
import pytest
from hypothesis import HealthCheck, given, settings, strategies as st
from ib_async import Contract, Ticker

import trader.strategy.callback_worker as callback_worker
import trader.trading.signal_codec as signal_codec
from review.test_review_strategy_contract import _make_runtime
from trader.objects import Action, BarSize
from trader.strategy.callback_worker import (
    StrategyCallbackWorker, _send_json, _signal_dict, _signal_from_dict)
from trader.trading.strategy import Signal, StrategyContext, StrategyState

FIELDS = {'source_name', 'action', 'probability', 'risk', 'conid', 'quantity', 'date_time', 'metadata',
          'max_hold_bars', 'close_by_time'}
MOMENT = dt.datetime(2026, 9, 8, 14, 30, 5, 250000)


def _signal(**changes):
    values = dict(source_name='orb', action=Action.BUY, probability=0.62, risk=0.31, conid=265598,
                  quantity=7.0, date_time=MOMENT, metadata={'range_high': 101.5, 'bars': [1, 2]},
                  max_hold_bars=20, close_by_time=dt.time(15, 45))
    values.update(changes)
    return Signal(**values)


def _over_the_pipe(signal):
    """Child encodes, the bytes cross, the parent decodes - as the worker does it."""
    sent = []
    _send_json(SimpleNamespace(send_bytes=sent.append), {'kind': 'result', 'signal': _signal_dict(signal)})
    return _signal_from_dict(json.loads(sent[0])['signal'])


def _wire(**changes):
    """A well-formed payload as the parent receives it, with some fields replaced."""
    values = json.loads(json.dumps(_signal_dict(_signal())))
    values.update(changes)
    return values


# ---------------------------------------------------------------------------
# What a valid signal looks like on the far side.
# ---------------------------------------------------------------------------

class TestAValidSignalArrivesUnchanged:
    def test_every_field_including_the_exit_rule(self):
        signal = _signal()
        assert _over_the_pipe(signal) == signal

    @pytest.mark.parametrize('changes', [
        dict(action=Action.SELL),
        dict(close_by_time=None, max_hold_bars=None),
        dict(close_by_time=dt.time(0, 0)),                        # midnight is a time, not "no rule"
        dict(close_by_time=dt.time(9, 30, 15, 500)),
        dict(max_hold_bars=1),
        dict(probability=0.0, risk=0.0, quantity=0.0),
        dict(probability=1, risk=0, quantity=3),                  # whole numbers stay numbers
        dict(conid=0),
        dict(metadata={}),
        dict(metadata={'nested': {'levels': [1.5, None, 'x', True]}}),
        dict(date_time=dt.datetime(2026, 9, 8, 14, 30, tzinfo=dt.timezone.utc)),
        dict(source_name=''),
    ])
    def test_variations(self, changes):
        signal = _signal(**changes)
        assert _over_the_pipe(signal) == signal

    def test_no_signal_is_no_signal(self):
        assert _signal_dict(None) is None
        assert _signal_from_dict(None) is None
        assert _over_the_pipe(None) is None

    def test_the_wire_form_is_plain_json(self):
        wire = _signal_dict(_signal())
        assert set(wire) == FIELDS
        assert wire['action'] == 'BUY'
        assert wire['date_time'] == '2026-09-08T14:30:05.250000'
        assert wire['close_by_time'] == '15:45:00' and wire['max_hold_bars'] == 20
        assert json.loads(json.dumps(wire)) == wire

    def test_numpy_scalars_a_strategy_puts_in_a_signal_arrive_as_plain_numbers(self):
        crossed = _over_the_pipe(_signal(probability=np.float64(0.5), quantity=np.int64(3),
                                         metadata={'atr': np.float32(1.5), 'window': np.array([1, 2])}))
        assert (crossed.probability, crossed.quantity) == (0.5, 3)
        assert crossed.metadata == {'atr': 1.5, 'window': [1, 2]}


# ---------------------------------------------------------------------------
# The child's side: what it will not send.
# ---------------------------------------------------------------------------

class TestWhatTheChildRefusesToSend:
    @pytest.mark.parametrize('returned', [{'action': 'BUY'}, 'BUY', 1, ('BUY', 0.5), object()])
    def test_anything_that_is_not_a_signal(self, returned):
        with pytest.raises(TypeError, match='on_prices must return Signal or None'):
            _signal_dict(returned)

    @pytest.mark.parametrize('field', ['probability', 'risk', 'quantity'])
    @pytest.mark.parametrize('value', [float('nan'), float('inf'), float('-inf')])
    def test_a_number_that_is_not_finite(self, field, value):
        sent = []
        with pytest.raises(ValueError):
            _send_json(SimpleNamespace(send_bytes=sent.append),
                       {'kind': 'result', 'signal': _signal_dict(_signal(**{field: value}))})
        assert sent == [], 'nothing reached the pipe'

    def test_a_non_finite_number_anywhere_in_the_metadata(self):
        sent = []
        with pytest.raises(ValueError):
            _send_json(SimpleNamespace(send_bytes=sent.append),
                       {'kind': 'result', 'signal': _signal_dict(_signal(metadata={'z': [1.0, float('nan')]}))})
        assert sent == []

    def test_a_response_larger_than_one_mebibyte(self):
        sent = []
        with pytest.raises(ValueError, match='exceeds 1 MiB'):
            _send_json(SimpleNamespace(send_bytes=sent.append),
                       {'kind': 'result', 'signal': _signal_dict(_signal(metadata={'blob': 'x' * (1024 * 1024)}))})
        assert sent == []

    def test_an_object_json_cannot_carry(self):
        with pytest.raises(TypeError, match='not JSON serialisable'):
            _send_json(SimpleNamespace(send_bytes=lambda data: None),
                       {'kind': 'result', 'signal': _signal_dict(_signal(metadata={'frame': object()}))})


# ---------------------------------------------------------------------------
# The parent's side: what it will not accept, whatever the child sent.
# ---------------------------------------------------------------------------

class TestWhatTheParentRefusesToAccept:
    @pytest.mark.parametrize('payload', [[], 'BUY', 7, True, {}, {'action': 'BUY'}])
    def test_a_payload_that_is_not_exactly_a_signals_fields(self, payload):
        with pytest.raises(ValueError, match='malformed strategy signal response'):
            _signal_from_dict(payload)

    @pytest.mark.parametrize('field', sorted(FIELDS))
    def test_a_payload_with_a_field_missing(self, field):
        payload = _wire()
        del payload[field]
        with pytest.raises(ValueError, match='malformed strategy signal response'):
            _signal_from_dict(payload)

    def test_a_payload_with_a_field_too_many(self):
        with pytest.raises(ValueError, match='malformed strategy signal response'):
            _signal_from_dict(_wire(order_type='MARKET'))

    @pytest.mark.parametrize('field', ['probability', 'risk', 'quantity'])
    @pytest.mark.parametrize('value', [float('nan'), float('inf'), float('-inf'), None, '0.5', True, False,
                                       [0.5], {'value': 0.5}])
    def test_a_number_that_is_not_a_finite_number(self, field, value):
        with pytest.raises(ValueError, match=f'signal {field} must be finite numeric data'):
            _signal_from_dict(_wire(**{field: value}))

    @pytest.mark.parametrize('field', ['probability', 'risk', 'quantity'])
    def test_a_whole_number_too_large_to_be_a_float_is_refused_too(self, field):
        """``math.isfinite`` cannot answer for it; the refusal is an OverflowError."""
        with pytest.raises(OverflowError):
            _signal_from_dict(_wire(**{field: 10 ** 400}))

    def test_the_first_bad_number_is_the_one_named(self):
        with pytest.raises(ValueError, match='signal probability must be finite numeric data'):
            _signal_from_dict(_wire(probability=float('nan'), risk=float('nan'), quantity=float('nan')))
        with pytest.raises(ValueError, match='signal risk must be finite numeric data'):
            _signal_from_dict(_wire(risk=float('nan'), quantity=float('nan')))

    @pytest.mark.parametrize('value', [None, 7, ['orb'], {'name': 'orb'}])
    def test_a_source_name_that_is_not_text(self, value):
        with pytest.raises(ValueError, match='source_name and metadata must be a string and a mapping'):
            _signal_from_dict(_wire(source_name=value))

    @pytest.mark.parametrize('value', [None, 'x', 7, [1, 2]])
    def test_metadata_that_is_not_a_mapping(self, value):
        with pytest.raises(ValueError, match='source_name and metadata must be a string and a mapping'):
            _signal_from_dict(_wire(metadata=value))

    @pytest.mark.parametrize('value, error', [('HOLD', KeyError), ('buy', KeyError), ('', KeyError),
                                              (None, KeyError), (1, KeyError), (['BUY'], TypeError)])
    def test_an_action_that_is_not_one_of_the_actions(self, value, error):
        with pytest.raises(error):
            _signal_from_dict(_wire(action=value))

    @pytest.mark.parametrize('value, error', [('yesterday', ValueError), ('', ValueError), (None, TypeError),
                                              (1757341805, TypeError)])
    def test_a_date_time_that_is_not_an_iso_instant(self, value, error):
        with pytest.raises(error):
            _signal_from_dict(_wire(date_time=value))

    @pytest.mark.parametrize('value, error', [('25:00', ValueError), ('soon', ValueError), (1545, TypeError),
                                              ([15, 45], TypeError)])
    def test_a_close_by_time_that_is_not_a_time_of_day(self, value, error):
        with pytest.raises(error):
            _signal_from_dict(_wire(close_by_time=value))

    def test_the_refusals_are_checked_in_a_fixed_order(self):
        """Action, then date_time, then close_by_time, then the types, then the numbers."""
        everything_wrong = dict(action='HOLD', date_time='yesterday', close_by_time='25:00',
                                source_name=None, probability=float('nan'))
        with pytest.raises(KeyError):
            _signal_from_dict(_wire(**everything_wrong))
        del everything_wrong['action']
        with pytest.raises(ValueError, match='Invalid isoformat string'):
            _signal_from_dict(_wire(**everything_wrong))
        del everything_wrong['date_time'], everything_wrong['close_by_time']
        with pytest.raises(ValueError, match='source_name and metadata'):
            _signal_from_dict(_wire(**everything_wrong))

    def test_the_payload_handed_in_is_not_modified(self):
        payload = _wire()
        before = json.dumps(payload, sort_keys=True)
        _signal_from_dict(payload)
        assert json.dumps(payload, sort_keys=True) == before


def _text(error, function, argument):
    with pytest.raises(error) as refusal:
        function(argument)
    return str(refusal.value)


class TestTheWordsOfARefusal:
    """A refused signal ends in the service log as ``strategy worker <name> failed:
    <type>: <text>``. These are the texts, word for word: they are what an
    operator greps for, and the spec under tests/invariants deliberately says
    only THAT a payload is refused and which number a refusal is about."""

    @pytest.mark.parametrize('returned, kind', [({'action': 'BUY'}, 'dict'), ('BUY', 'str'), (7, 'int'),
                                                (0.5, 'float'), ([], 'list'), (('BUY',), 'tuple')])
    def test_a_return_value_that_is_not_a_signal(self, returned, kind):
        assert _text(TypeError, _signal_dict, returned) == f'on_prices must return Signal or None, got {kind}'

    @pytest.mark.parametrize('payload', [[], 'BUY', 7, {}, {'action': 'BUY'}, {**_wire(), 'order_type': 'MKT'}])
    def test_a_payload_that_is_not_a_signals_fields(self, payload):
        assert _text(ValueError, _signal_from_dict, payload) == 'malformed strategy signal response'

    @pytest.mark.parametrize('field', sorted(FIELDS))
    def test_a_payload_with_one_field_missing(self, field):
        payload = _wire()
        del payload[field]
        assert _text(ValueError, _signal_from_dict, payload) == 'malformed strategy signal response'

    @pytest.mark.parametrize('changes', [dict(source_name=7), dict(source_name=None), dict(metadata=[1]),
                                         dict(metadata='x'), dict(source_name=None, metadata=None)])
    def test_a_name_or_metadata_of_the_wrong_type(self, changes):
        assert _text(ValueError, _signal_from_dict, _wire(**changes)) == (
            'signal source_name and metadata must be a string and a mapping')

    @pytest.mark.parametrize('field', ['probability', 'risk', 'quantity'])
    @pytest.mark.parametrize('value', [float('nan'), float('inf'), None, True, '0.5'])
    def test_a_number_that_cannot_be_used(self, field, value):
        assert _text(ValueError, _signal_from_dict, _wire(**{field: value})) == (
            f'signal {field} must be finite numeric data')

    def test_only_the_first_unusable_number_is_named(self):
        nan = float('nan')
        assert _text(ValueError, _signal_from_dict, _wire(probability=nan, risk=nan, quantity=nan)) == (
            'signal probability must be finite numeric data')
        assert _text(ValueError, _signal_from_dict, _wire(risk=nan, quantity=nan)) == (
            'signal risk must be finite numeric data')
        assert _text(ValueError, _signal_from_dict, _wire(quantity=nan)) == (
            'signal quantity must be finite numeric data')


class TestTheContractsSecondOpinion:
    """The numeric admission carries a contract that compares it, on every call,
    with a second statement of the same rule (``signal_codec._first_unusable``,
    written without ``math.isfinite``). The second statement is code as well;
    this is its table, and the admission's."""

    @pytest.mark.parametrize('numbers, named', [
        ((0.62, 0.31, 7.0), None), ((0, 1, -3), None), ((-0.0, 1e308, 5e-324), None),
        ((float('nan'), 0.31, 7.0), 'probability'), ((float('-inf'), float('nan'), 7.0), 'probability'),
        ((0.62, float('inf'), float('nan')), 'risk'), ((0.62, '0.3', None), 'risk'),
        ((0.62, 0.31, True), 'quantity'), ((0.62, 0.31, [7.0]), 'quantity'),
        ((None, None, None), 'probability')])
    def test_both_statements_name_the_first_number_that_cannot_be_used(self, numbers, named):
        assert signal_codec._first_unusable(*numbers) == named
        assert signal_codec.first_non_finite(*numbers) == named


_JSON = st.recursive(
    st.none() | st.booleans() | st.integers() | st.floats() | st.text(max_size=6),
    lambda children: st.lists(children, max_size=3) | st.dictionaries(st.text(max_size=4), children, max_size=3),
    max_leaves=6)


@settings(max_examples=400, deadline=None, suppress_health_check=list(HealthCheck))
@given(replaced=st.dictionaries(st.sampled_from(sorted(FIELDS)), _JSON, max_size=4), whole=st.none() | _JSON)
def test_for_any_json_the_parent_returns_a_well_formed_signal_or_refuses(replaced, whole):
    """The supervisor treats any exception as a failed worker. What must never
    happen is a Signal coming back with a number the executor cannot use."""
    payload = _wire(**replaced) if whole is None else whole
    try:
        signal = _signal_from_dict(payload)
    except (ValueError, KeyError, TypeError, OverflowError):
        return
    assert isinstance(signal, Signal)
    for value in (signal.probability, signal.risk, signal.quantity):
        assert isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)
    assert isinstance(signal.action, Action) and isinstance(signal.source_name, str)
    assert isinstance(signal.metadata, dict) and isinstance(signal.date_time, dt.datetime)
    assert signal.close_by_time is None or isinstance(signal.close_by_time, dt.time)


# ---------------------------------------------------------------------------
# The child must be able to import this module before it knows where its
# configuration lives.
# ---------------------------------------------------------------------------

def test_the_worker_module_imports_nothing_of_the_trading_system_at_import_time():
    """``_child_main`` points ``trader.container.MMR_CONFIG_DIR`` at the parent's
    configuration BEFORE the first ``trader`` import that reads it. Spawn imports
    this module first, to find ``_child_main``: a module-level ``trader`` import
    here would read the default configuration directory instead."""
    tree = ast.parse(Path(callback_worker.__file__).read_text())
    eager = []
    for node in tree.body:
        if isinstance(node, ast.Import):
            eager += [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            eager.append(node.module or '')
    assert [name for name in eager if name.split('.')[0] in ('trader', 'pandas', 'pyarrow', 'deal')] == []


def test_the_child_writes_to_the_pipe_through_its_sender_and_nothing_else():
    """The child's refusal of a non-finite number is ``_send_json``'s, and the
    spec states that half of the boundary through that function
    (tests/invariants/test_signal_codec.py). It is a statement about what leaves
    the child only for as long as nothing else writes to the child's end of the
    pipe: here, every use of the connection inside ``_child_main`` is a read, the
    close, or the first argument of ``_send_json``; and the sender writes one
    frame, after it has encoded and measured the whole response."""
    tree = ast.parse(Path(callback_worker.__file__).read_text())
    functions = {node.name: node for node in tree.body if isinstance(node, ast.FunctionDef)}
    child, sender = functions['_child_main'], functions['_send_json']
    assert child.args.args[0].arg == 'conn' and [argument.arg for argument in sender.args.args] == ['conn', 'value']

    parents = {id(node): parent for parent in ast.walk(child) for node in ast.iter_child_nodes(parent)}
    uses = []
    for node in ast.walk(child):
        if isinstance(node, ast.Name) and node.id == 'conn':
            parent = parents[id(node)]
            if isinstance(parent, ast.Attribute):
                uses.append(parent.attr)
            elif (isinstance(parent, ast.Call) and isinstance(parent.func, ast.Name) and parent.func.id == '_send_json'
                  and parent.args and parent.args[0] is node):
                uses.append('_send_json')
            else:
                uses.append(ast.dump(parent)[:60])
    assert sorted(uses) == ['_send_json', '_send_json', '_send_json', 'close', 'recv_bytes']

    written = [node for node in ast.walk(sender) if isinstance(node, ast.Call)
               and isinstance(node.func, ast.Attribute) and isinstance(node.func.value, ast.Name)
               and node.func.value.id == 'conn']
    assert [call.func.attr for call in written] == ['send_bytes']
    assert sender.body[-1].value is written[0], 'the frame is written last: a refused response leaves no partial frame'


# ---------------------------------------------------------------------------
# Real spawned workers.
# ---------------------------------------------------------------------------

_STRATEGY = '''
    import datetime as dt
    from trader.trading.strategy import Strategy, Signal
    from trader.objects import Action

    MOMENT = dt.datetime(2026, 9, 8, 14, 30, 5, 250000)

    class Isolated(Strategy):
        def on_prices(self, prices):
            case = int(prices['close'].iloc[-1])
            return {cases}[case]
'''


def _strategy_source(*expressions):
    cases = '[' + ', '.join(f'lambda self: {expression}' for expression in expressions) + ']'
    return textwrap.dedent(_STRATEGY).replace('{cases}[case]', f'{cases}[case](self)')


@pytest.fixture
def spawn(tmp_path, monkeypatch):
    import trader.container as container
    monkeypatch.setattr(container, 'MMR_CONFIG_DIR', tmp_path / 'config')
    workers = []

    def start(*expressions):
        path = tmp_path / f'strategy_{len(workers)}.py'
        path.write_text(_strategy_source(*expressions))
        context = StrategyContext(
            name='Isolated', bar_size=BarSize.Mins1, conids=[123], universe=None, historical_days_prior=0,
            paper_only=True, storage=SimpleNamespace(duckdb_path=str(tmp_path / 'history.duckdb')),
            universe_accessor=None, logger=logging.getLogger('worker-boundary'),
            params={}, deployment_generation='generation-1')
        worker = StrategyCallbackWorker(str(path), hashlib.sha256(path.read_bytes()).hexdigest(), 'Isolated',
                                        context, callback_timeout_s=60, startup_timeout_s=240)
        workers.append(worker)
        worker.wait_ready()
        return worker

    yield start
    for worker in workers:
        worker.stop()


def _ask(worker, case):
    """One bar whose close selects which signal the strategy returns.

    The worker reports a result or a failure, never both. Whichever it reports
    is put on the ONE queue returned, as ('result', CallbackResult) or
    ('failure', CallbackFailure): a test that expects the other one fails at
    once, and does not wait out a timeout on a queue nothing will ever reach.
    """
    reported = queue.Queue()
    frame = pd.DataFrame({'open': [100.0], 'high': [101.0], 'low': [99.0], 'close': [float(case)], 'volume': [5.0]},
                         index=pd.DatetimeIndex(['2026-09-08T16:00:00Z'], name='date'))
    assert worker.submit(123, frame, frame.index[-1], 'generation-1',
                         lambda result: reported.put(('result', result)),
                         lambda failure: reported.put(('failure', failure)))
    return reported


def _answer(worker, case):
    reported = _ask(worker, case)
    kind, result = reported.get(timeout=120)
    assert kind == 'result', f'the worker failed: {result.error_type}: {result.message}'
    assert reported.empty() and not worker.failed
    return result.signal


def _refusal(worker, case):
    reported = _ask(worker, case)
    kind, failure = reported.get(timeout=120)
    assert kind == 'failure', f'a result was delivered, with the signal {failure.signal!r}'
    assert reported.empty(), 'nothing was delivered'
    assert worker.failed
    return failure


@pytest.mark.timeout(300)
class TestThroughARealWorker:
    def test_the_exit_rule_and_every_other_field_arrive_as_the_strategy_built_them(self, spawn):
        worker = spawn(
            "Signal(self.name, Action.BUY, 0.62, 0.31, conid=265598, quantity=7.0, date_time=MOMENT, "
            "metadata={'range_high': 101.5, 'bars': [1, 2]}, max_hold_bars=20, close_by_time=dt.time(15, 45))",
            "Signal(self.name, Action.SELL, 0.5, 0.25, date_time=MOMENT)",
            "Signal(self.name, Action.BUY, 1, 0, quantity=3, date_time=MOMENT, close_by_time=dt.time(0, 0))",
            "None")
        assert _answer(worker, 0) == _signal(source_name='Isolated')
        assert _answer(worker, 1) == Signal('Isolated', Action.SELL, 0.5, 0.25, date_time=MOMENT)
        third = _answer(worker, 2)
        assert third.close_by_time == dt.time(0, 0) and third.max_hold_bars is None
        assert (third.probability, third.risk, third.quantity) == (1, 0, 3)
        assert _answer(worker, 3) is None
        assert _answer(worker, 0).max_hold_bars == 20, 'the worker is still serving'

    @pytest.mark.parametrize('field, value', [('probability', "float('nan')"), ('risk', "float('inf')"),
                                              ('quantity', "float('-inf')")])
    def test_a_non_finite_number_fails_the_worker_and_delivers_nothing(self, spawn, field, value):
        numbers = dict(probability='0.6', risk='0.4', quantity='3')
        numbers[field] = value
        worker = spawn("Signal(self.name, Action.BUY, {probability}, {risk}, quantity={quantity})".format(**numbers))
        failure = _refusal(worker, 0)
        assert 'ValueError' in failure.message and 'JSON compliant' in failure.message
        assert (failure.conid, failure.generation) == (123, 'generation-1')

    def test_a_return_value_that_is_not_a_signal_fails_the_worker(self, spawn):
        worker = spawn("{'action': 'BUY', 'probability': 0.6}")
        assert 'must return Signal or None' in _refusal(worker, 0).message

    # The refusals above are the CHILD's: it will not send them. These the child
    # does send - JSON carries true, text, null, a number and a list as readily
    # as it carries 0.6 - so the parent's own check is the only thing between
    # them and the executor, and the supervisor must treat that refusal as it
    # treats any other failure: the worker has failed, the caller is told why,
    # and no result - not even "no signal" - is delivered.
    ONLY_THE_PARENT_REFUSES = {
        'a confidence of True':
            ("Signal(self.name, Action.SELL, True, 0.4)", 'signal probability must be finite numeric data'),
        'a risk written as text':
            ("Signal(self.name, Action.BUY, 0.6, '0.4', quantity=3)", 'signal risk must be finite numeric data'),
        'a quantity of None':
            ("Signal(self.name, Action.BUY, 0.6, 0.4, quantity=None)", 'signal quantity must be finite numeric data'),
        'a name that is a number':
            ("Signal(7, Action.SELL, 0.6, 0.4)", 'signal source_name and metadata must be a string and a mapping'),
        'metadata that is a list':
            ("Signal(self.name, Action.BUY, 0.6, 0.4, metadata=[1, 2])",
             'signal source_name and metadata must be a string and a mapping'),
    }

    @pytest.mark.parametrize('case', sorted(ONLY_THE_PARENT_REFUSES))
    def test_a_signal_only_the_parent_refuses_fails_the_worker_and_delivers_nothing(self, spawn, case):
        returned, words = self.ONLY_THE_PARENT_REFUSES[case]
        worker = spawn(returned)
        failure = _refusal(worker, 0)
        assert (failure.error_type, failure.message) == ('ValueError', words)
        assert (failure.conid, failure.generation) == (123, 'generation-1')
        # ...and it has stopped for good: the next bar is refused for the same reason.
        again = queue.Queue()
        frame = pd.DataFrame({'close': [0.0]}, index=pd.DatetimeIndex(['2026-09-08T16:01:00Z'], name='date'))
        assert worker.submit(123, frame, frame.index[-1], 'generation-1', again.put, again.put) is False
        assert (again.get_nowait().message, again.empty()) == (words, True)

    @pytest.mark.xfail(strict=True, reason=(
        'decided 2026-12-13 (decision 8): such a rule IS delivered and the entry is placed; the holding is '
        'recorded without a rule that cannot be kept (D71). Not refused at the pipe: no order is refused for '
        'what a Signal carries'))
    @pytest.mark.parametrize('value', ["(20,)", "'20'"])
    def test_a_holding_period_that_is_not_a_positive_whole_number_of_bars_is_not_delivered(self, spawn, value):
        worker = spawn(f"Signal(self.name, Action.BUY, 0.6, 0.4, quantity=10, max_hold_bars={value})")
        kind, reported = _ask(worker, 0).get(timeout=120)
        if kind == 'failure':                                    # refused: the worker failed instead
            return
        delivered = reported.signal
        assert isinstance(delivered.max_hold_bars, int) and not isinstance(delivered.max_hold_bars, bool) \
            and delivered.max_hold_bars > 0, f'the parent was handed max_hold_bars={delivered.max_hold_bars!r}'

    @pytest.mark.xfail(strict=True, reason=(
        'decided 2026-12-13 (decision 8): such a rule IS delivered and the entry is placed; the holding is '
        'recorded without the rule (D71). Not refused at the pipe: no order is refused for what a Signal '
        'carries'))
    def test_a_close_by_time_that_carries_a_timezone_is_not_delivered(self, spawn):
        worker = spawn("Signal(self.name, Action.BUY, 0.6, 0.4, quantity=10, "
                       "close_by_time=dt.time(15, 45, tzinfo=dt.timezone.utc))")
        kind, reported = _ask(worker, 0).get(timeout=120)
        if kind == 'failure':
            return
        delivered = reported.signal
        assert delivered.close_by_time is None or delivered.close_by_time.tzinfo is None, (
            f'the parent was handed close_by_time={delivered.close_by_time!r}')


# What the child says of its STATE when it has started. The runtime holds the
# strategy in whatever state this answer names (``_start_callback_worker``), and
# the state decides what the strategy may do: RUNNING may open, anything else may
# not. Every stand-in for the child in this suite echoed the state it was asked
# to start in, so the one case in which the two differ - a strategy whose own
# enable() answers "waiting for my history" - had never crossed a real pipe. A
# child that reported the state it was ASKED to start in would have such a
# strategy held RUNNING, with opening authority, by its parent.
# (tests/invariants/test_tick_routing.py, "In whatever state", is the parent's
# half: what a strategy the child reports as waiting is then handed.)

_WAITS_FOR_ITS_HISTORY = '''
    from trader.trading.strategy import Strategy, Signal, StrategyState
    from trader.objects import Action

    class Waits(Strategy):
        """Its own enable() answers "waiting for my history", as the enable() of
        strategies/smi_crossover.py does while bars are missing."""
        def enable(self):
            self.state = StrategyState.WAITING_HISTORICAL_DATA
            return self.state

        def on_prices(self, prices):
            return Signal(self.name, Action.SELL, 0.5, 0.25, metadata={'state': int(self.state)})
'''


@pytest.mark.timeout(300)
@pytest.mark.parametrize('asked_to_start, answers', [
    (StrategyState.RUNNING, StrategyState.WAITING_HISTORICAL_DATA),      # its enable() ran, and had its say
    (StrategyState.INSTALLED, StrategyState.INSTALLED),                  # nobody enabled it: enable() did not run
], ids=['enabled', 'not-enabled'])
def test_a_real_child_answers_its_start_with_the_state_its_strategys_own_enable_left_it_in(
        tmp_path, monkeypatch, asked_to_start, answers):
    import trader.container as container
    monkeypatch.setattr(container, 'MMR_CONFIG_DIR', tmp_path / 'config')
    path = tmp_path / 'waits.py'
    path.write_text(textwrap.dedent(_WAITS_FOR_ITS_HISTORY))
    context = StrategyContext(
        name='Waits', bar_size=BarSize.Mins1, conids=[123], universe=None, historical_days_prior=0,
        paper_only=True, storage=SimpleNamespace(duckdb_path=str(tmp_path / 'history.duckdb')),
        universe_accessor=None, logger=logging.getLogger('worker-boundary'),
        params={}, deployment_generation='generation-1')
    worker = StrategyCallbackWorker(str(path), hashlib.sha256(path.read_bytes()).hexdigest(), 'Waits', context,
                                    initial_state=asked_to_start, callback_timeout_s=60, startup_timeout_s=240)
    try:
        assert worker.wait_ready()['state'] == int(answers), (
            f'asked to start {asked_to_start.name}, the child said its strategy is '
            f'{StrategyState(worker.ready_metadata["state"]).name}')
        # ...and a child whose strategy is waiting still answers the bars it is sent.
        answer = _answer(worker, 0)
        assert (answer.action, answer.metadata) == (Action.SELL, {'state': int(answers)})
    finally:
        worker.stop()


@pytest.mark.asyncio
@pytest.mark.timeout(300)
@pytest.mark.parametrize('confidence', ["float('nan')", 'True'],
                         ids=['a-NaN-the-child-will-not-send', 'a-True-only-the-parent-refuses'])
async def test_a_confidence_that_is_not_a_number_stops_a_real_strategy_and_reaches_no_executor(
        tmp_path, monkeypatch, confidence):
    """Runtime, real worker, real strategy, whichever side of the pipe refuses.
    The strategy must end in ERROR without opening authority and the executor
    must hear nothing - not a signal, and not "no signal" with the strategy
    left running."""
    import trader.container as container
    monkeypatch.setattr(container, 'MMR_CONFIG_DIR', tmp_path / 'config')
    monkeypatch.delenv('MMR_GAUNTLET_ENFORCE', raising=False)
    directory = tmp_path / 'strategies'
    directory.mkdir()
    source = directory / 'unsure.py'
    source.write_text(textwrap.dedent(f'''
        from trader.trading.strategy import Strategy, Signal
        from trader.objects import Action
        class Unsure(Strategy):
            def on_prices(self, frame):
                return Signal(self.name, Action.BUY, {confidence}, 0.4)
    '''))
    runtime = _make_runtime(tmp_path, directory)
    runtime.duckdb_path = str(tmp_path / 'runtime.duckdb')
    runtime._worker_limits = dict(callback_timeout_s=60.0, startup_timeout_s=240.0,
                                  max_frame_bytes=32 * 1024 * 1024, memory_limit_bytes=None)
    runtime._isolate_callbacks = True
    runtime._loop = asyncio.get_running_loop()
    runtime._load_enabled = lambda name: True
    runtime._last_dispatched_bar, runtime._oos_bars, runtime._oos_last, runtime._oos_logged = {}, {}, {}, set()
    runtime._tick_retention_days = 2
    runtime.event_store = MagicMock()
    runtime.zmq_messagebus_client = MagicMock()
    runtime.auto_executor = MagicMock()
    runtime.auto_executor.open_entry_bar.return_value = None
    await asyncio.to_thread(runtime.load_strategy, 'unsure', '1 min', [1], None, 0,
                            str(source), 'Unsure', '', False, True)
    try:
        strategy = runtime.get_strategy('unsure')
        assert strategy is not None and strategy.state == StrategyState.RUNNING and strategy.ctx.auto_execute
        generation = strategy.ctx.deployment_generation
        assert runtime._opening_authorized('unsure', generation)
        runtime.strategies[1] = [strategy]
        delivered, hand_result_on = [], runtime._callback_result
        runtime._callback_result = lambda strategy, result: (delivered.append(result), hand_result_on(strategy, result))
        stamp = pd.Timestamp('2026-09-08 14:00:00', tz='UTC')
        runtime._strategy_frame = lambda *args: pd.DataFrame({'close': [100.0]}, index=pd.DatetimeIndex([stamp]))
        ticker = Ticker(contract=Contract(conId=1), time=(stamp + pd.Timedelta(minutes=1)).to_pydatetime())
        ticker.last, ticker.volume = 100, 100
        runtime.on_ticker_next(ticker)
        deadline = asyncio.get_running_loop().time() + 240
        while strategy.state != StrategyState.ERROR:
            assert not delivered, f'the worker delivered {delivered[0].signal!r} and the strategy is still running'
            assert asyncio.get_running_loop().time() < deadline, 'the worker never reported the refusal'
            await asyncio.sleep(0.05)
        assert not delivered
        assert not runtime._opening_authorized('unsure', generation)
        runtime.auto_executor.submit_signal.assert_not_called()
        assert runtime._callback_workers['unsure'].failed
    finally:
        for worker in list(getattr(runtime, '_callback_workers', {}).values()):
            await asyncio.to_thread(worker.stop)
