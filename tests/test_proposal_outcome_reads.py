"""The span's helpers read a journal row exactly as they did with ``getattr`` and ``next``.

``proposal_outcome.submission_span`` and ``_selected_events`` are declared
side-effect free (``@deal.safe``), and tests/test_kernel_purity.py reads every
statement such a function reaches: its vocabulary has no ``getattr`` (with a
name that is not a literal it reaches anything), no ``next`` and nothing of
``datetime``. As first written (decision 50, BUG-45) the two functions used all
three and failed that check, which took the unit out of the trunk again.

They now say the same things in the vocabulary: a ``try`` / ``except
AttributeError`` around a plain attribute read (what ``getattr``'s third
argument means), a loop that stops at the first own row (what ``next`` over a
generator with a default means), and the day of slack as a module constant.
Nothing about WHICH events are a proposal's may have changed with that, and
this file is what holds it: the forms the unit was reviewed with are written
out below, and the module's are compared with them - on the unit's own example
table for the span, on every shape of row a caller can hand over (the store's
``TradingEvent``, a bare object, a row with no ``event_type`` / ``metadata`` /
``id``, an attribute that raises ``AttributeError`` from a property, an event
type that is a word, an enum, or something else with a ``value``), and on
generated ones.
"""
import datetime as dt
import pathlib
import sys
from types import SimpleNamespace

import pytest
from hypothesis import given, settings, strategies as st

from trader.data.event_store import EventType, TradingEvent
from trader.trading import proposal_outcome
from trader.trading.proposal_outcome import _own, submission_span

NOW = dt.datetime(2026, 11, 14, 10, 0)
MINE = ':proposal:42:1946'


# --------------------------------------------------------------------------- the forms the unit was reviewed with

def reviewed_etype(ev):
    t = getattr(ev, 'event_type', '')
    return str(getattr(t, 'value', t))


def reviewed_mark(ev):
    if reviewed_etype(ev) != 'ORDER_SUBMITTED':
        return None
    metadata = getattr(ev, 'metadata', None)
    identity = metadata.get('submission_identity') if isinstance(metadata, dict) else None
    return identity if isinstance(identity, str) else ''


def reviewed_has_row_id(ev):
    return getattr(ev, 'id', None) is not None


def reviewed_span(marks, own_suffix):
    start = next((index for index, mark in enumerate(marks) if _own(mark, own_suffix)), 0)
    for end in range(start + 1, len(marks)):
        if marks[end] is not None and not _own(marks[end], own_suffix):
            return start, end
    return start, len(marks)


def reviewed_floor(created_at):
    return (created_at - dt.timedelta(days=1)) if created_at else None


# --------------------------------------------------------------------------- rows of every shape

class _Elsewhere:
    """An attribute that exists on the class and answers AttributeError: what
    ``getattr``'s default covers and ``hasattr`` calls absent."""

    def __init__(self, raising, **fields):
        self._raising = raising
        self.__dict__.update(fields)

    def __getattr__(self, name):
        # only reached for a name __dict__ does not hold
        raise AttributeError(name)

    @property
    def event_type(self):
        if 'event_type' in self._raising:
            raise AttributeError('event_type')
        return EventType.ORDER_SUBMITTED

    @property
    def metadata(self):
        if 'metadata' in self._raising:
            raise AttributeError('metadata')
        return {'submission_identity': 's:a:7:proposal:42:1946'}

    @property
    def id(self):
        if 'id' in self._raising:
            raise AttributeError('id')
        return 7


class _Valued:
    """Not an enum, and it has a ``value``."""
    value = 'ORDER_SUBMITTED'

    def __str__(self):
        return 'not what is read'


class _Wordless:
    """An event type with no ``value``: read through ``str``."""

    def __str__(self):
        return 'ORDER_SUBMITTED'


_TYPES = ['ORDER_SUBMITTED', 'ORDER_FILLED', '', None, 0, EventType.ORDER_SUBMITTED, EventType.ORDER_FILLED,
          EventType.ORDER_CANCELLED, _Valued(), _Wordless(), SimpleNamespace(value=EventType.ORDER_SUBMITTED),
          SimpleNamespace(value=None)]
_METADATA = [None, {}, {'submission_identity': 's:a:7:proposal:42:1946'}, {'submission_identity': ''},
             {'submission_identity': 42}, {'submission_identity': None}, {'remaining': 0.0},
             [('submission_identity', 'a list is not a mapping')], 'submission_identity']
_IDS = [None, 0, 1, 7, '7']


def _rows():
    rows = [object(), SimpleNamespace(), None, 0, 'ORDER_SUBMITTED',
            TradingEvent(event_type=EventType.ORDER_SUBMITTED, timestamp=NOW, strategy_name='proposal', order_id=1946,
                         metadata={'submission_identity': 's:a:7:proposal:42:1946'}),
            TradingEvent(event_type=EventType.ORDER_SUBMITTED, timestamp=NOW, strategy_name='proposal', order_id=1946),
            TradingEvent(event_type=EventType.ORDER_FILLED, timestamp=NOW, strategy_name='proposal', order_id=1946, id=12),
            _Elsewhere(set()), _Elsewhere({'event_type'}), _Elsewhere({'metadata'}), _Elsewhere({'id'}),
            _Elsewhere({'event_type', 'metadata', 'id'})]
    for kind in _TYPES:
        rows.append(SimpleNamespace(event_type=kind))                     # no metadata, no id
        rows.append(SimpleNamespace(event_type=kind, metadata={'submission_identity': 's:x'}, id=3))
    for metadata in _METADATA:
        rows.append(SimpleNamespace(event_type=EventType.ORDER_SUBMITTED, metadata=metadata))
        rows.append(SimpleNamespace(event_type='ORDER_SUBMITTED', metadata=metadata, id=None))
        rows.append(SimpleNamespace(metadata=metadata))                    # no event type at all
    for row_id in _IDS:
        rows.append(SimpleNamespace(event_type=EventType.ORDER_FILLED, id=row_id))
        rows.append(SimpleNamespace(id=row_id))
    return rows


ROWS = _rows()


def test_the_rows_tried_are_of_every_shape():
    """A comparison over rows that all take one branch says nothing."""
    assert len(ROWS) > 70
    assert {reviewed_etype(row) for row in ROWS} >= {'', 'None', '0', 'ORDER_SUBMITTED', 'ORDER_FILLED',
                                                     'ORDER_CANCELLED', 'EventType.ORDER_SUBMITTED'}
    assert {reviewed_mark(row) for row in ROWS} == {None, '', 's:a:7:proposal:42:1946', 's:x'}
    assert {reviewed_has_row_id(row) for row in ROWS} == {True, False}


@pytest.mark.parametrize('row', ROWS, ids=[f'{index}-{type(row).__name__}' for index, row in enumerate(ROWS)])
def test_a_row_is_read_as_it_was_with_getattr(row):
    assert proposal_outcome._etype(row) == reviewed_etype(row)
    assert proposal_outcome._mark(row) == reviewed_mark(row)
    assert proposal_outcome._has_row_id(row) is reviewed_has_row_id(row)


def test_only_a_missing_attribute_is_a_default():
    """``getattr(row, name, default)`` takes the default on AttributeError and
    on nothing else; so does the read that replaced it."""
    class Broken:
        @property
        def event_type(self):
            raise KeyError('event_type')

        @property
        def id(self):
            raise ValueError('id')

    for read, reviewed in [(proposal_outcome._etype, reviewed_etype), (proposal_outcome._mark, reviewed_mark)]:
        with pytest.raises(KeyError):
            reviewed(Broken())
        with pytest.raises(KeyError):
            read(Broken())
    with pytest.raises(ValueError):
        reviewed_has_row_id(Broken())
    with pytest.raises(ValueError):
        proposal_outcome._has_row_id(Broken())

    class Unprintable:
        def __str__(self):
            raise AttributeError('raised by str(), not by the read of an attribute')

    # ... and only for the READ: what `str` raises afterwards is not a missing attribute
    for kind in (Unprintable(), SimpleNamespace(value=Unprintable())):
        for read in (reviewed_etype, proposal_outcome._etype, reviewed_mark, proposal_outcome._mark):
            with pytest.raises(AttributeError, match='raised by str'):
                read(SimpleNamespace(event_type=kind))


# --------------------------------------------------------------------------- the span, without `next`

def _the_unit_s_span_table():
    """The example table of tests/test_proposal_event_span.py, read from the test's own parametrize mark."""
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
    try:
        import test_proposal_event_span as unit
    finally:
        sys.path.pop(0)
    marks = unit.test_the_rows_of_one_order_number_that_are_one_submission_s.pytestmark
    [table] = [mark.args[1] for mark in marks if mark.name == 'parametrize']
    return table


def test_the_span_of_every_example_of_the_unit_is_the_one_next_gave():
    table = _the_unit_s_span_table()
    assert len(table) >= 12
    for marks, own_suffix, span in table:
        assert submission_span(marks, own_suffix) == reviewed_span(marks, own_suffix) == span, (marks, own_suffix)


_MARK = st.one_of(st.none(), st.sampled_from(['', 's:a:7:proposal:42:1946', 's:a:7:proposal:43:1946',
                                              's:b:9:proposal:42:1946', 's:a:7:proposal:142:1946', MINE]))


@settings(max_examples=500, deadline=None)
@given(marks=st.lists(_MARK, max_size=12),
       own_suffix=st.sampled_from(['', MINE, ':proposal:43:1946', ':proposal:44:1946', '1946', ':']))
def test_the_span_is_the_one_next_gave_for_any_rows(marks, own_suffix):
    assert submission_span(marks, own_suffix) == reviewed_span(marks, own_suffix)


# --------------------------------------------------------------------------- the day of slack, as a constant

def test_the_slack_is_the_day_it_was():
    assert proposal_outcome._SLACK == dt.timedelta(days=1)
    for created_at in (None, NOW, dt.datetime(2026, 3, 1), dt.datetime.min + dt.timedelta(days=1)):
        mine = (created_at - proposal_outcome._SLACK) if created_at else None
        assert mine == reviewed_floor(created_at)


@pytest.mark.parametrize('hours, kept', [(23, True), (24, True), (25, False)])
def test_the_lower_bound_is_still_a_day_below_the_proposal(hours, kept):
    """Through the function itself: an event a day before the proposal is its
    own, an hour more and it is a stranger's."""
    event = SimpleNamespace(id=1, event_type=EventType.ORDER_FILLED, order_id=1946, metadata={},
                            timestamp=NOW - dt.timedelta(hours=hours))
    assert proposal_outcome.events_for_proposal([event], [1946], NOW, 'proposal:42') == ([event] if kept else [])


# --------------------------------------------------------------------------- and the check they were rewritten for

def test_the_two_contracted_functions_are_declared_side_effect_free_and_are():
    """tests/test_kernel_purity.py checks whatever is decorated ``@deal.safe``:
    a function that lost the decorator would pass it by not being asked."""
    sys.path.insert(0, str(pathlib.Path(__file__).resolve().parent))
    try:
        import test_kernel_purity as gate
    finally:
        sys.path.pop(0)
    for function in ('submission_span', '_selected_events'):
        assert ('trader.trading.proposal_outcome', function) in gate.DECLARED
        assert gate.impurities('trader.trading.proposal_outcome', function) == []
