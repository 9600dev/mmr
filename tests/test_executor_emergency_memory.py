"""What the emergency reduction reads from memory - and what a cell it cannot read does.

When the executor's journal cannot carry an exit, the exit is sized from what
is in memory: the published holding, the cached intents of the instrument and
the broker's order rows (see tests/test_executor_emergency_sizing.py for the
arithmetic). This file is about the READS themselves. The loop that sizes the
reduction has always read one intent at a time and of each only what decided
something:

* nothing more about a close request that was never submitted, a reducing order
  of unproven ownership, or an earlier holding's receipt;
* whether a broker row matched before the intent's own status, whether the
  row's identity is ambiguous before what it filled, what it filled before the
  published checkpoint;
* the captured exit authority for every receipt that counts, and an opening's
  entry bar only when a later entry could make the request obsolete;
* and nothing at all past a refusal or past the point where a later entry
  supersedes the request.

On memory that is what it should be, none of this can be seen. It decides what
happens on memory that is not - a payload written by an older version, a row
with a cell missing - and there both directions cost money:

  READ TOO MUCH   a cell the sizing has no reason to look at stops an exit that
                  could be sized: the position stays open while storage is down.
  READ TOO LITTLE a cell that cannot be read is stepped over, and a reduction
                  goes out that was never sized: sold on a timer that a later
                  entry had made obsolete, or without the authority it needs.

Every test drives the real ``AutoExecutor._retry_emergency_exits`` on a real
executor (state store, intent journal, the snapshot adapter of
tests/test_emergency_retry_restoration_contract.py) and then changes ONE thing
in what that executor holds in memory - a cell no writer produces today, which
is why it cannot be put there through the stores. The reduce-only endpoint is
a recorder: it never fills.

Nothing here imports the pure sizing module. The file states what the loop did
while it stood inline in ``_retry_emergency_exits`` and passes, unchanged, on
that code (bb94882: 31 passed). It is why the sizing, once extracted, is handed
its facts on demand instead of having them gathered up front. Gathered up
front (470e04d) 15 of the 31 fail: in five the exit that the loop sized is not
sent, in one a reduction goes out that the loop refused, in three an obsolete
request the loop released is kept, and in six the outcome is the same but the
fault that is logged names a cell the loop never read.
"""
import copy

import pytest

from test_emergency_retry_restoration_contract import (  # noqa: F401  (retry_owner is a fixture)
    CONID, OWNER, pending_add, remember, retry_owner,
)
from test_execution_recovery import recovery  # noqa: F401  (the fixture retry_owner is built on)
from trader.strategy.auto_executor import AutoExecutionError

ENTRY = '2026-07-06T10:39:00+00:00'      # the holding's entry bar (TS), as the journal writes it
OTHER_EPOCH = 'f' * 32


def _in_memory(ctx, monkeypatch, *, intents=None, rows=None, holding=None):
    """Change what the executor holds in memory, and nothing durable.

    ``intents(list) -> list``  the cached intent journal, as returned from now on;
    ``rows(list) -> list``     the broker's order rows in every snapshot from now on;
    ``holding(dict)``          applied to the published holding of (OWNER, CONID).
    """
    executor = ctx.executor
    if intents is not None:
        cached = executor.intents.cached
        monkeypatch.setattr(executor.intents, 'cached', lambda: intents(cached()))
    if rows is not None:
        snapshot = executor._execution_snapshot

        def doctored(*args, **kwargs):
            answer = dict(snapshot(*args, **kwargs))
            orders = answer.get('orders', [])
            if hasattr(orders, 'to_dict'):
                orders = orders.to_dict('records')
            answer['orders'] = rows([dict(row) for row in orders])
            return answer

        monkeypatch.setattr(executor, '_execution_snapshot', doctored)
    if holding is not None:
        with executor._view_lock:
            for row in executor._managed_view:
                if (row['strategy_name'], row['conid']) == (OWNER, CONID):
                    holding(row)
    executor._snapshot_cache = None


def _the_opening(intents):
    """The holding's own OPEN intent in a cached list (the first one)."""
    return next(intent for intent in intents if intent['kind'] == 'OPEN')


def _a_reducing_intent(intent_id, **payload):
    return dict(intent_id=intent_id, strategy=OWNER, conid=CONID, kind='PROTECTIVE', status='WORKING',
                payload=dict(dict(bar_ts=ENTRY), **payload))


def _sized(ctx):
    """What one pass did: (the quantities asked of the endpoint, the faults logged, still pending?)."""
    ctx.executor._retry_emergency_exits()
    return ([call['quantity'] for call in ctx.calls],
            [(type(fault), str(fault)) for _logged, fault in ctx.faults],
            ctx.executor.status_metrics()['emergency_exit_intents'] == 1)


# ---------------------------------------------------------------------------
# The control: nothing changed
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('timer', [True, False], ids=['a-timer', 'an-explicit-sell'])
def test_the_control_readable_memory_sizes_the_published_holding(retry_owner, monkeypatch, timer):
    """40 published, 100 manual shares beside them at the broker."""
    ctx = retry_owner
    remember(ctx, timer=timer)
    _in_memory(ctx, monkeypatch, intents=lambda intents: intents, rows=lambda rows: rows, holding=lambda row: None)
    assert _sized(ctx) == ([40], [], True)


# ---------------------------------------------------------------------------
# A cell the sizing has no reason to look at cannot stop the exit
# ---------------------------------------------------------------------------

def test_a_close_request_that_was_never_submitted_is_not_looked_into(retry_owner, monkeypatch):
    """It has no proposal, no order and no submission: nothing of it is at the
    broker, whatever else its payload holds. Its ``order_ids`` cell is null
    here - matching broker rows against that raises - and a broker row that
    would otherwise have to be told apart carries no ``filled`` cell."""
    ctx = retry_owner
    remember(ctx, timer=True)
    request = dict(intent_id='never-submitted', strategy=OWNER, conid=CONID, kind='CLOSE', status='WAITING',
                   payload=dict(bar_ts=ENTRY, order_ids=None))
    _in_memory(ctx, monkeypatch, intents=lambda intents: intents + [request],
               rows=lambda rows: rows + [dict(conId=CONID, orderId=9001, action='SELL')])
    assert _sized(ctx) == ([40], [], True)


def test_an_earlier_holdings_receipt_is_not_looked_into(retry_owner, monkeypatch):
    """A reducing order bound to ANOTHER ownership epoch is an old holding's
    receipt: not a delta of this one. Neither its order ids (null - matching a
    broker row against them raises) nor its own broker row (no ``filled``
    cell, an ambiguous identity) are read."""
    ctx = retry_owner
    remember(ctx, timer=True)
    old = _a_reducing_intent('old-stop', ownership_epoch=OTHER_EPOCH, order_ids=None)
    _in_memory(ctx, monkeypatch, intents=lambda intents: intents + [old],
               rows=lambda rows: rows + [dict(conId=CONID, orderId=9001, action='SELL'),
                                         dict(conId=CONID, orderId=9002, clientIntentId='old-stop',
                                              identityAmbiguous=True)])
    assert _sized(ctx) == ([40], [], True)


def test_an_opening_with_nothing_unseen_is_not_asked_for_its_entry_bar(retry_owner, monkeypatch):
    """A timer compares entry bars only against an opening whose fills go
    beyond what is published - the one case in which a later entry could own
    the holding. Here everything is published, and the opening's payload has
    no ``bar_ts`` at all."""
    ctx = retry_owner
    remember(ctx, timer=True)

    def without_bar(intents):
        del _the_opening(intents)['payload']['bar_ts']
        return intents

    _in_memory(ctx, monkeypatch, intents=without_bar)
    assert _sized(ctx) == ([40], [], True)


def test_an_intent_whose_broker_row_matched_is_not_asked_for_its_status(retry_owner, monkeypatch):
    """The status only decides what "no broker row yet" means."""
    ctx = retry_owner
    remember(ctx, timer=True)

    def without_status(intents):
        del _the_opening(intents)['status']
        return intents

    _in_memory(ctx, monkeypatch, intents=without_status)
    assert _sized(ctx) == ([40], [], True)


def test_the_published_checkpoints_are_not_read_while_no_receipt_needs_them(retry_owner, monkeypatch):
    """The opening is finished and the broker no longer lists its order: there
    is no fill to hold against a checkpoint, and the table is null."""
    ctx = retry_owner
    remember(ctx, timer=True)
    _in_memory(ctx, monkeypatch, rows=lambda rows: [], holding=lambda row: row.update(fill_checkpoints=None))
    assert _sized(ctx) == ([40], [], True)


# ---------------------------------------------------------------------------
# A cell the sizing must look at stops it - with the exception the read raised
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('retry_owner', [60], indirect=True)
def test_an_opening_with_unseen_fills_and_no_readable_entry_is_not_sold_on_a_timer(retry_owner, monkeypatch):
    """Published: 40 of a BUY of 60. The broker now shows it filled: 20 shares
    nobody has published. A timer may sell them only if they belong to the
    entry it was armed for - and this opening's entry bar is null. That is not
    "no later entry". Nothing is sized; the request stays for the next pass.

    (Stepping over the unreadable entry sold 60 on a timer here, 2026-12-10.)"""
    ctx = retry_owner
    remember(ctx, timer=True)
    ctx.sdk.accepted[0].update(filled=60, status='Filled')
    ctx.sdk.broker[CONID] = 160

    def null_bar(intents):
        _the_opening(intents)['payload']['bar_ts'] = None
        return intents

    _in_memory(ctx, monkeypatch, intents=null_bar)
    assert _sized(ctx) == ([], [(TypeError, "'>' not supported between instances of 'NoneType' and 'str'")], True)
    assert ctx.executor.state.open_position(OWNER, CONID)['quantity'] == 40


@pytest.mark.parametrize('retry_owner', [60], indirect=True)
@pytest.mark.parametrize('cell,fault', [
    ('missing', (KeyError, "'bar_ts'")),
    ('not a timestamp', (ValueError, "Invalid isoformat string: 'not a timestamp'")),
], ids=['no-entry-cell', 'entry-not-a-timestamp'])
def test_the_fault_logged_is_the_one_the_read_raised(retry_owner, monkeypatch, cell, fault):
    """Same book, the entry cell absent or garbage. What reaches the log is the
    read's own exception - the operator's only clue to which cell is bad."""
    ctx = retry_owner
    remember(ctx, timer=True)
    ctx.sdk.accepted[0].update(filled=60, status='Filled')
    ctx.sdk.broker[CONID] = 160

    def spoiled(intents):
        payload = _the_opening(intents)['payload']
        if cell == 'missing':
            del payload['bar_ts']
        else:
            payload['bar_ts'] = cell
        return intents

    _in_memory(ctx, monkeypatch, intents=spoiled)
    assert _sized(ctx) == ([], [fault], True)


def test_the_captured_authority_is_consulted_for_every_receipt_that_counts(retry_owner, monkeypatch):
    """An explicit SELL captured what it may flatten. Whether it covers an
    opening is asked for every opening the broker shows a row for, unseen fills
    or not - so an opening whose payload cannot answer (no ``bar_ts``) stops
    the sizing even though all 40 of its shares are published."""
    ctx = retry_owner
    remember(ctx)                                    # explicit: the scope is captured

    def without_bar(intents):
        del _the_opening(intents)['payload']['bar_ts']
        return intents

    _in_memory(ctx, monkeypatch, intents=without_bar)
    assert _sized(ctx) == ([], [(KeyError, "'bar_ts'")], True)


@pytest.mark.parametrize('rows_of,fault', [
    # a row with no `filled` cell: the lookup fails, by name
    (lambda row: [{key: value for key, value in row.items() if key != 'filled'}], (KeyError, "'filled'")),
    # the same row beside one whose identity is ambiguous: the identity is asked first
    (lambda row: [dict(row, identityAmbiguous=True), {key: value for key, value in row.items() if key != 'filled'}],
     (AutoExecutionError, 'ambiguous broker identity; ownership requires reconciliation')),
    # a cell that is not a number, after a readable one
    (lambda row: [row, dict(row, filled='forty')], (ValueError, "could not convert string to float: 'forty'")),
    # ...and before a row with no cell at all: rows are read in order
    (lambda row: [dict(row, filled=None), {key: value for key, value in row.items() if key != 'filled'}],
     (TypeError, "float() argument must be a string or a real number, not 'NoneType'")),
], ids=['no-filled-cell', 'ambiguous-beside-no-filled-cell', 'text-after-a-number', 'null-before-no-cell'])
def test_a_broker_row_is_read_identity_first_then_its_fill_row_by_row(retry_owner, monkeypatch, rows_of, fault):
    ctx = retry_owner
    remember(ctx, timer=True)
    _in_memory(ctx, monkeypatch, rows=lambda rows: [changed for row in rows for changed in rows_of(row)])
    assert _sized(ctx) == ([], [fault], True)


@pytest.mark.parametrize('ambiguous,fault', [
    (False, (AttributeError, "'NoneType' object has no attribute 'get'")),
    (True, (AutoExecutionError, 'ambiguous broker identity; ownership requires reconciliation')),
], ids=['a-readable-row-needs-its-checkpoint', 'an-ambiguous-row-never-gets-that-far'])
def test_the_checkpoint_is_read_after_the_fill_is_known_to_be_readable(retry_owner, monkeypatch, ambiguous, fault):
    ctx = retry_owner
    remember(ctx, timer=True)
    _in_memory(ctx, monkeypatch, rows=lambda rows: [dict(row, identityAmbiguous=ambiguous) for row in rows],
               holding=lambda row: row.update(fill_checkpoints=None))
    assert _sized(ctx) == ([], [fault], True)


@pytest.mark.parametrize('kind', ['OPEN', 'PROTECTIVE'])
def test_only_a_close_can_be_waiting_with_nothing_sent(retry_owner, monkeypatch, kind):
    """WAITING with no proposal and no order id means "the trader deferred it,
    nothing of it is at the broker" - for a CLOSE. No writer leaves an opening
    or a stop in that status. One found there all the same has no broker row
    and is not finished: an order nobody can account for, which holds the exit
    back like any other."""
    ctx = retry_owner
    remember(ctx, timer=True)
    epoch = ctx.executor.state.open_position(OWNER, CONID)['ownership_epoch']
    stray = dict(intent_id='stray', strategy=OWNER, conid=CONID, kind=kind, status='WAITING',
                 payload=dict(bar_ts=ENTRY, ownership_epoch=epoch, order_ids=[]))
    _in_memory(ctx, monkeypatch, intents=lambda intents: intents + [stray])
    assert _sized(ctx) == ([], [(AutoExecutionError, 'unresolved broker execution; emergency exit remains pending')],
                           True)


def test_TODAY_a_published_holding_with_no_checkpoint_table_counts_every_fill_as_unseen(retry_owner, monkeypatch):
    """PINNED AS FOUND, for the owner - not endorsed.

    The published holding normally carries, per intent, how much of that
    intent's fills its quantity already includes. Without the table at all,
    every checkpoint reads as zero: the opening's 40 filled shares are added to
    the 40 published, and with 100 shares held by hand in the same instrument
    the emergency exit asks for 80 - forty of them not the strategy's.

    No writer publishes a holding without the table (``_load_open_view`` always
    builds it), so this is the shape of a missing safety input whose default
    switches its own check off, not a live fault. Refusing instead - "what is
    published is not known" - is the owner's decision; this test changes with
    it, on purpose."""
    ctx = retry_owner
    remember(ctx, timer=True)
    _in_memory(ctx, monkeypatch, holding=lambda row: row.pop('fill_checkpoints'))
    assert _sized(ctx) == ([80], [], True)
    assert ctx.sdk.broker[CONID] == 140 and ctx.executor.state.open_position(OWNER, CONID)['quantity'] == 40


def test_the_published_quantity_is_read_before_anything_else(retry_owner, monkeypatch):
    """A holding whose quantity is not a number sizes nothing, and says so -
    whatever else in memory is unreadable too."""
    ctx = retry_owner
    remember(ctx, timer=True)
    broken = dict(intent_id='broken', strategy=OWNER, conid=CONID, kind='OPEN', status='WORKING', payload=None)
    _in_memory(ctx, monkeypatch, intents=lambda intents: [broken] + intents,
               holding=lambda row: row.update(quantity=None))
    assert _sized(ctx) == ([], [(TypeError, "float() argument must be a string or a real number, not 'NoneType'")],
                           True)


# ---------------------------------------------------------------------------
# Nothing is read past a refusal, or past a supersession
# ---------------------------------------------------------------------------

BROKEN_LATER = [
    dict(intent_id='broken', strategy=OWNER, conid=CONID, kind='OPEN', status='WORKING', payload=None),
    dict(intent_id='broken', conid=CONID, kind='OPEN', status='WORKING', payload={}),        # no strategy
    dict(intent_id='broken', strategy=OWNER, conid=CONID, status='WORKING', payload={}),      # no kind
]


@pytest.mark.parametrize('later', BROKEN_LATER, ids=['null-payload', 'no-strategy', 'no-kind'])
def test_a_reducing_order_of_unproven_ownership_is_refused_by_name_whatever_follows_it(
        retry_owner, monkeypatch, later):
    """The refusal names the reason an operator can act on. Neither the
    unproven order's own unreadable cells (null order ids) nor an intent
    further down the journal that cannot be read at all replace it."""
    ctx = retry_owner
    remember(ctx, timer=True)
    unproven = _a_reducing_intent('unproven-stop', order_ids=None)       # bound to no ownership epoch
    _in_memory(ctx, monkeypatch, intents=lambda intents: intents + [unproven, copy.deepcopy(later)])
    assert _sized(ctx) == ([], [(AutoExecutionError, 'reducing order ownership requires reconciliation')], True)


@pytest.mark.parametrize('later', BROKEN_LATER, ids=['null-payload', 'no-strategy', 'no-kind'])
def test_the_same_intent_before_the_refusal_is_what_stops_the_sizing(retry_owner, monkeypatch, later):
    """The control for the test above: journal order is the order of reading."""
    ctx = retry_owner
    remember(ctx, timer=True)
    unproven = _a_reducing_intent('unproven-stop', order_ids=None)
    _in_memory(ctx, monkeypatch, intents=lambda intents: intents + [copy.deepcopy(later), unproven])
    quantities, (fault,), pending = _sized(ctx)
    assert quantities == [] and pending
    assert fault[0] in (AttributeError, KeyError), 'the unreadable intent, not the refusal after it'


@pytest.mark.parametrize('later', BROKEN_LATER, ids=['null-payload', 'no-strategy', 'no-kind'])
def test_a_timer_made_obsolete_by_a_later_entry_is_released_whatever_follows_that_entry(
        retry_owner, monkeypatch, later):
    """A later entry has filled a share nobody has published: the timer armed
    for the earlier entry is obsolete, sells nothing and is let go. An intent
    after that entry in the journal is never reached - unreadable or not. (Read
    all the same, it kept the obsolete request pending, reserving the
    instrument against every later open.)"""
    ctx = retry_owner
    addition, _opening = pending_add(ctx, quantity=1)
    remember(ctx, timer=True)
    addition.update(filled=1, status='Filled')
    ctx.sdk.broker[CONID] += 1
    _in_memory(ctx, monkeypatch, intents=lambda intents: intents + [copy.deepcopy(later)])
    assert _sized(ctx) == ([], [], False)
    assert ctx.executor.state.open_position(OWNER, CONID)['quantity'] == 40


def test_an_unreadable_intent_of_another_instrument_is_none_of_this_holdings_business(retry_owner, monkeypatch):
    ctx = retry_owner
    remember(ctx, timer=True)
    elsewhere = [dict(intent_id='elsewhere', strategy=OWNER, conid=CONID + 1, kind='OPEN', status='WORKING',
                      payload=None),
                 dict(intent_id='another-owner', strategy='z_other_owner', conid=CONID, kind='CLOSE',
                      status='UNKNOWN', payload=None)]
    _in_memory(ctx, monkeypatch, intents=lambda intents: elsewhere + intents)
    assert _sized(ctx) == ([40], [], True)
