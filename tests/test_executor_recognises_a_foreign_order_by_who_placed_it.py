"""The executor recognises a foreign order by who placed it (fix unit D40, rules 1 to 4; BUG-11, the executor's half).

Owner decision 12 (2026-12-13), the question as put: "the executor recognises a foreign order
by client, not by owner name".

WHAT WAS WRONG. ``AutoExecutor._is_owned_protective`` and the deferral prediction told the
strategy's own orders from foreign ones by the owner name in the order reference alone.
Another API client's stop under the strategy's name was taken for the strategy's protection:
adopted as the holding's stop, and asked to be cancelled before a close - a cancel the trader
never makes, so the close waited for good.

THE RULES (the brief's numbers; rule 5 is tests/test_executor_keeps_a_stop_cut_around_an_order_not_ours.py):

  1. a row is the strategy's OWN protective order iff it carries the strategy's name, is a
     working SELL stop on the instrument, and does not show that the trader's client did not
     place it;
  2. a row is FOREIGN for the deferral prediction when it carries another owner's name, OR
     is a STOP under the strategy's name that shows the trader's client did not place it
     (the order that used to be taken for the holding's own stop: no close ever left behind
     it). HANDED BACK with D37: an order under the strategy's name that the trader's client
     did not place and that is NOT a stop. The close is not predicted behind it; it goes to
     the trader, as it always did
     (``test_an_order_under_the_strategys_name_that_is_not_a_stop_is_left_to_the_trader``);
  3. the predicted DEFERRED sentence names the order as the trader names it since D38, and a
     deferral the executor predicted is examined by the row it names - by its number, or by
     its permanent id when it has no API order id;
  4. a snapshot that does not state the trader's client id is read by the rule there was.

"Shows that the trader's client did not place it" is ONE function, ``_placed_elsewhere``,
and rule 5's reader asks it too: the snapshot states the trader's client id and the row has
an API order id under another client's id, or is a working order with no API order id. A row
that states no client id shows nothing and is read by its name, as before.

NOT BUILT, handed back: a verdict of the TRADER that names a manual order is not waited on by
its permanent id (see ``test_a_verdict_of_the_trader_is_examined_as_it_always_was``); and the
part of rule 2 named above. Both for one reason: the trader's snapshot goes on listing an
order its client did not place after that order has ended (D37 rule 6 is not built), and only
the trader, asked again, reads every client's open orders.
"""
from types import SimpleNamespace

import pytest
from hypothesis import given, settings
from hypothesis import strategies as st
from ib_async import Order, OrderStatus, Stock, Trade

from test_executor_keeps_a_stop_cut_around_an_order_not_ours import (
    CONID, OTHER_CLIENT, TRADER, trader_cuts_stops_around_orders_not_ours)
from test_executor_unpriceable_stop import OWNER, executor_under, open_holding
from trader.strategy.auto_executor import (
    _DEFERRED_MANUAL_ORDER, _DEFERRED_ORDER_ID, _PREDICTED_DEFERRAL_ENDING, AutoExecutor)
from trader.trading.executioner import TradeExecutioner

HELD = 140.0
ANOTHER, NOBODY = 'orb_other', ''
BY_THE_TRADER, BY_CLIENT_77, TYPED_INTO_TWS = 'the trader\'s client', 'API client 77', 'no API order id'


def stop_row(name, placed_by, quantity=HELD, **fields):
    row = dict(conId=CONID, action='SELL', orderType='STP', status='Submitted', brokerStatus='Submitted',
               orderRef=name, totalQuantity=float(quantity), filled=0.0, permId=9041,
               orderId=0 if placed_by == TYPED_INTO_TWS else 41,
               clientId={BY_THE_TRADER: TRADER, BY_CLIENT_77: OTHER_CLIENT, TYPED_INTO_TWS: 0}[placed_by])
    row.update(fields)
    return row


def bare_executor(rows, client_id=TRADER):
    executor = AutoExecutor.__new__(AutoExecutor)
    snapshot = dict(complete=True, orders=rows)
    if client_id is not None:
        snapshot['client_id'] = client_id
    executor._execution_snapshot = lambda intent=None: snapshot
    executor._unreleased = lambda found, strategy, conid: found
    return executor


# ---------------------------------------------------------------------------
# Rules 1, 2 and 4: one expected cell each
# ---------------------------------------------------------------------------

@pytest.mark.parametrize('covers', [True, False], ids=['covers-the-holding', 'covers-part'])
@pytest.mark.parametrize('placed_by', [BY_THE_TRADER, BY_CLIENT_77, TYPED_INTO_TWS])
@pytest.mark.parametrize('name', [OWNER, ANOTHER, NOBODY], ids=['the-strategys-name', 'another-name', 'no-name'])
def test_own_foreign_and_predicted_by_name_and_by_who_placed_the_order(name, placed_by, covers):
    row = stop_row(name, placed_by, HELD if covers else HELD - 40)
    own = name == OWNER and placed_by == BY_THE_TRADER
    executor = bare_executor([row])

    assert AutoExecutor._is_owned_protective(row, OWNER, CONID, TRADER) is own
    assert (AutoExecutor._protective_rows([row], OWNER, CONID, TRADER) == [row]) is own
    assert (executor._own_live_protectives(None, OWNER, CONID) == [row['orderId']]) is own
    assert (AutoExecutor._covering_foreign_row(OWNER, CONID, HELD, [row], TRADER) is not None) is (not own and covers)
    assert AutoExecutor._foreign_reductions_reserve_all(OWNER, CONID, HELD, [row], TRADER) is (not own and covers)
    # ... and the prediction reads the client id the snapshot of the pass states, unasked:
    assert (executor._foreign_reservation_covering(OWNER, CONID, HELD, [row]) is not None) is (not own and covers)


@pytest.mark.parametrize('placed_by', [BY_THE_TRADER, BY_CLIENT_77, TYPED_INTO_TWS])
@pytest.mark.parametrize('name', [OWNER, ANOTHER, NOBODY], ids=['the-strategys-name', 'another-name', 'no-name'])
@pytest.mark.parametrize('stated', [None, True, '7', 7.0], ids=repr)
def test_a_snapshot_that_states_no_client_id_is_read_by_the_owner_name_alone(stated, name, placed_by):
    """Rule 4: an older trader_service. Nothing shows who placed a row."""
    row = stop_row(name, placed_by)
    own = name == OWNER
    executor = bare_executor([row], client_id=stated)

    assert AutoExecutor._is_owned_protective(row, OWNER, CONID, stated) is own
    assert AutoExecutor._is_owned_protective(row, OWNER, CONID) is own
    assert (executor._own_live_protectives(None, OWNER, CONID) == [row['orderId']]) is own
    assert (AutoExecutor._covering_foreign_row(OWNER, CONID, HELD, [row], stated) is not None) is (not own)
    verdict = executor._foreign_reservation_covering(OWNER, CONID, HELD, [row])
    assert (verdict is not None) is (not own)
    if verdict is not None:     # ... and worded as it always was: by the row's number
        assert f"[{row['orderId']} (owner {name or 'operator'})]; that owner must retire" in verdict
        assert 'MMR never cancels' not in verdict


@pytest.mark.parametrize('fields, elsewhere', [
    (dict(), True),                                                  # another API client's numbered order
    (dict(clientId=TRADER), False),                                  # the trader's own
    (dict(clientId=None), False),                                    # who placed it is not stated: nothing shown
    (dict(clientId=True), False),
    (dict(orderId=None), False),
    (dict(orderId='41'), False),
    (dict(orderId=0, clientId=0), True),                             # typed into TWS, working
    (dict(orderId=0, clientId=TRADER), True),                        # no API order id is nobody's API order
    (dict(orderId=0, clientId=0, status='Filled', brokerStatus='Filled'), False),   # IB reports a COMPLETED order
    (dict(orderId=0, clientId=TRADER, status='Cancelled', brokerStatus='Cancelled'), False),  # without one: ours too
    (dict(status='Filled', brokerStatus='Filled'), True),            # another client's, ended: still theirs
])
def test_which_rows_show_that_the_traders_client_did_not_place_them(fields, elsewhere):
    row = stop_row(OWNER, BY_CLIENT_77, **fields)
    assert AutoExecutor._placed_elsewhere(row, TRADER) is elsewhere
    assert AutoExecutor._is_owned_protective(row, OWNER, CONID, TRADER) is (not elsewhere)


@pytest.mark.parametrize('kind', ['LMT', 'MKT', 'MOC'])
@pytest.mark.parametrize('placed_by', [BY_CLIENT_77, TYPED_INTO_TWS])
def test_an_order_under_the_strategys_name_that_is_not_a_stop_is_left_to_the_trader(placed_by, kind):
    """HANDED BACK with D37. Another client's sell LIMIT under the strategy's name, for the
    whole position. It is not the strategy's protective order (it never was: it is no stop)
    and the executor never predicted a deferral behind it: the close goes to the trader,
    which defers it while that order works and - asked again on the backoff - places it once
    the order has ended. Predicted behind it, the close would be examined from the trader's
    snapshot, which goes on listing the order after it has ended: it waited for good where
    it is sent today (the differential file of this unit, ``ends where it was placed``).

    The same row as a STOP is foreign for the prediction: that is the order the executor used
    to take for the holding's own stop, behind which no close ever left."""
    row = stop_row(OWNER, placed_by, orderType=kind)
    executor = bare_executor([row])
    intent = dict(strategy=OWNER, conid=CONID)
    predicted_behind_it = (
        'DEFERRED: SELL 140 not placed: all 140 held are reserved by working reductions owned elsewhere '
        f'[{AutoExecutor._names_foreign_row(row, TRADER)}]; that owner must retire them (or cancel them explicitly) '
        f'before this close {_PREDICTED_DEFERRAL_ENDING}')

    assert AutoExecutor._placed_elsewhere(row, TRADER) is True, 'premise: it is not the trader\'s client\'s'
    assert AutoExecutor._is_owned_protective(row, OWNER, CONID, TRADER) is False
    assert AutoExecutor._foreign_for_prediction(row, OWNER, CONID, TRADER) is False
    assert AutoExecutor._covering_foreign_row(OWNER, CONID, HELD, [row], TRADER) is None
    assert AutoExecutor._foreign_cover(OWNER, CONID, HELD, [row], TRADER) is None
    assert AutoExecutor._foreign_reductions_reserve_all(OWNER, CONID, HELD, [row], TRADER) is False
    assert executor._foreign_reservation_covering(OWNER, CONID, HELD, [row]) is None
    assert executor._named_orders_working(intent, predicted_behind_it) is False

    stop = dict(row, orderType='STP')
    assert AutoExecutor._foreign_for_prediction(stop, OWNER, CONID, TRADER) is True
    assert AutoExecutor._covering_foreign_row(OWNER, CONID, HELD, [stop], TRADER) is not None
    assert bare_executor([stop])._named_orders_working(intent, predicted_behind_it) is True
    # ... and under another name every working SELL is foreign, a stop or not, as it always was:
    for name in (ANOTHER, NOBODY):
        assert AutoExecutor._foreign_for_prediction(dict(row, orderRef=name), OWNER, CONID, TRADER) is True
        assert AutoExecutor._foreign_for_prediction(dict(row, orderRef=name), OWNER, CONID, None) is True


# ---------------------------------------------------------------------------
# Rule 2 at a retry: a predicted deferral is examined by who placed the orders
# ---------------------------------------------------------------------------

def deferred_close(rows, named, held=HELD):
    """A close the executor deferred on its own prediction behind ``named``, at a due retry:
    the real ``_deferral_still_holds`` over this pass's position and order snapshot. Returns
    (does the deferral still hold?, what was written to the close's record)."""
    executor = bare_executor(rows)
    written = []
    executor.state = SimpleNamespace(open_position=lambda strategy, conid: dict(quantity=held))
    executor._close_entry_matches = lambda intent, position: True
    executor._position_snapshot = lambda: ({CONID: held}, True)
    executor.intents = SimpleNamespace(update=lambda intent, **fields: written.append(fields))
    reason = (f'DEFERRED: SELL {held:g} not placed: all {held:g} held are reserved by working reductions owned '
              f'elsewhere [{AutoExecutor._names_foreign_row(named, TRADER)}]; that owner must retire them (or '
              f'cancel them explicitly) before this close {_PREDICTED_DEFERRAL_ENDING}')
    intent = dict(intent_id='close-1', strategy=OWNER, conid=CONID, payload=dict(
        deferred_predicted=True, deferred_reason=reason, deferred_at=1.0, deferred_count=1))
    return executor._deferral_still_holds(intent), written


def test_a_predicted_deferral_goes_on_holding_behind_another_clients_stop_under_the_strategys_name():
    """The single covering row. Client 77's stop under the strategy's name for all 140: the
    deferral holds and nothing is re-armed - no count, no clock, no ``deferred_ahead_of``.
    (Read by the name alone at the retry, the close was released "ahead of" its deferral and
    deferred again on every due retry: a count, an audit row and a WARNING each time.)"""
    theirs = stop_row(OWNER, BY_CLIENT_77)

    assert deferred_close([theirs], named=theirs) == (True, [])
    # ... a stop typed into TWS under that name alike:
    typed = stop_row(OWNER, TYPED_INTO_TWS)
    assert deferred_close([typed], named=typed) == (True, [])


def test_a_deferral_whose_order_has_gone_holds_while_another_clients_stop_covers_the_position():
    """The prediction named another strategy's stop; that order has gone, and client 77's
    stop under the strategy's name now covers all 140. The position is still covered by a
    foreign order: the deferral holds, by the prediction made again on this pass's book.
    (With that prediction made by the name alone the close left the deferral here - to be
    predicted behind client 77's order, and counted and said again, a moment later.)"""
    gone = stop_row(ANOTHER, BY_THE_TRADER, orderId=55, permId=9055)
    theirs = stop_row(OWNER, BY_CLIENT_77)

    assert deferred_close([theirs], named=gone) == (True, [])
    # premise: with nothing foreign left in the book, that close leaves its deferral
    assert deferred_close([stop_row(OWNER, BY_THE_TRADER)], named=gone) == (False, [])


def test_a_deferral_holds_while_orders_reserve_the_position_only_together_one_of_them_foreign_by_client_alone():
    """The order the prediction named was cut to 100 of 140; client 77's stop under the
    strategy's name holds the other 40. No single order covers the position and TOGETHER
    they reserve all of it: the trader would defer, so the close is examined as it always
    was, by the order its deferral names - which still works. It is not released.
    (With client 77's order left out of the sum the 40 read as free: the close was released
    ahead of its deferral, its own stop cancelled for the attempt.)"""
    named = stop_row(ANOTHER, BY_THE_TRADER, orderId=55, permId=9055)
    cut = dict(named, totalQuantity=100.0)
    theirs = stop_row(OWNER, BY_CLIENT_77, 40)

    assert deferred_close([cut, theirs], named=named) == (True, [])
    # premise: the same 40 under the strategy's name by the TRADER's client is the strategy's
    # own stop and reserves nothing against its close - that close is released ahead:
    still, written = deferred_close([cut, stop_row(OWNER, BY_THE_TRADER, 40)], named=named)
    assert still is False and [sorted(fields) for fields in written] == [['deferred_ahead_of']]
    # ... and a sell LIMIT of client 77's under the strategy's name is left to the trader:
    still, written = deferred_close([cut, stop_row(OWNER, BY_CLIENT_77, 40, orderType='LMT')], named=named)
    assert still is False and [sorted(fields) for fields in written] == [['deferred_ahead_of']]


# ---------------------------------------------------------------------------
# Rule 3: the words, and the row they name
# ---------------------------------------------------------------------------

def as_the_trader_names_it(row):
    order = Order(orderId=row['orderId'], clientId=row['clientId'], permId=row['permId'], action='SELL',
                  totalQuantity=row['totalQuantity'], orderType='STP', orderRef=row['orderRef'])
    trade = Trade(Stock('AAA', 'SMART', 'USD', conId=CONID), order, OrderStatus(status='Submitted'))
    return TradeExecutioner._names_competing_order(trade, TRADER)


@pytest.mark.parametrize('name, placed_by, named', [
    (ANOTHER, BY_THE_TRADER, f'41 (owner {ANOTHER})'),
    (OWNER, BY_CLIENT_77, f'41 (owner {OWNER}) placed by API client {OTHER_CLIENT}'),
    (NOBODY, BY_CLIENT_77, f'41 (owner operator) placed by API client {OTHER_CLIENT}'),
    (NOBODY, TYPED_INTO_TWS, 'manual order (permId 9041; owner operator)'),
    (OWNER, TYPED_INTO_TWS, f'manual order (permId 9041; owner {OWNER})'),
])
def test_the_predicted_sentence_names_the_order_as_the_trader_does(name, placed_by, named):
    row = stop_row(name, placed_by)
    assert as_the_trader_names_it(row) == named, 'premise: the words of the trader'
    not_ours = '' if placed_by == BY_THE_TRADER else (
        '; MMR never cancels an order it did not place: cancel it where it was placed')

    verdict = AutoExecutor._foreign_reservation_covering(None, OWNER, CONID, HELD, [row], TRADER)

    assert verdict == (
        f'DEFERRED: SELL 140 not placed: all 140 held are reserved by working reductions owned elsewhere '
        f'[{named}]; that owner must retire them (or cancel them explicitly) before this close{not_ours} '
        f'(predicted before cancelling own protection)')


ROWS = st.builds(
    lambda name, placed_by, number, permanent: stop_row(
        name, placed_by, permId=permanent, **({} if placed_by == TYPED_INTO_TWS else dict(orderId=number))),
    st.sampled_from([OWNER, ANOTHER, NOBODY]), st.sampled_from([BY_THE_TRADER, BY_CLIENT_77, TYPED_INTO_TWS]),
    st.integers(1, 60), st.integers(1, 60))


@settings(max_examples=300, deadline=None)
@given(st.lists(ROWS, min_size=1, max_size=5))
def test_every_name_the_trader_or_the_prediction_gives_an_order_is_read_back_to_that_order(rows):
    """Order numbers and permanent ids are drawn from the SAME small range, so a book often
    holds an order whose number is another order's permanent id. Each name is read back to
    its own kind and its own figure: a permId is never taken for an order number."""
    for row in rows:
        for named in (as_the_trader_names_it(row), AutoExecutor._names_foreign_row(row, TRADER)):
            sentence = f'DEFERRED: SELL 140 not placed: ... owned elsewhere [{named}]; that owner must retire them'
            numbers = [int(found) for found in _DEFERRED_ORDER_ID.findall(sentence)]
            permanent = [int(found) for found in _DEFERRED_MANUAL_ORDER.findall(sentence)]
            if row['orderId'] > 0:
                assert (numbers, permanent) == ([row['orderId']], [])
            else:
                assert (numbers, permanent) == ([], [row['permId']])


@settings(max_examples=300, deadline=None)
@given(st.lists(ROWS, min_size=1, max_size=5), st.data())
def test_a_predicted_deferral_waits_for_the_row_it_names_and_for_no_other(rows, data):
    """The prediction is made on a book; then the order it named is gone and every OTHER row
    is still there - among them, often, one whose number is that order's permanent id."""
    intent = dict(strategy=OWNER, conid=CONID)
    executor = bare_executor(rows)
    verdict = executor._foreign_reservation_covering(OWNER, CONID, HELD, rows)
    if verdict is None:
        return
    largest, named_row = AutoExecutor._covering_foreign_row(OWNER, CONID, HELD, rows, TRADER)
    assert executor._named_orders_working(intent, verdict) is True

    def same_order(row):
        return (row['orderId'], row['clientId']) == (named_row['orderId'], named_row['clientId']) and (
            row['orderId'] > 0 or row['permId'] == named_row['permId'])

    def named_alike(row):       # a row the sentence cannot tell from the one it names
        return row['orderId'] == named_row['orderId'] if named_row['orderId'] > 0 else (
            row['orderId'] <= 0 and row['permId'] == named_row['permId'])

    left = [row for row in rows if not same_order(row)]
    still_named = any(named_alike(row) and (row['orderRef'] != OWNER or AutoExecutor._placed_elsewhere(row, TRADER))
                      for row in left)
    assert bare_executor(left)._named_orders_working(intent, verdict) is still_named


def test_a_permanent_id_is_not_taken_for_an_order_number_nor_a_number_for_a_permanent_id():
    intent = dict(strategy=OWNER, conid=CONID)
    typed = stop_row(NOBODY, TYPED_INTO_TWS, permId=9001)
    numbered_alike = stop_row(ANOTHER, BY_THE_TRADER, orderId=9001, permId=5)
    verdict = AutoExecutor._foreign_reservation_covering(None, OWNER, CONID, HELD, [typed], TRADER)
    assert 'manual order (permId 9001; owner operator)' in verdict

    assert bare_executor([typed])._named_orders_working(intent, verdict) is True
    assert bare_executor([numbered_alike])._named_orders_working(intent, verdict) is False
    assert bare_executor([])._named_orders_working(intent, verdict) is False

    by_number = AutoExecutor._foreign_reservation_covering(None, OWNER, CONID, HELD, [numbered_alike], TRADER)
    typed_alike = stop_row(NOBODY, TYPED_INTO_TWS, permId=9001)
    assert bare_executor([numbered_alike])._named_orders_working(intent, by_number) is True
    assert bare_executor([typed_alike])._named_orders_working(intent, by_number) is False


def test_a_predicted_deferral_behind_another_clients_order_under_the_strategys_name_waits_for_it():
    """Rule 2 where a deferral is examined: the row is under the strategy's own name, and is
    foreign because client 77 placed it."""
    intent = dict(strategy=OWNER, conid=CONID)
    theirs = stop_row(OWNER, BY_CLIENT_77)
    verdict = AutoExecutor._foreign_reservation_covering(None, OWNER, CONID, HELD, [theirs], TRADER)

    assert bare_executor([theirs])._named_orders_working(intent, verdict) is True
    assert bare_executor([stop_row(OWNER, BY_THE_TRADER)])._named_orders_working(intent, verdict) is False
    assert bare_executor([theirs], client_id=None)._named_orders_working(intent, verdict) is False   # rule 4


def test_a_verdict_of_the_trader_is_examined_as_it_always_was():
    """NOT BUILT, and why. The trader's snapshot goes on listing an order its client did not
    place after that order has ended (tests/test_executor_keeps_a_stop_cut_around_an_order_not_ours.py,
    on the real ``Trader.execution_snapshot``: "nothing retires it there"); only the trader,
    asked again, reads every client's open orders. A close the TRADER deferred behind a manual
    order is asked for again on its backoff today, and the trader places it once the order
    has ended. Waited on by the permanent id its verdict names, it would wait on a row that
    can outlive its order - for good. So a verdict of the trader (it does not end with the
    words a prediction ends with) is read by the numbers it names among the rows under
    another owner's name, exactly as before."""
    intent = dict(strategy=OWNER, conid=CONID)
    typed, theirs = stop_row(NOBODY, TYPED_INTO_TWS, permId=9001), stop_row(OWNER, BY_CLIENT_77)
    verdict = ('DEFERRED: SELL 140 not placed: all 140 held are reserved by working reductions owned elsewhere '
               f'[{as_the_trader_names_it(typed)}, {as_the_trader_names_it(theirs)}]; that owner must retire '
               'them (or cancel them explicitly) before this close; MMR never cancels an order it did not '
               'place: cancel it where it was placed')
    assert not verdict.endswith(_PREDICTED_DEFERRAL_ENDING)

    assert bare_executor([typed, theirs])._named_orders_working(intent, verdict) is False
    # ... and a numbered order under another name is waited on, as it always was:
    other = stop_row(ANOTHER, BY_CLIENT_77)
    assert bare_executor([other])._named_orders_working(
        intent, verdict.replace(as_the_trader_names_it(theirs), as_the_trader_names_it(other))) is True


# ---------------------------------------------------------------------------
# Through the real executor: what is adopted, what is asked for
# ---------------------------------------------------------------------------

def test_another_clients_stop_under_the_strategys_name_is_not_the_holdings_stop():
    """140 held; the strategy's own stop has ended; client 77 has a stop for 40 under the
    strategy's name. Stop repair asks the trader for the holding's stop (the trader cuts it
    to the 100 that are free, and that stop is kept: rule 5); client 77's order is not
    adopted, not recorded as the holding's stop and never asked to be cancelled.

    Read by the name alone, client 77's order WAS the holding's stop: it was adopted, no stop
    of the strategy's own was asked for, and its cancel was asked for on every pass."""
    with executor_under('8') as (harness, _heard):
        trader_cuts_stops_around_orders_not_ours(harness)
        open_holding(harness)
        broker = harness.broker
        own_stop, = broker.working_stops(OWNER, CONID)
        broker.broker_cancels(own_stop['orderId'])
        theirs = broker.stop_placed_elsewhere(OWNER, CONID, 40, 90.0)
        broker.orders[theirs]['clientId'] = OTHER_CLIENT
        asked = len(broker.protective_calls)

        for _second in range(5):
            harness.advance(1)
            harness.manage()

        assert len(broker.protective_calls) == asked + 1, 'no stop of its own was asked for the holding'
        placed, = [row for row in broker.working_stops(OWNER, CONID) if row['clientId'] == TRADER]
        assert broker.remainder(placed) == 100.0
        assert harness.holding(OWNER, CONID)['protective_order_id'] == placed['orderId']
        assert theirs not in broker.cancel_calls
        adopted = [intent for intent in harness.intents(strategy=OWNER, conid=CONID, kind='PROTECTIVE')
                   if theirs in (intent['payload'].get('order_ids') or [])]
        assert adopted == [], 'another client\'s order was adopted as the holding\'s protection'
        assert broker.orders[theirs]['status'] == 'Submitted'


def adopted_by_stop_adoption(rows, tracked, client_id=TRADER):
    """The real ``_adopt_observed_protectives`` for one holding of OWNER's whose recorded
    stop is order ``tracked``, over a snapshot of ``rows``: the order numbers it adopts as
    the holding's protective intents."""
    executor = bare_executor(rows, client_id=client_id)
    adopted = []
    holding = dict(quantity=HELD, ownership_epoch='epoch', ownership_started_at=1.0)
    executor.state = SimpleNamespace(all_open=lambda: [(OWNER, CONID, HELD, '2026-03-03T15:00:00+00:00', tracked)],
                                     open_position=lambda strategy, conid: holding)
    executor.intents = SimpleNamespace(
        all=lambda **filters: [],
        adopt_protective=lambda owner, conid, row, entry, **fields: adopted.append(row['orderId']) or dict(
            intent_id=f"adopt-{row['orderId']}", strategy=owner, conid=conid, kind='PROTECTIVE', payload={}))
    executor._adopt_observed_protectives(OWNER, CONID)
    return adopted


TRACKED = 41
CANDIDATES = {
    # the three lists stop adoption gathers its candidates from, one row that only that list finds
    'a-working-stop': dict(orderId=58),
    'the-recorded-stops-number': dict(orderId=TRACKED, orderType='LMT'),
    'an-ended-stop': dict(orderId=58, status='Cancelled', brokerStatus='Cancelled'),
}


@pytest.mark.parametrize('found_by', list(CANDIDATES))
def test_stop_adoption_takes_no_order_another_client_placed_from_any_of_its_three_lists(found_by):
    """``_adopt_observed_protectives`` gathers candidates three ways: the working stops under
    the strategy's name, any SELL under that name that carries the NUMBER of the holding's
    recorded stop (order numbers are per client: client 77's order 41 is not the trader's
    order 41), and the stops under that name that have ENDED. From none of them is another
    client's order adopted as the holding's protection - ended, it was filed as the
    strategy's own cancelled or filled stop."""
    fields = CANDIDATES[found_by]

    assert adopted_by_stop_adoption([stop_row(OWNER, BY_CLIENT_77, **fields)], TRACKED) == []
    # premise: the same row placed by the trader's client is adopted, and so is client 77's
    # when the snapshot states no client id (rule 4: read by the name, as before)
    assert adopted_by_stop_adoption([stop_row(OWNER, BY_THE_TRADER, **fields)], TRACKED) == [fields['orderId']]
    assert adopted_by_stop_adoption([stop_row(OWNER, BY_CLIENT_77, **fields)], TRACKED,
                                    client_id=None) == [fields['orderId']]


def test_another_clients_ended_stop_under_the_strategys_name_is_not_filed_as_the_strategys():
    """Through the real executor over the model broker: 140 held with the strategy's own
    stop working; client 77's stop for 40 under the strategy's name is cancelled where it
    was placed. It is not adopted. (By the name alone it became a CANCELLED protective
    intent of the strategy's - and a filled one would have been attributed the same way.)"""
    with executor_under('8') as (harness, _heard):
        trader_cuts_stops_around_orders_not_ours(harness)
        open_holding(harness)
        broker = harness.broker
        theirs = broker.stop_placed_elsewhere(OWNER, CONID, 40, 90.0)
        broker.orders[theirs]['clientId'] = OTHER_CLIENT
        broker.broker_cancels(theirs)

        for _second in range(4):
            harness.advance(1)
            harness.manage()

        assert broker.orders[theirs]['status'] == 'Cancelled', 'premise'
        adopted = [(intent['status'], intent['payload'].get('order_ids'))
                   for intent in harness.intents(strategy=OWNER, conid=CONID, kind='PROTECTIVE')
                   if theirs in (intent['payload'].get('order_ids') or [])]
        assert adopted == []


def test_an_attestation_binds_only_a_stop_the_traders_client_placed():
    """G3: ``strategies adopt --attest`` ties the holding's recorded stop to the attested
    ownership only when that order is seen as the strategy's own working stop."""
    def bound(row):
        executor = bare_executor([row])
        executor._records = lambda rows: rows
        looked = []
        executor.intents = SimpleNamespace(all=lambda **filters: looked.append(filters) or [])
        executor._adopt_attested_protectives(OWNER, CONID, row['orderId'], dict(
            ownership_epoch='epoch', ownership_started_at=1.0), 'attested')
        return bool(looked)     # it went on to the holding's protective intents

    assert bound(stop_row(OWNER, BY_THE_TRADER)) is True
    assert bound(stop_row(OWNER, BY_CLIENT_77)) is False
