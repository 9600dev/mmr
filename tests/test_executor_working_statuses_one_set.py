"""Every reader of the executor's working statuses reads ONE set (fix unit D56).

Owner decision 74 (2026-12-13; BUG-151, BUG-152): "Complete both executor lists from one
shared classifier (recommended); delete the reconciler's unused list".

The executor asked "is this order row working?" from two hand-written lists of five
statuses - a module constant and a literal inside ``AutoExecutor._protective_rows``. Both are
now ``trader/trading/order_status.ACTIVE``: ib_async's active statuses, which include the
warning marker ib_async puts on a LIVE order (``ValidationError``) and ``ApiUpdate``.

``tests/test_order_status_tables.py`` holds the set itself to the installed ib_async and
pins the two readers the defect was reported at (the deferral prediction and the strategy's
own protective rows). This file drives every OTHER place the executor asks the question, with
each of the twelve statuses ib_async defines, and requires one answer of all of them:

  rule 2  working for each of ib_async's seven active statuses - the re-check of a deferral,
          foreign orders that reserve the holding together, what shows that an order with no
          API order id was placed elsewhere, the orders that keep a cut stop short,
          ``strategies adopt --attest`` and the observation of a restored holding's stop;
  rule 3  ``Disconnected`` is to each of them what it was: not working;
  rule 1  the set is the one module's, and is no second copy anywhere in the executor.

``tests/test_exits_beside_an_order_row_carrying_the_warning_marker.py`` is the differential
of exits: the same books through the real stack, on the tree before the unit and with it.
"""
import logging
from types import SimpleNamespace

import pytest
from ib_async import OrderStatus

from trader.strategy import auto_executor
from trader.strategy.auto_executor import AutoExecutionError, AutoExecutor
from trader.trading import order_status

ACTIVE = sorted(OrderStatus.ActiveStates)
DONE = sorted(OrderStatus.DoneStates)
UNCERTAIN = sorted(OrderStatus.UncertainStates)
EVERY_STATUS = ACTIVE + DONE + UNCERTAIN
# What every reader must take for working: read from the installed library, not from the
# module under test, so that a status added to that module (Disconnected, say) fails here.
WORKING = OrderStatus.ActiveStates
OWNER, CONID, TRADER_CLIENT, OTHER_CLIENT = 'orb_x', 100, 7, 77
FIELDS = ('status', 'brokerStatus')


def _row(status, *, field='status', owner='orb_other', order_type='LMT', quantity=100.0, order_id=41,
         client_id=TRADER_CLIENT, perm_id=7041):
    row = {'orderId': order_id, 'clientId': client_id, 'permId': perm_id, 'conId': CONID, 'action': 'SELL',
           'orderType': order_type, 'orderRef': owner, 'totalQuantity': quantity, 'filled': 0.0,
           'status': '', 'brokerStatus': ''}
    row[field] = status
    return row


def _executor_reading(rows):
    """Just enough of an executor for the readers that take ``self``: the snapshot of this
    pass, and the real static helpers."""
    return SimpleNamespace(
        _execution_snapshot=lambda: {'complete': True, 'orders': rows, 'client_id': TRADER_CLIENT},
        _records=AutoExecutor._records, _is_owned_protective=AutoExecutor._is_owned_protective,
        _foreign_for_prediction=AutoExecutor._foreign_for_prediction, _snapshot_cache=None,
        intents=SimpleNamespace(all=lambda **_kwargs: []))


def test_the_statuses_under_test_are_all_twelve():
    assert len(EVERY_STATUS) == len(set(EVERY_STATUS)) == 12
    assert set(ACTIVE) == order_status.ACTIVE and UNCERTAIN == ['Disconnected']


@pytest.mark.parametrize('field', FIELDS)
@pytest.mark.parametrize('status', EVERY_STATUS)
class TestEveryReaderGivesOneAnswer:
    def test_the_re_check_of_a_deferral_waits_for_a_named_order_exactly_while_it_works(self, status, field):
        intent = {'strategy': OWNER, 'conid': CONID}
        reason = ('DEFERRED: SELL 100 not placed: all 100 held are reserved by working reductions owned elsewhere '
                  '[41 (owner orb_other)]; that owner must retire them')
        still = AutoExecutor._named_orders_working(_executor_reading([_row(status, field=field)]), intent, reason)
        assert still is (status in WORKING)

    def test_foreign_orders_reserve_the_holding_together_exactly_while_they_work(self, status, field):
        rows = [_row(status, field=field, quantity=60.0), _row(status, field=field, quantity=40.0, order_id=42)]
        assert AutoExecutor._foreign_reductions_reserve_all(OWNER, CONID, 100.0, rows) is (status in WORKING)

    def test_an_order_with_no_api_order_id_shows_it_was_placed_elsewhere_exactly_while_it_works(self, status, field):
        typed = _row(status, field=field, order_id=0, client_id=0)
        assert AutoExecutor._placed_elsewhere(typed, TRADER_CLIENT) is (status in WORKING)

    def test_another_clients_order_keeps_a_cut_stop_short_exactly_while_it_works(self, status, field):
        theirs = _row(status, field=field, client_id=OTHER_CLIENT)
        held = AutoExecutor._orders_not_ours([theirs], CONID, TRADER_CLIENT)
        assert bool(held) is (status in WORKING)

    def test_adopt_attest_binds_the_tracked_stop_exactly_while_it_works(self, status, field, caplog):
        stop = _row(status, field=field, owner=OWNER, order_type='STP', quantity=40.0)
        with caplog.at_level(logging.WARNING):
            AutoExecutor._adopt_attested_protectives(
                _executor_reading([stop]), OWNER, CONID, 41,
                dict(ownership_epoch='epoch-1', ownership_started_at='2026-12-01T00:00:00+00:00'), 'attested')
        refused = any('is not observed as a working' in record.getMessage() for record in caplog.records)
        assert refused is (status not in WORKING)


@pytest.mark.parametrize('status', EVERY_STATUS)
def test_a_restored_holdings_recorded_stop_is_observed_working_ended_or_neither(status):
    stop = _row(status, owner=OWNER, order_type='STP', quantity=40.0)
    stop['brokerStatus'] = status
    observe = lambda: AutoExecutor._observe_recorded_stop(_executor_reading([stop]), OWNER, CONID, 41)
    if status in UNCERTAIN:
        with pytest.raises(AutoExecutionError, match='neither working nor ended'):
            observe()
    else:
        assert observe()['working'] is (status in WORKING)


@pytest.mark.parametrize('status', EVERY_STATUS)
def test_the_strategys_own_stop_is_its_protection_by_the_same_set(status):
    # The second of the two lists: the literal that stood inside _protective_rows.
    stop = _row(status, owner=OWNER, order_type='STP', quantity=40.0)
    listed = AutoExecutor._protective_rows([stop], OWNER, CONID, TRADER_CLIENT)
    assert (listed == [stop]) is (status in WORKING)


def test_the_executor_has_one_name_for_the_set_and_it_is_the_modules():
    assert auto_executor._WORKING_STATUSES is order_status.ACTIVE
    assert order_status.ACTIVE == OrderStatus.ActiveStates
    assert 'Disconnected' not in order_status.ACTIVE
