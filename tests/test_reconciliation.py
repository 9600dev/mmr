"""Tests for the broker-truth reconciliation core (pure function)."""
import datetime as dt
import types

from trader.trading.reconciliation import reconcile


def _prop(pid, status, symbol='AAPL', action='BUY', order_ids=None, age_days=0):
    return types.SimpleNamespace(
        id=pid, status=status, symbol=symbol, action=action,
        quantity=10.0, order_ids=order_ids or [],
        updated_at=dt.datetime(2026, 1, 10) - dt.timedelta(days=age_days),
    )


_NOW = dt.datetime(2026, 1, 10)


def _kinds(report):
    return {f.kind for f in report.findings}


class TestExecutedProposals:
    def test_executed_and_filled_is_clean(self):
        r = reconcile(
            [_prop(1, 'EXECUTED', order_ids=[100])],
            open_orders=[], executions=[{'order_id': 100, 'symbol': 'AAPL', 'side': 'BOT'}],
            positions=[], now=_NOW)
        assert r.findings == []

    def test_executed_but_still_working_flags(self):
        r = reconcile(
            [_prop(1, 'EXECUTED', order_ids=[100])],
            open_orders=[{'order_id': 100, 'symbol': 'AAPL', 'action': 'BUY',
                          'orderType': 'MKT', 'status': 'Submitted', 'conId': 1}],
            executions=[], positions=[], now=_NOW)
        assert 'executed_still_working' in _kinds(r)

    def test_executed_no_broker_record_flags(self):
        r = reconcile(
            [_prop(1, 'EXECUTED', order_ids=[100])],
            open_orders=[], executions=[], positions=[], now=_NOW)
        assert 'executed_no_broker_record' in _kinds(r)

    def test_old_executed_proposal_is_skipped(self):
        # Too old to verify against same-session executions — must not false-flag.
        r = reconcile(
            [_prop(1, 'EXECUTED', order_ids=[100], age_days=30)],
            open_orders=[], executions=[], positions=[], now=_NOW)
        assert r.findings == []
        assert r.checked_proposals == 0


class TestApprovedProposals:
    def test_approved_with_working_order_is_critical(self):
        r = reconcile(
            [_prop(1, 'APPROVED')],
            open_orders=[{'order_id': 100, 'symbol': 'AAPL', 'action': 'BUY',
                          'orderType': 'MKT', 'status': 'Submitted', 'conId': 1}],
            executions=[], positions=[], now=_NOW)
        f = next(f for f in r.findings if f.proposal_id == 1)
        assert f.kind == 'approved_order_working' and f.severity == 'critical'

    def test_approved_with_matching_fill_is_critical(self):
        r = reconcile(
            [_prop(1, 'APPROVED')],
            open_orders=[], executions=[{'order_id': 9, 'symbol': 'AAPL', 'side': 'BOT'}],
            positions=[], now=_NOW)
        assert 'approved_likely_filled' in _kinds(r)

    def test_approved_no_record_is_warning(self):
        r = reconcile(
            [_prop(1, 'APPROVED')],
            open_orders=[], executions=[], positions=[], now=_NOW)
        assert 'approved_no_broker_record' in _kinds(r)


class TestPositionProtection:
    def test_unprotected_long_flags(self):
        r = reconcile(
            [], open_orders=[], executions=[],
            positions=[{'conId': 1, 'symbol': 'AAPL', 'position': 100}], now=_NOW)
        assert 'unprotected_position' in _kinds(r)

    def test_protected_long_is_clean(self):
        r = reconcile(
            [], open_orders=[{'order_id': 5, 'symbol': 'AAPL', 'action': 'SELL',
                              'orderType': 'STP', 'status': 'Submitted', 'conId': 1}],
            executions=[],
            positions=[{'conId': 1, 'symbol': 'AAPL', 'position': 100}], now=_NOW)
        assert 'unprotected_position' not in _kinds(r)

    def test_short_needs_buy_protective(self):
        # A short protected only by a same-side SELL stop is still unprotected.
        r = reconcile(
            [], open_orders=[{'order_id': 5, 'symbol': 'AAPL', 'action': 'SELL',
                              'orderType': 'STP', 'status': 'Submitted', 'conId': 1}],
            executions=[],
            positions=[{'conId': 1, 'symbol': 'AAPL', 'position': -100}], now=_NOW)
        assert 'unprotected_position' in _kinds(r)

    def test_flat_position_ignored(self):
        r = reconcile(
            [], open_orders=[], executions=[],
            positions=[{'conId': 1, 'symbol': 'AAPL', 'position': 0}], now=_NOW)
        assert r.checked_positions == 0

    # BUG-138: whose order it is. The table is the whole rule of the `account` keyword.
    @staticmethod
    def _beside_a_stop(stated, account, **keyword):
        stop = {'order_id': 5, 'symbol': 'AAPL', 'action': 'SELL', 'orderType': 'STP',
                'status': 'Submitted', 'conId': 1}
        if stated is not ...:
            stop['account'] = stated
        if account is not ...:
            keyword['account'] = account
        r = reconcile([], open_orders=[stop], executions=[],
                      positions=[{'conId': 1, 'symbol': 'AAPL', 'position': 100}], now=_NOW, **keyword)
        return sorted(_kinds(r))

    def test_a_stop_that_states_another_account_is_not_protection(self):
        assert self._beside_a_stop('U_MASTER', 'DU_PINNED') == ['unprotected_position']
        assert self._beside_a_stop('U_MASTER', 'DU_PINNED', unprotected_by_design={'AAPL'}) == [
            'unprotected_by_design']

    def test_a_stop_of_the_same_account_or_one_that_states_none_is_protection(self):
        assert self._beside_a_stop('DU_PINNED', 'DU_PINNED') == []
        for states_none in (..., '', None):                       # the key absent, empty, None
            assert self._beside_a_stop(states_none, 'DU_PINNED') == []

    def test_a_call_that_names_no_account_judges_every_order_as_before(self):
        for stated in (..., '', 'U_MASTER', 'DU_PINNED'):
            assert self._beside_a_stop(stated, ...) == []         # the keyword not given
            assert self._beside_a_stop(stated, None) == []

    def test_proposals_are_matched_to_orders_whatever_account_they_state(self):
        """Only protection is scoped: another account's working BUY still holds an
        APPROVED proposal at `approved_order_working` (critical), with the account given."""
        r = reconcile([_prop(1, 'APPROVED')],
                      open_orders=[{'order_id': 9, 'symbol': 'AAPL', 'action': 'BUY', 'orderType': 'LMT',
                                    'status': 'Submitted', 'conId': 1, 'account': 'U_MASTER'}],
                      executions=[], positions=[], now=_NOW, account='DU_PINNED')
        assert _kinds(r) == {'approved_order_working'}
        assert r.ib_open_orders == 1                              # and it is still counted as read


def test_report_diverged_flag_and_dict():
    r = reconcile([_prop(1, 'APPROVED')], [], [], [], now=_NOW)
    assert r.diverged is True
    d = r.to_dict()
    assert d['diverged'] is True and len(d['findings']) == 1
