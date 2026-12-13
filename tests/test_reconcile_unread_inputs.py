"""A reconcile report over inputs that were not all read (BUG-47, BUG-94).

``reconciliation.reconcile`` is built from six inputs: IB's open orders, IB's
executions, the positions, the proposal store, the position groups (whose
``sleeve_`` members hold without a stop by design) and the order journal's
outcome for an order IB no longer lists. Until 2026-12-14 the wrapper turned a
read that FAILED into an empty input, and the pure function then said what an
empty input says: "no matching IB order/fill found - safe to re-evaluate" of a
proposal whose order was working, "no divergence" of a book it had not looked
at.

The wrapper now names what it could not read (``unreadable``: input -> why)
and this file holds the pure function to four statements, over EVERY one of
the 64 subsets of unread inputs and every proposal and position shape the
reconcile tests use (tests/test_reconciliation.py, test_reconcile_known_outcomes.py,
test_reconcile_stale_and_sleeve.py), plus the shapes in which two inputs speak
about one proposal - where a conclusion from absence is easiest to keep by
accident:

  1. the report is ``incomplete`` exactly when an input was not read, names
     each such input once with its reason, and is then ``diverged``;
  2. NOTHING IT SAYS IS FALSE OF THE BOOK A COMPLETE READ SHOWS. Each world
     here is the truth; the report is built from that truth with the unread
     inputs handed over empty, as the wrapper hands them. A finding whose
     evidence is the absence of a row in an input that was not read is a
     statement that is false in the world where the row exists - and every
     such world is in the table;
  3. no finding that rests on rows that were read is lost;
  4. with nothing unread the report is, to the letter, the one made before the
     keyword existed (the texts are written out below).

The wrapper's half - each of its six reads failing, through the real
``Trader.reconcile_with_broker`` - and what ``mmr reconcile`` prints are in
tests/test_reconcile_failed_reads.py.
"""
import datetime as dt
import itertools
from types import SimpleNamespace

import pytest

from trader.trading.reconciliation import INPUTS, ReconciliationReport, reconcile

NOW = dt.datetime(2026, 1, 10)
TERMINAL = {'filled', 'partially_filled', 'cancelled_unfilled', 'rejected'}
PROTECTIVE = {'STP', 'STP LMT', 'TRAIL', 'TRAIL LIMIT', 'LMT'}


AWARE = dt.datetime(2026, 1, 10, tzinfo=dt.timezone.utc)      # cannot be subtracted from the naive NOW


def proposal(pid, status, symbol='AAPL', action='BUY', order_ids=(), age_days=0, **stamped):
    updated_at = stamped['updated_at'] if 'updated_at' in stamped else NOW - dt.timedelta(days=age_days)
    return SimpleNamespace(id=pid, status=status, symbol=symbol, action=action, quantity=10.0,
                           order_ids=list(order_ids), updated_at=updated_at)


def order(order_id, symbol='AAPL', action='BUY', order_type='MKT', con_id=1):
    return {'order_id': order_id, 'symbol': symbol, 'action': action, 'orderType': order_type,
            'status': 'Submitted', 'conId': con_id}


def fill(order_id, symbol='AAPL', side='BOT'):
    return {'order_id': order_id, 'symbol': symbol, 'side': side}


def held(symbol, quantity, con_id=1):
    return {'conId': con_id, 'symbol': symbol, 'position': quantity}


def world(proposals=(), open_orders=(), executions=(), positions=(), sleeve=(), outcomes=None):
    return {'proposals': list(proposals), 'open_orders': list(open_orders), 'executions': list(executions),
            'positions': list(positions), 'position_groups': set(sleeve), 'order_journal': dict(outcomes or {})}


# What the broker and the stores really hold. A world is the truth; which of
# its six parts a report was allowed to read is the other axis of the table.
WORLDS = {
    # ---- tests/test_reconciliation.py
    'executed, filled': world([proposal(1, 'EXECUTED', order_ids=[100])], executions=[fill(100)]),
    'executed, still working': world([proposal(1, 'EXECUTED', order_ids=[100])], open_orders=[order(100)]),
    'executed, nothing at the broker': world([proposal(1, 'EXECUTED', order_ids=[100])]),
    'executed a month ago': world([proposal(1, 'EXECUTED', order_ids=[100], age_days=30)]),
    'approved, order working': world([proposal(1, 'APPROVED')], open_orders=[order(100)]),
    'approved, a matching fill': world([proposal(1, 'APPROVED')], executions=[fill(9)]),
    'approved, nothing at the broker': world([proposal(1, 'APPROVED')]),
    'long without a stop': world(positions=[held('AAPL', 100)]),
    'long with a stop': world(open_orders=[order(5, action='SELL', order_type='STP')],
                              positions=[held('AAPL', 100)]),
    'short beside a sell stop': world(open_orders=[order(5, action='SELL', order_type='STP')],
                                      positions=[held('AAPL', -100)]),
    'flat': world(positions=[held('AAPL', 0), {'conId': 3, 'symbol': 'NOSIZE'}]),      # ... and a row with no size
    # ---- tests/test_reconcile_known_outcomes.py
    # (two proposals in that file; here one for each outcome that settles a finding)
    'executed, the journal knows': world([proposal(154, 'EXECUTED', 'F', order_ids=[1062]),
                                          proposal(155, 'EXECUTED', 'F', order_ids=[1067]),
                                          proposal(156, 'EXECUTED', 'F', order_ids=[1070]),
                                          proposal(157, 'EXECUTED', 'F', order_ids=[1071])],
                                         outcomes={154: 'cancelled_unfilled', 155: 'filled', 156: 'rejected',
                                                   157: 'partially_filled'}),
    'executed, the journal only knows it was sent': world([proposal(154, 'EXECUTED', 'F', order_ids=[1062])],
                                                          outcomes={154: 'unknown'}),
    # ---- tests/test_reconcile_stale_and_sleeve.py
    'approved a hundred days ago': world([proposal(74, 'APPROVED', 'QBTS', age_days=100)]),
    'a sleeve member and another, neither with a stop': world(
        positions=[held('KR', 14.0, 1), held('F', 1.0, 2)], sleeve={'KR'}),
    # ---- two inputs speak about one proposal, or one position
    # A bracket: the entry filled, its stop is working. Complete: confirmed filled, no finding.
    'executed bracket, entry filled, stop working': world(
        [proposal(1, 'EXECUTED', order_ids=[100, 101])],
        open_orders=[order(101, action='SELL', order_type='STP')], executions=[fill(100)],
        positions=[held('AAPL', 10)]),
    # Partly filled and still working: the journal's outcome is terminal, the order is not gone.
    'executed, working, the journal says partially filled': world(
        [proposal(1, 'EXECUTED', order_ids=[100])], open_orders=[order(100)],
        outcomes={1: 'partially_filled'}),
    'executed, filled at IB and in the journal': world(
        [proposal(1, 'EXECUTED', order_ids=[100])], executions=[fill(100)], outcomes={1: 'filled'}),
    'approved, an order working and a fill': world(
        [proposal(1, 'APPROVED')], open_orders=[order(100)], executions=[fill(9)]),
    'executed without order ids': world([proposal(1, 'EXECUTED')]),
    # An age that is not known, or cannot be computed, is not "old": the proposal is checked.
    'executed, age unknown': world([proposal(1, 'EXECUTED', order_ids=[100], updated_at=None),
                                    proposal(2, 'EXECUTED', order_ids=[200], updated_at=AWARE)]),
    # What IB calls the side of a sale: SLD in an execution, SELL on an order.
    'approved sale, a matching fill': world([proposal(1, 'APPROVED', action='SELL')],
                                            executions=[fill(9, side='SLD')]),
    # ---- a book: every kind of finding at once
    # (the rows that are passed over come FIRST: a proposal that is neither
    # executed nor approved, one executed a month ago, a flat position)
    'a book': world(
        [proposal(8, 'PENDING', 'PPP'), proposal(9, 'EXECUTED', 'OLD', order_ids=[90], age_days=30),
         proposal(1, 'EXECUTED', 'AAA', order_ids=[10]),                    # the journal knows: filled
         proposal(2, 'EXECUTED', 'BBB', order_ids=[20]),                    # still working
         proposal(3, 'EXECUTED', 'CCC', order_ids=[30]),                    # nothing anywhere
         proposal(4, 'EXECUTED', 'DDD', order_ids=[40, 41]),                # confirmed filled; its stop works
         proposal(5, 'APPROVED', 'EEE', 'SELL'),                            # its order is working
         proposal(6, 'APPROVED', 'FFF'),                                    # a matching fill
         proposal(7, 'APPROVED', 'GGG')],                                   # nothing anywhere
        open_orders=[order(20, 'BBB', con_id=2), order(41, 'DDD', 'SELL', 'STP', con_id=4),
                     order(50, 'EEE', 'SELL', 'LMT', con_id=5)],
        executions=[fill(40, 'DDD'), fill(60, 'FFF')],
        positions=[held('ZZZ', 0, 7), held('DDD', 10, 4), held('HHH', -25, 8), held('KR', 14, 9)],
        sleeve={'KR'}, outcomes={1: 'filled', 3: 'working'}),
}

SUBSETS = [frozenset(subset) for size in range(len(INPUTS) + 1)
           for subset in itertools.combinations(INPUTS, size)]
EMPTY = {'proposals': [], 'open_orders': [], 'executions': [], 'positions': [],
         'position_groups': set(), 'order_journal': {}}


def why(name):
    return f'{name} read failed: timed out'


def read(truth, unread=frozenset(), **keyword):
    """The report over ``truth`` when ``unread`` could not be read: those
    inputs are handed over empty and named, as the wrapper does it."""
    seen = {name: (EMPTY[name] if name in unread else value) for name, value in truth.items()}
    if unread or keyword:
        keyword.setdefault('unreadable', {name: why(name) for name in unread})
    return reconcile(seen['proposals'], seen['open_orders'], seen['executions'], seen['positions'], now=NOW,
                     unprotected_by_design=seen['position_groups'], known_outcomes=seen['order_journal'],
                     **keyword)


def _ids(subset):
    return '+'.join(name for name in INPUTS if name in subset) or 'everything read'


# --------------------------------------------------------------------------- what is true of a world

def _side(text):
    return {'BOT': 'BUY', 'SLD': 'SELL'}.get(text.upper(), text.upper())


def _facts(truth, finding):
    """What the world really holds for the proposal or the position a finding is about."""
    by_id = {p.id: p for p in truth['proposals']}
    p = by_id.get(finding.proposal_id)
    facts = {}
    if p is not None:
        open_ids = {o['order_id'] for o in truth['open_orders']}
        filled_ids = {e['order_id'] for e in truth['executions']}
        facts['working'] = [oid for oid in p.order_ids if oid in open_ids]
        facts['filled'] = [oid for oid in p.order_ids if oid in filled_ids]
        facts['outcome'] = truth['order_journal'].get(p.id)
        facts['order like it'] = any((o['symbol'], _side(o['action'])) == (p.symbol, p.action)
                                     for o in truth['open_orders'])
        facts['fill like it'] = any((e['symbol'], _side(e['side'])) == (p.symbol, p.action)
                                    for e in truth['executions'])
    else:
        position, = [row for row in truth['positions'] if row['symbol'] == finding.symbol] or [None]
        if position is not None:
            exit_side = 'SELL' if position['position'] > 0 else 'BUY'
            facts['held'] = position['position'] != 0
            facts['protected'] = any(o['conId'] == position['conId'] and _side(o['action']) == exit_side
                                     and o['orderType'] in PROTECTIVE for o in truth['open_orders'])
            facts['sleeve'] = finding.symbol in truth['position_groups']
    return facts


def true_of(truth, finding) -> bool:
    """Is what this finding says true of the book a complete read shows?

    Judged by KIND, and by the two clauses a detail can carry about what IB
    does NOT hold - which are true only where IB really does not hold it."""
    facts, kind, detail = _facts(truth, finding), finding.kind, finding.detail
    if kind == 'executed_still_working':
        return bool(facts['working']) and ('(not filled)' not in detail or not facts['filled'])
    if kind == 'executed_outcome_known':
        return (facts['outcome'] in TERMINAL and detail.endswith(f'the outcome: {facts["outcome"]}')
                and ('no longer reports' not in detail or not (facts['working'] or facts['filled'])))
    if kind == 'executed_no_broker_record':
        return not facts['working'] and not facts['filled'] and facts['outcome'] not in TERMINAL
    if kind == 'approved_order_working':
        return facts['order like it']
    if kind == 'approved_likely_filled':
        return facts['fill like it']
    if kind == 'approved_no_broker_record':
        return not facts['order like it'] and not facts['fill like it']
    if kind == 'unprotected_position':
        return facts['held'] and not facts['protected']
    if kind == 'unprotected_by_design':
        return facts['held'] and not facts['protected'] and facts['sleeve'] and finding.severity == 'info'
    raise AssertionError(f'a finding of a kind this table does not know: {kind}')


# A finding that says "not verified" claims nothing about the broker. It may be
# made only when one of the inputs it would have needed was not read ...
UNVERIFIED = {
    'approved_unverified': {'open_orders', 'executions'},
    'executed_unverified': {'open_orders', 'executions', 'order_journal'},
    'protection_unverified': {'open_orders'},
}
# ... and a finding whose evidence is that a row is ABSENT, only when every
# input the row could have been in was read.
ABSENCE = {
    'approved_no_broker_record': {'open_orders', 'executions'},
    'executed_no_broker_record': {'open_orders', 'executions', 'order_journal'},
    'unprotected_position': {'open_orders'},
    'unprotected_by_design': {'open_orders'},
}
# The inputs a finding of the COMPLETE report rests on: with all of them read
# it is in the incomplete report too, unchanged ...
RESTS_ON = {
    'executed_still_working': {'proposals', 'open_orders', 'executions'},
    'executed_outcome_known': {'proposals', 'order_journal', 'open_orders', 'executions'},
    'executed_no_broker_record': {'proposals', 'open_orders', 'executions', 'order_journal'},
    'approved_order_working': {'proposals', 'open_orders'},
    'approved_likely_filled': {'proposals', 'executions'},
    'approved_no_broker_record': {'proposals', 'open_orders', 'executions'},
    'unprotected_position': {'positions', 'open_orders'},
    'unprotected_by_design': {'positions', 'open_orders', 'position_groups'},
}
# ... and the ROWS it shows: with those read, the same kind is still reported
# for the same proposal at the same severity, whatever else was not read.
ROWS = {
    'executed_still_working': {'proposals', 'open_orders'},
    'executed_outcome_known': {'proposals', 'order_journal'},
    'approved_order_working': {'proposals', 'open_orders'},
    'approved_likely_filled': {'proposals', 'executions'},
}


def _about(report):
    """The findings that are about the book, not about a read."""
    return [finding for finding in report.findings if finding.kind != 'input_unreadable']


def _named(finding):
    return (finding.kind, finding.severity, finding.symbol, finding.proposal_id)


# --------------------------------------------------------------------------- 1. it says what it could not read

@pytest.mark.parametrize('unread', SUBSETS, ids=_ids)
def test_a_report_is_incomplete_exactly_when_an_input_was_not_read_and_names_it(unread):
    for name, truth in WORLDS.items():
        report = read(truth, unread)
        document = report.to_dict()
        expected = {input_: why(input_) for input_ in INPUTS if input_ in unread}
        assert report.incomplete is bool(unread), name
        assert document['incomplete'] is bool(unread), name
        assert report.unreadable == expected and document['unreadable'] == expected, name
        assert list(document['unreadable']) == [input_ for input_ in INPUTS if input_ in unread], name
        if unread:
            assert report.diverged is True and document['diverged'] is True, name
        # one finding per unread input, first in the report, a warning that carries the reason
        about_reads = [finding for finding in report.findings if finding.kind == 'input_unreadable']
        assert report.findings[:len(about_reads)] == about_reads, name
        assert len(about_reads) == len(unread), name
        for input_, finding in zip([i for i in INPUTS if i in unread], about_reads):
            assert (finding.severity, finding.symbol, finding.proposal_id) == ('warning', '', None), name
            assert 'could not be read' in finding.detail and why(input_) in finding.detail, name


@pytest.mark.parametrize('unread', SUBSETS[1:], ids=_ids)
def test_an_incomplete_report_is_never_the_one_with_no_findings(unread):
    """`mmr reconcile` prints "No divergence" for a report without findings,
    and the trader logs "reconcile: no divergence" for one."""
    for name, truth in WORLDS.items():
        assert read(truth, unread).findings, name
    nothing = world()
    report = read(nothing, unread)
    assert [finding.kind for finding in report.findings] == ['input_unreadable'] * len(unread)
    assert report.diverged is True


# --------------------------------------------------------------------------- 2. nothing it says is false

@pytest.mark.parametrize('unread', SUBSETS, ids=_ids)
def test_nothing_a_report_says_is_false_of_the_book_a_complete_read_shows(unread):
    for name, truth in WORLDS.items():
        for finding in _about(read(truth, unread)):
            if finding.kind in UNVERIFIED:
                continue                                    # says only that it does not know: next test
            assert true_of(truth, finding), (
                f'{name}, with {_ids(unread)} unread: {finding.kind} says "{finding.detail}", which is '
                f'false of what is really there: {_facts(truth, finding)}')


@pytest.mark.parametrize('unread', SUBSETS, ids=_ids)
def test_absence_is_evidence_only_in_an_input_that_was_read(unread):
    for name, truth in WORLDS.items():
        for finding in _about(read(truth, unread)):
            if finding.kind in ABSENCE:
                assert not (ABSENCE[finding.kind] & unread), (name, finding.kind, finding.detail)
            if finding.kind in UNVERIFIED:
                assert UNVERIFIED[finding.kind] & unread, (name, finding.kind, finding.detail)
                assert 'not verified' in finding.detail and 'could not be read' in finding.detail, name


def test_the_complete_table_never_says_unverified():
    """The control for the test above: with everything read no finding is of
    an "unverified" kind, and every kind the tables name is reported by some
    world - a table that never met a kind would hold it to nothing."""
    met = set()
    for name, truth in WORLDS.items():
        for finding in read(truth).findings:
            assert finding.kind not in UNVERIFIED and finding.kind != 'input_unreadable', name
            assert true_of(truth, finding), (name, finding.detail)
            met.add(finding.kind)
    assert met == set(RESTS_ON) == set(ABSENCE) | set(ROWS)
    met_unread = {finding.kind for truth in WORLDS.values() for unread in SUBSETS[1:]
                  for finding in read(truth, unread).findings}
    assert met_unread == set(RESTS_ON) | set(UNVERIFIED) | {'input_unreadable'}


# --------------------------------------------------------------------------- 3. nothing that was read is lost

@pytest.mark.parametrize('unread', SUBSETS, ids=_ids)
def test_no_finding_that_rests_on_rows_that_were_read_is_lost(unread):
    for name, truth in WORLDS.items():
        report = read(truth, unread)
        for finding in read(truth).findings:
            if not (RESTS_ON[finding.kind] & unread):
                assert finding in report.findings, (
                    f'{name}, with {_ids(unread)} unread: lost "{finding.detail}" - it rests on '
                    f'{sorted(RESTS_ON[finding.kind])}, all of which were read')
            elif finding.kind in ROWS and not (ROWS[finding.kind] & unread):
                assert _named(finding) in [_named(other) for other in report.findings], (
                    f'{name}, with {_ids(unread)} unread: the {finding.kind} of proposal '
                    f'{finding.proposal_id} is gone although {sorted(ROWS[finding.kind])} were read')


@pytest.mark.parametrize('unread', SUBSETS, ids=_ids)
def test_every_proposal_and_position_that_was_read_is_still_accounted_for(unread):
    """Nothing is dropped in silence: a proposal the complete report has a
    finding for has exactly one in every report that read the proposals, and a
    held position has exactly one whenever its protection could not be
    checked - the protected ones too, since nobody looked."""
    for name, truth in WORLDS.items():
        complete, report = read(truth), read(truth, unread)
        if 'proposals' in unread:
            assert report.checked_proposals == 0, name
            assert not [f for f in report.findings if f.proposal_id is not None], name
        else:
            assert report.checked_proposals == complete.checked_proposals, name
            mine = [f.proposal_id for f in report.findings if f.proposal_id is not None]
            assert len(mine) == len(set(mine)), name
            assert {f.proposal_id for f in complete.findings if f.proposal_id is not None} <= set(mine), name
        positions = [f.symbol for f in _about(report) if f.proposal_id is None]
        if 'positions' in unread:
            assert report.checked_positions == 0 and positions == [], name
        else:
            assert report.checked_positions == complete.checked_positions, name
            held_symbols = [row['symbol'] for row in truth['positions'] if row.get('position')]
            if 'open_orders' in unread:
                assert sorted(positions) == sorted(held_symbols), name
            else:
                assert sorted(positions) == sorted(f.symbol for f in complete.findings
                                                   if f.proposal_id is None), name


# --------------------------------------------------------------------------- 4. with nothing unread: the old report

# (kind, severity, symbol, proposal id, detail) - the texts as they were before
# the keyword existed. A report that read everything says exactly this.
BEFORE = {
    'executed, filled': [],
    'executed, still working': [
        ('executed_still_working', 'warning', 'AAPL', 1,
         'proposal marked EXECUTED but its order(s) [100] are still WORKING at IB (not filled)')],
    'executed, nothing at the broker': [
        ('executed_no_broker_record', 'warning', 'AAPL', 1,
         'proposal marked EXECUTED but IB has no open order or recent fill for order(s) [100] — verify manually')],
    'executed a month ago': [],
    'approved, order working': [
        ('approved_order_working', 'critical', 'AAPL', 1,
         'proposal still APPROVED but a matching BUY AAPL order is WORKING at IB — the approve likely '
         'timed out with a live order; reconcile before re-approving')],
    'approved, a matching fill': [
        ('approved_likely_filled', 'critical', 'AAPL', 1,
         'proposal still APPROVED but a matching BUY AAPL fill exists at IB — the order likely executed; '
         'do NOT re-approve')],
    'approved, nothing at the broker': [
        ('approved_no_broker_record', 'warning', 'AAPL', 1,
         'proposal APPROVED but no matching IB order/fill found — the order may have failed; '
         'safe to re-evaluate')],
    'long without a stop': [
        ('unprotected_position', 'warning', 'AAPL', None,
         'position 100 AAPL has no protective (SELL) stop/limit order at IB')],
    'long with a stop': [],
    'short beside a sell stop': [
        ('unprotected_position', 'warning', 'AAPL', None,
         'position -100 AAPL has no protective (BUY) stop/limit order at IB')],
    'flat': [],
    'executed, the journal knows': [
        ('executed_outcome_known', 'info', 'F', 154,
         'IB no longer reports order(s) [1062]; the order journal records the outcome: cancelled_unfilled'),
        ('executed_outcome_known', 'info', 'F', 155,
         'IB no longer reports order(s) [1067]; the order journal records the outcome: filled'),
        ('executed_outcome_known', 'info', 'F', 156,
         'IB no longer reports order(s) [1070]; the order journal records the outcome: rejected'),
        ('executed_outcome_known', 'info', 'F', 157,
         'IB no longer reports order(s) [1071]; the order journal records the outcome: partially_filled')],
    'executed, the journal only knows it was sent': [
        ('executed_no_broker_record', 'warning', 'F', 154,
         'proposal marked EXECUTED but IB has no open order or recent fill for order(s) [1062] — verify manually')],
    'approved a hundred days ago': [
        ('approved_no_broker_record', 'warning', 'QBTS', 74,
         'proposal APPROVED but no matching IB order/fill found — the order may have failed; '
         'safe to re-evaluate')],
    'a sleeve member and another, neither with a stop': [
        ('unprotected_by_design', 'info', 'KR', None,
         'position 14 KR has no protective order — expected: it belongs to a rebalance sleeve'),
        ('unprotected_position', 'warning', 'F', None,
         'position 1 F has no protective (SELL) stop/limit order at IB')],
    'executed bracket, entry filled, stop working': [],
    'executed, working, the journal says partially filled': [
        ('executed_still_working', 'warning', 'AAPL', 1,
         'proposal marked EXECUTED but its order(s) [100] are still WORKING at IB (not filled)')],
    'executed, filled at IB and in the journal': [],
    'approved, an order working and a fill': [
        ('approved_order_working', 'critical', 'AAPL', 1,
         'proposal still APPROVED but a matching BUY AAPL order is WORKING at IB — the approve likely '
         'timed out with a live order; reconcile before re-approving')],
    'executed without order ids': [],
    'executed, age unknown': [
        ('executed_no_broker_record', 'warning', 'AAPL', 1,
         'proposal marked EXECUTED but IB has no open order or recent fill for order(s) [100] — verify manually'),
        ('executed_no_broker_record', 'warning', 'AAPL', 2,
         'proposal marked EXECUTED but IB has no open order or recent fill for order(s) [200] — verify manually')],
    'approved sale, a matching fill': [
        ('approved_likely_filled', 'critical', 'AAPL', 1,
         'proposal still APPROVED but a matching SELL AAPL fill exists at IB — the order likely executed; '
         'do NOT re-approve')],
    'a book': [
        ('executed_outcome_known', 'info', 'AAA', 1,
         'IB no longer reports order(s) [10]; the order journal records the outcome: filled'),
        ('executed_still_working', 'warning', 'BBB', 2,
         'proposal marked EXECUTED but its order(s) [20] are still WORKING at IB (not filled)'),
        ('executed_no_broker_record', 'warning', 'CCC', 3,
         'proposal marked EXECUTED but IB has no open order or recent fill for order(s) [30] — verify manually'),
        ('approved_order_working', 'critical', 'EEE', 5,
         'proposal still APPROVED but a matching SELL EEE order is WORKING at IB — the approve likely '
         'timed out with a live order; reconcile before re-approving'),
        ('approved_likely_filled', 'critical', 'FFF', 6,
         'proposal still APPROVED but a matching BUY FFF fill exists at IB — the order likely executed; '
         'do NOT re-approve'),
        ('approved_no_broker_record', 'warning', 'GGG', 7,
         'proposal APPROVED but no matching IB order/fill found — the order may have failed; '
         'safe to re-evaluate'),
        ('unprotected_position', 'warning', 'HHH', None,
         'position -25 HHH has no protective (BUY) stop/limit order at IB'),
        ('unprotected_by_design', 'info', 'KR', None,
         'position 14 KR has no protective order — expected: it belongs to a rebalance sleeve')],
}
CHECKED = {'a book': (7, 3), 'executed a month ago': (0, 0), 'flat': (0, 0),
           'executed, the journal knows': (4, 0), 'a sleeve member and another, neither with a stop': (0, 2),
           'executed, age unknown': (2, 0), 'executed without order ids': (1, 0)}


def test_the_table_of_old_reports_covers_every_world():
    assert set(BEFORE) == set(WORLDS)


@pytest.mark.parametrize('name', sorted(WORLDS))
@pytest.mark.parametrize('keyword', [None, {}], ids=['no keyword', 'nothing unread'])
def test_with_every_input_read_the_report_is_the_one_made_before_the_keyword_existed(name, keyword):
    truth = WORLDS[name]
    report = read(truth) if keyword is None else read(truth, unreadable=keyword)
    assert [(f.kind, f.severity, f.symbol, f.proposal_id, f.detail) for f in report.findings] == BEFORE[name]
    document = report.to_dict()
    assert (document['incomplete'], document['unreadable']) == (False, {})
    assert document['diverged'] is any(severity in ('critical', 'warning')
                                       for _kind, severity, *_rest in BEFORE[name])
    assert (document['ib_open_orders'], document['ib_executions']) == (
        len(truth['open_orders']), len(truth['executions']))
    if name in CHECKED:
        assert (document['checked_proposals'], document['checked_positions']) == CHECKED[name]
    assert list(document) == ['diverged', 'checked_proposals', 'checked_positions', 'ib_open_orders',
                              'ib_executions', 'findings', 'incomplete', 'unreadable']


# --------------------------------------------------------------------------- the new findings, as they read

def _one(report, kind):
    finding, = [finding for finding in report.findings if finding.kind == kind]
    return finding


@pytest.mark.parametrize('unread, may_be, not_read', [
    (['open_orders'], 'may be WORKING:', "(IB's open orders could not be read)"),
    (['executions'], 'may be FILLED:', "(IB's executions could not be read)"),
    (['open_orders', 'executions'], 'may be WORKING or FILLED:',
     "(IB's open orders and IB's executions could not be read)"),
])
def test_an_approved_proposal_the_broker_was_not_read_for_is_not_safe_to_re_evaluate(unread, may_be, not_read):
    """The registered case (BUG-47): the approve timed out, the order is live,
    and the read that would show it failed."""
    truth = WORLDS['approved, an order working and a fill']
    finding = _one(read(world(truth['proposals']), frozenset(unread)), 'approved_unverified')
    assert (finding.severity, finding.symbol, finding.proposal_id) == ('warning', 'AAPL', 1)
    assert may_be in finding.detail and not_read in finding.detail
    assert 'do NOT re-approve or re-propose' in finding.detail
    assert 'safe to re-evaluate' not in finding.detail and 'no matching' not in finding.detail


@pytest.mark.parametrize('unread, not_read', [
    (['open_orders'], "(IB's open orders could not be read)"),
    (['executions'], "(IB's executions could not be read)"),
    (['order_journal'], '(the order journal could not be read)'),
    (['open_orders', 'order_journal'], "(IB's open orders and the order journal could not be read)"),
    (['open_orders', 'executions', 'order_journal'],
     "(IB's open orders, IB's executions and the order journal could not be read)"),
])
def test_an_executed_proposal_nothing_was_found_for_is_unverified_until_all_three_were_read(unread, not_read):
    truth = WORLDS['executed, nothing at the broker']
    finding = _one(read(truth, frozenset(unread)), 'executed_unverified')
    assert (finding.severity, finding.symbol, finding.proposal_id) == ('warning', 'AAPL', 1)
    assert finding.detail == (f'proposal marked EXECUTED; what became of order(s) [100] is not verified '
                              f'{not_read} — verify manually')
    assert 'IB has no' not in finding.detail


def test_a_working_order_is_not_called_unfilled_when_the_executions_were_not_read():
    """A bracket whose entry filled keeps its stop working. With the executions
    unread, "(not filled)" would be said of a proposal that filled."""
    truth = WORLDS['executed bracket, entry filled, stop working']
    finding = _one(read(truth, frozenset(['executions'])), 'executed_still_working')
    assert finding.detail == ('proposal marked EXECUTED and order(s) [101] are still WORKING at IB; '
                              "whether it has filled is not verified (IB's executions could not be read)")
    assert read(truth).findings == [], 'control: with the executions read it is confirmed filled'


@pytest.mark.parametrize('unread, not_read', [
    (['open_orders'], "(IB's open orders could not be read)"),
    (['executions'], "(IB's executions could not be read)"),
    (['open_orders', 'executions'], "(IB's open orders and IB's executions could not be read)"),
])
def test_the_journal_s_outcome_is_reported_without_saying_what_ib_no_longer_lists(unread, not_read):
    """The order partly filled and is STILL WORKING; the journal's outcome for
    it, "partially_filled", is one of the four that settle a finding. With the
    open orders unread nothing shows the order, and "IB no longer reports
    order(s) [100]" would be said of an order IB is working."""
    working = WORLDS['executed, working, the journal says partially filled']
    gone = world(working['proposals'], outcomes=working['order_journal'])       # the same, the order ended
    for truth in (working, gone):
        report = read(truth, frozenset(unread))
        if truth is working and 'open_orders' not in unread:
            # the working order was read: that row is the finding, as with everything read
            assert _one(report, 'executed_still_working').severity == 'warning'
            continue
        finding = _one(report, 'executed_outcome_known')
        assert (finding.severity, finding.symbol, finding.proposal_id) == ('info', 'AAPL', 1)
        assert finding.detail == (f'whether IB still reports order(s) [100] is not verified {not_read}; '
                                  f'the order journal records the outcome: partially_filled')
    assert _one(read(gone), 'executed_outcome_known').detail == (
        'IB no longer reports order(s) [100]; the order journal records the outcome: partially_filled')


def test_a_position_whose_stop_could_not_be_looked_for_is_not_called_unprotected():
    truth = WORLDS['a sleeve member and another, neither with a stop']
    report = read(truth, frozenset(['open_orders']))
    assert [(f.kind, f.severity, f.symbol, f.detail) for f in _about(report)] == [
        ('protection_unverified', 'info', 'KR',
         "position 14 KR: whether a protective (SELL) stop/limit order is working at IB is not verified "
         "(IB's open orders could not be read) — it belongs to a rebalance sleeve, which holds without "
         "one by design"),
        ('protection_unverified', 'warning', 'F',
         "position 1 F: whether a protective (SELL) stop/limit order is working at IB is not verified "
         "(IB's open orders could not be read)")]
    assert report.checked_positions == 2
    short = read(WORLDS['short beside a sell stop'], frozenset(['open_orders']))
    assert '(BUY) stop/limit order' in _one(short, 'protection_unverified').detail


def test_a_sleeve_of_sixty_is_sixty_info_findings_and_one_warning_when_the_open_orders_were_not_read():
    members = [f'S{n}' for n in range(60)]
    truth = world(positions=[held(symbol, 10, 100 + n) for n, symbol in enumerate(members)], sleeve=members)
    report = read(truth, frozenset(['open_orders']))
    assert [f.severity for f in report.findings] == ['warning'] + ['info'] * 60
    assert report.findings[0].kind == 'input_unreadable'


def test_a_position_is_a_sleeve_member_only_when_the_groups_were_read():
    """With the groups unread the member is reported like any position without
    a stop - which it is - and the report says the groups were not read."""
    truth = WORLDS['a sleeve member and another, neither with a stop']
    report = read(truth, frozenset(['position_groups']))
    assert [(f.kind, f.severity, f.symbol) for f in _about(report)] == [
        ('unprotected_position', 'warning', 'KR'), ('unprotected_position', 'warning', 'F')]
    assert 'a rebalance sleeve member' in _one(report, 'input_unreadable').detail


@pytest.mark.parametrize('name, called, consequence', [
    ('open_orders', "IB's open orders",
     'whether an order is working at IB, and whether a position has a protective order, is not verified'),
    ('executions', "IB's executions", 'whether an order has filled is not verified'),
    ('positions', 'the positions', 'no position was checked for a protective order'),
    ('proposals', 'the proposal store', 'no proposal was checked against the broker'),
    ('position_groups', 'the position groups',
     'a position that holds without a stop by design (a rebalance sleeve member) is reported like any '
     'other position without one'),
    ('order_journal', 'the order journal',
     'the outcome of an EXECUTED proposal whose order IB does not report is not known'),
])
def test_what_a_report_says_about_each_input_it_could_not_read(name, called, consequence):
    report = reconcile([], [], [], [], now=NOW, unreadable={name: 'TimeoutError: timed out'})
    finding, = report.findings
    assert finding.detail == f'{called} could not be read (TimeoutError: timed out): {consequence}'
    without_a_reason, = reconcile([], [], [], [], now=NOW, unreadable={name: ''}).findings
    assert without_a_reason.detail == f'{called} could not be read: {consequence}'


def test_nothing_says_where_the_positions_came_from():
    """get_positions answers from IB or, before the first sync, from MMR's own
    cache. Which it was is not reconcile's to say."""
    for unread in SUBSETS:
        for finding in read(WORLDS['a book'], unread).findings:
            if finding.kind == 'input_unreadable' and finding.detail.startswith('the positions'):
                assert 'IB' not in finding.detail and 'broker' not in finding.detail


# --------------------------------------------------------------------------- the keyword

@pytest.mark.parametrize('name', ['open orders', 'openOrders', 'journal', 'position', '', None, 7])
def test_a_name_that_is_not_an_input_is_refused(name):
    with pytest.raises(ValueError, match='is not an input of a report'):
        reconcile([], [], [], [], now=NOW, unreadable={name: 'why'})
    with pytest.raises(ValueError, match='open_orders, executions, positions, proposals, position_groups, '
                                         'order_journal'):
        reconcile([], [], [], [], now=NOW, unreadable={'open_orders': 'why', name: 'why'})


@pytest.mark.parametrize('names', [['open_orders'], ('open_orders', 'executions'), {'positions'}, 'proposals'],
                         ids=repr)
def test_names_without_reasons_are_refused(names):
    with pytest.raises(TypeError, match=f'must map an input name to why it could not be read, '
                                        f'not {type(names).__name__}$'):
        reconcile([], [], [], [], now=NOW, unreadable=names)


def test_the_inputs_are_the_six_the_wrapper_reads():
    assert INPUTS == ('open_orders', 'executions', 'positions', 'proposals', 'position_groups',
                      'order_journal')
    assert len(SUBSETS) == 64 and len(set(SUBSETS)) == 64


def test_a_reason_is_kept_as_text_and_in_the_order_of_the_inputs():
    report = reconcile([], [], [], [], now=NOW,
                       unreadable={'order_journal': ValueError('bad row'), 'open_orders': 'timed out'})
    assert report.unreadable == {'open_orders': 'timed out', 'order_journal': 'bad row'}
    assert list(report.unreadable) == ['open_orders', 'order_journal']
    assert report.to_dict()['unreadable'] is not report.unreadable


def test_a_report_made_by_hand_is_complete_until_it_is_told_otherwise():
    report = ReconciliationReport()
    assert (report.incomplete, report.unreadable, report.diverged) == (False, {}, False)
    assert (report.to_dict()['incomplete'], report.to_dict()['unreadable']) == (False, {})
    assert ReconciliationReport(unreadable={'positions': 'why'}).incomplete is True
    assert ReconciliationReport().unreadable is not ReconciliationReport().unreadable
