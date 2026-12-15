"""What happened to an order is stated in fields, not read off a word (BUG-180).

After a placement failed, the trader decided what had happened by looking for
the words UNKNOWN / DEFERRED in the refusal's text, and the text holds words
the CALLER supplies: the after-hours refusal begins with the contract's
symbol, the turnover cap's names the order's owner. So one event was filed
two ways:

* an opening refused after hours, or by a turnover cap, was final for its
  request id - and "may be asked again" for a contract called UNKNOWN or
  DEFERRED, or an owner called UNKNOWN;
* a position-crossing order whose closing part was placed and whose opening
  part was cleanly refused was journaled "partly placed" when a cap refused
  it and UNKNOWN when the refusal was "concentration unevaluable - UNKNOWN:
  working orders unreadable".

Now the code that words those two refusals states their class
(``refusal_class``), the opening part of a crossing order is UNKNOWN only
when an order was RESERVED for it under the request - with none reserved it
is refused, whatever its refusal says - and every reply of a placement carries the status the trader has just written to its
journal (``journal_status``).

The real Trader, chokepoint, coordinator and journals run throughout
(``in_memory_journal_world``); only the broker is a fake.
"""
import pathlib
import re

import pytest
from ib_async import Stock

from in_memory_journal_world import MARKET, UNREACHABLE, desk, outcome_of, stock
from trader.common.reactivex import SuccessFail
from trader.data.server_order_journal import EmergencyOrderJournal
from trader.objects import Action, ExecutorCondition
from trader.trading.executioner import WorkingOrdersUnreadableError
from trader.trading.risk_gate import RiskGate, RiskLimits

REPO = pathlib.Path(__file__).resolve().parent.parent
AFTER_HOURS = ('an opening limit order placed now would trade at once in the US overnight session; '
               'say so with --overnight')
BOOK_UNREADABLE = ('UNKNOWN: working orders unreadable: the quantity of a working order on this side '
                   'cannot be read (order id 0, permId 9001)')
PATHS = ['expressive', 'simple']


def _named(symbol):
    """The harness's stock (conId 100) under another ticker."""
    return Stock(symbol, 'SMART', 'USD', conId=100)


def _filed(d, intent):
    row = d.server.server_order_journal().get(intent)
    return row['status'], len(row['orders'])


def _stated(result, path):
    """The status the reply states. The trader's own reply carries it on
    every path; the direct door's RPC handler builds a reply of its own from
    the trader's answer and does not carry the field over (its journal row is
    asserted beside every use of this)."""
    return None if path == 'simple' else result.journal_status


def _it_is_after_hours(d, monkeypatch):
    monkeypatch.setattr(d.server, '_overnight_open_refusal', lambda *args, **kwargs: AFTER_HOURS)


def _a_strategy_turnover_cap_of_one_dollar(d):
    d.server.risk_gate = RiskGate(RiskLimits(max_daily_open_notional_per_strategy=1.0), d.server.event_store)


def _the_book_cannot_be_read_for_the_opening_part(d, monkeypatch):
    """The concentration input of the OPENING part of a crossing order fails
    the way it does beside a manual order of unreadable size."""
    real = d.server.aggregate_position_value

    def aggregate(*args, **kwargs):
        if kwargs.get('opening_part'):
            raise WorkingOrdersUnreadableError(BOOK_UNREADABLE)
        return real(*args, **kwargs)

    monkeypatch.setattr(d.server, 'aggregate_position_value', aggregate)


# ---------------------------------------------------------------------------
# The twins: one refusal, one filing - whatever the contract or the owner is called
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('symbol', ['AUDIT', 'UNKNOWN', 'DEFERRED'])
async def test_an_opening_refused_after_hours_is_final_whatever_the_contract_is_called(monkeypatch, path, symbol):
    """BUY 40 from flat, refused for the hour: nothing is sent and the request
    id is spent. A contract called UNKNOWN (the sentence begins "UNKNOWN: an
    opening limit order ...") was filed "may be asked again"."""
    with desk({}) as d:
        _it_is_after_hours(d, monkeypatch)

        result = await d.ask(path, 'BUY', 40, 'the-opening', contract=_named(symbol))

        assert not result.is_success() and f'{symbol}: {AFTER_HOURS}' in str(result.error)
        assert d.sent() == []
        assert _filed(d, 'the-opening') == ('REJECTED', 0)
        assert result.not_submitted is True and _stated(result, path) in ('REJECTED', None)
        assert (path == 'simple') == (_stated(result, path) is None)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('owner', ['orb_wds', 'UNKNOWN', 'DEFERRED'])
async def test_an_opening_refused_by_a_turnover_cap_is_final_whatever_its_owner_is_called(path, owner):
    """The cap's refusal names the owner: "daily turnover cap for UNKNOWN:
    $0 opened today ...". Filed final, as for any other owner."""
    with desk({}) as d:
        _a_strategy_turnover_cap_of_one_dollar(d)

        result = await d.ask(path, 'BUY', 40, 'the-opening', owner=owner)

        assert not result.is_success() and f'daily turnover cap for {owner}:' in str(result.error)
        assert d.sent() == []
        assert _filed(d, 'the-opening') == ('REJECTED', 0)
        assert result.not_submitted is True and _stated(result, path) in ('REJECTED', None)
        assert (path == 'simple') == (_stated(result, path) is None)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('symbol', ['AUDIT', 'UNKNOWN'])
async def test_a_crossing_sell_after_hours_is_partly_placed_whatever_the_contract_is_called(monkeypatch, path, symbol):
    """100 held, SELL 150 after hours: the closing 100 goes out, the opening
    50 is refused for the hour. One order at the broker and "partly placed"
    in the journal, for a contract called UNKNOWN as for any other (it was
    UNKNOWN on the approve path)."""
    with desk({100: 100}) as d:
        _it_is_after_hours(d, monkeypatch)

        result = await d.ask(path, 'SELL', 150, 'the-flip', contract=_named(symbol))

        assert d.sent() == [('SELL', 100.0)]
        assert _filed(d, 'the-flip') == ('PARTIAL', 1)
        assert outcome_of(result)['opening']['status'] == 'REJECTED'
        assert path == 'simple' or result.journal_status == 'PARTIAL'


# ---------------------------------------------------------------------------
# The opening part of a crossing order is labelled from what was reserved for it
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
@pytest.mark.parametrize('refused_by', ['an unreadable book', 'a cap'])
async def test_a_cleanly_refused_opening_part_is_partly_placed_whatever_its_refusal_says(
        monkeypatch, path, refused_by):
    """100 held, SELL 150. The closing 100 is placed; the opening 50 is
    refused before any order of it is reserved - by a turnover cap (the
    control: "partly placed" before and after), or because the working
    orders cannot be read, in the words "... UNKNOWN: working orders
    unreadable". The same event, so the same record: PARTIAL, the opening
    part REJECTED, the closing order's id in the outcome."""
    with desk({100: 100}) as d:
        if refused_by == 'a cap':
            _a_strategy_turnover_cap_of_one_dollar(d)
        else:
            _the_book_cannot_be_read_for_the_opening_part(d, monkeypatch)

        result = await d.ask(path, 'SELL', 150, 'the-flip')

        assert d.sent() == [('SELL', 100.0)]
        outcome = outcome_of(result)
        assert outcome['opening']['status'] == 'REJECTED', outcome
        words = str(outcome['opening']['error'])
        assert ('UNKNOWN: working orders unreadable' in words) == (refused_by == 'an unreadable book'), words
        assert outcome['reduction']['status'] == 'SUBMITTED' and len(outcome['reduction']['order_ids']) == 1
        assert _filed(d, 'the-flip') == ('PARTIAL', 1)
        assert path == 'simple' or result.journal_status == 'PARTIAL'
        # The refusal's own words stay in the reply: a reader that files by
        # words (the strategy executor) reads what it read before.
        if path == 'expressive':
            assert words in str(result.error)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_an_opening_part_with_an_order_reserved_for_it_stays_unknown(path):
    """The control the rule must not lose: the opening 50 was
    reserved and its hand-over to the broker failed. An order of it may be
    out - UNKNOWN, with both orders on the record."""
    with desk({100: 100}) as d:
        place = d.server.client.subscribe_place_order.side_effect
        handed_over = []

        async def the_second_send_is_lost(contract, order):
            handed_over.append(order)
            if len(handed_over) == 2:
                raise ConnectionError('socket closed while the order was handed over')
            return await place(contract, order)

        d.server.client.subscribe_place_order.side_effect = the_second_send_is_lost

        result = await d.ask(path, 'SELL', 150, 'the-flip')

        assert len(handed_over) == 2
        assert outcome_of(result)['opening']['status'] == 'UNKNOWN'
        assert _filed(d, 'the-flip') == ('UNKNOWN', 2)
        assert getattr(result, 'not_submitted', False) is False
        if path == 'expressive':
            assert result.journal_status == 'UNKNOWN'
            assert str(result.error).startswith('UNKNOWN: intent the-flip')


def test_the_label_is_unknown_only_for_a_reserved_order_and_is_the_word_alone_without_a_request_id():
    from trader.trading.trading_runtime import _opening_part_label

    nothing, closing, both = frozenset(), frozenset({1}), frozenset({1, 2})
    # Nothing reserved for the opening part: refused, whatever it says.
    assert _opening_part_label(closing, closing, 'UNKNOWN: working orders unreadable') == 'REJECTED'
    assert _opening_part_label(nothing, nothing, 'UNKNOWN: an opening limit order placed now ...') == 'REJECTED'
    # An order reserved for it: the word decides, as it always did. What a
    # reserved opening part that ended in plain words should be called is the
    # owner's (decision N2; tests/test_multileg_verdict.py holds today's label).
    assert _opening_part_label(closing, both, 'UNKNOWN: broker submission did not return a receipt') == 'UNKNOWN'
    assert _opening_part_label(closing, both, 'order rejected; entry rolled back') == 'REJECTED'
    assert _opening_part_label(closing, both, 'Order rejected by IB (entry status=Cancelled)') == 'REJECTED'
    # No request id in force (a Trader with no order journal): the word, as before.
    assert _opening_part_label(None, None, 'UNKNOWN: broker submission did not return a receipt') == 'UNKNOWN'
    assert _opening_part_label(None, None, 'position size exceeds the limit') == 'REJECTED'
    assert _opening_part_label(closing, None, 'UNKNOWN: x') == 'UNKNOWN'


# ---------------------------------------------------------------------------
# The class of a refusal: stated by the code that words it, else read as before
# ---------------------------------------------------------------------------

def test_a_stated_class_decides_and_an_unstated_one_is_read_by_its_words():
    from trader.common.reactivex import REFUSAL_DEFERRED, REFUSAL_PLAIN, REFUSAL_UNEVALUABLE
    from trader.trading.trading_runtime import _is_transient_refusal

    # Stated plain: final, whatever word the caller's text put in the sentence.
    assert _is_transient_refusal('UNKNOWN: an opening limit order placed now ...', REFUSAL_PLAIN) is False
    assert _is_transient_refusal('daily turnover cap for DEFERRED: $0 opened today', REFUSAL_PLAIN) is False
    # Stated deferred / unevaluable: may be asked again, whatever the words.
    assert _is_transient_refusal('the shares are held by another order', REFUSAL_DEFERRED) is True
    assert _is_transient_refusal('an input could not be read', REFUSAL_UNEVALUABLE) is True
    # Not stated - every DEFERRED: / UNKNOWN: refusal of an exit: the words, exactly as before.
    for unstated in (None, '', 'plain', 0, object()):
        assert _is_transient_refusal('DEFERRED: SELL 100 not placed: all 100 held are reserved', unstated) is True
        assert _is_transient_refusal('UNKNOWN: competing reduction cancellation not confirmed', unstated) is True
        assert _is_transient_refusal('position size exceeds the limit', unstated) is False
    assert _is_transient_refusal('DEFERRED: x') is True and _is_transient_refusal(None) is False
    # A RAISED refusal carries its class on the exception itself.
    raised = ValueError('UNKNOWN: an opening limit order placed now ...')
    assert _is_transient_refusal(raised) is True
    raised.refusal_class = REFUSAL_PLAIN
    assert _is_transient_refusal(raised) is False


def test_a_reply_states_no_status_and_no_class_until_the_trader_sets_one():
    for reply in (SuccessFail.fail(error='x'), SuccessFail.success(), SuccessFail.never_sent(error='x')):
        assert reply.journal_status is None and reply.refusal_class is None


# ---------------------------------------------------------------------------
# Every reply of a placement carries the status the trader has just filed
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'rpc_expressive'])
async def test_every_reply_of_a_placement_carries_the_status_just_written_to_the_journal(path):
    """On the approve path, bare and through its RPC handler: a deferred
    exit, the same exit placed under the same id, the same request once more
    (the id is claimed and holds an order), a refused opening and its
    replayed refusal."""
    with desk({100: 100}) as d:
        stop = d.foreign_working_stop(100)
        deferred = await d.ask(path, 'SELL', 100, 'the-close')
        assert 'DEFERRED:' in str(deferred.error)
        assert (deferred.journal_status, _filed(d, 'the-close')) == ('RETRYABLE', ('RETRYABLE', 0))

        stop.orderStatus.status = 'Cancelled'
        d.server.order_tracker.on_trade(stop)
        placed = await d.ask(path, 'SELL', 100, 'the-close')
        assert placed.is_success(), placed.error
        assert (placed.journal_status, _filed(d, 'the-close')) == ('SUBMITTED', ('SUBMITTED', 1))

        # The same request again: the id is claimed and holds an order.
        again = await d.ask(path, 'SELL', 100, 'the-close')
        assert not again.is_success() and again.journal_status == 'UNKNOWN'
        assert d.sent() == [('SELL', 100.0)]

    with desk({}) as d:
        _a_strategy_turnover_cap_of_one_dollar(d)
        refused = await d.ask(path, 'BUY', 40, 'the-opening')
        assert (refused.journal_status, _filed(d, 'the-opening')) == ('REJECTED', ('REJECTED', 0))
        # ... and the stored refusal, replayed under the same id.
        replayed = await d.ask(path, 'BUY', 40, 'the-opening')
        assert str(replayed.error) == str(refused.error) and replayed.journal_status == 'REJECTED'
        assert d.sent() == []


async def _direct(d, action, quantity, intent, owner='orb_wds'):
    """The request wrapper's OWN answer to a direct order (`mmr buy` /
    `sell`), asked as ``Trader.place_order_simple`` asks it. That method
    hands a failure on as a throwing observable, and the RPC handler above it
    builds a reply of its own: neither carries the field over."""
    async with d.server.serialized_orders():
        return await d.server._run_order_intent(
            'simple', intent, d.server._place_order_simple,
            (stock(), action, None, quantity, None, True, 0.0), dict(algo_name=owner))


@pytest.mark.asyncio
async def test_a_placement_that_raises_carries_the_status_its_journal_row_holds(monkeypatch):
    """A placement that RAISES ends in the wrapper's exception arm: every
    refusal of the direct door (it hands each back as an error), and anything
    that raises on the approve path. The answer states what that arm filed -
    REJECTED, RETRYABLE or UNKNOWN: the row's own status, each time."""
    with desk({}) as d:
        _a_strategy_turnover_cap_of_one_dollar(d)
        refused = await _direct(d, Action.BUY, 40, 'the-opening')
        assert str(refused.error).startswith('REJECTED: intent the-opening: risk gate rejected: ')
        assert (refused.journal_status, _filed(d, 'the-opening')) == ('REJECTED', ('REJECTED', 0))

    with desk({100: 100}) as d:
        stop = d.foreign_working_stop(100)
        deferred = await _direct(d, Action.SELL, 100, 'the-close')
        assert str(deferred.error).startswith('RETRYABLE: intent the-close: DEFERRED: ')
        assert (deferred.journal_status, _filed(d, 'the-close')) == ('RETRYABLE', ('RETRYABLE', 0))
        assert d.sent() == []

        # The same close once the shares are free, its hand-over to the broker lost.
        stop.orderStatus.status = 'Cancelled'
        d.server.order_tracker.on_trade(stop)

        async def the_send_is_lost(contract, order):
            raise ConnectionError('socket closed while the order was handed over')

        d.server.client.subscribe_place_order.side_effect = the_send_is_lost
        lost = await _direct(d, Action.SELL, 100, 'the-close')
        assert str(lost.error).startswith('UNKNOWN: intent the-close: ')
        assert (lost.journal_status, _filed(d, 'the-close')) == ('UNKNOWN', ('UNKNOWN', 1))

    for path in ('expressive', 'rpc_expressive'):
        with desk({}) as d:
            async def margin_checks(contract, order):
                raise RuntimeError('probe: a gate input raised')

            monkeypatch.setattr(d.server, 'margin_checks', margin_checks)
            raised = await d.ask(path, 'BUY', 40, 'the-opening')
            assert str(raised.error) == 'REJECTED: intent the-opening: probe: a gate input raised'
            assert (raised.journal_status, _filed(d, 'the-opening')) == ('REJECTED', ('REJECTED', 0))
            assert d.sent() == []


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'rpc_expressive'])
async def test_the_answers_for_an_id_that_already_holds_an_order_state_unknown(path):
    """Three answers say "an order may be working under this id; reconcile":
    another request under an id that holds a reserved order, the same request
    while the journal cannot be asked, and an id the in-memory journal says
    is claimed. Each states UNKNOWN in the field, beside its first word, and
    sends nothing."""
    with desk({100: 100}) as d:
        placed = await d.ask(path, 'SELL', 60, 'the-close')
        assert placed.is_success(), placed.error
        order_id = d.server.server_order_journal().get('the-close')['orders'][0]['orderId']

        # Another request (SELL 40, not 60) under the id that holds the order.
        other = await d.ask(path, 'SELL', 40, 'the-close')
        assert str(other.error) == (
            f'UNKNOWN: intent the-close is already claimed; reconcile reserved broker orders [{order_id}] '
            '(intent ID reused with a different account or payload)')
        assert other.journal_status == 'UNKNOWN' and other.not_submitted is False

        # The same request while the order journal cannot be asked.
        with d.storage(UNREACHABLE):
            unasked = await d.ask(path, 'SELL', 60, 'the-close')
        assert str(unasked.error).startswith(
            'UNKNOWN: intent the-close already reserved a broker order in this process and the order '
            'journal cannot be asked (')
        assert unasked.journal_status == 'UNKNOWN' and getattr(unasked, 'not_submitted', False) is False

        assert d.sent() == [('SELL', 60.0)] and d.cancels == []

    with desk({100: 100}) as d:
        # The journal cannot be asked, and the in-memory journal - where an
        # exit is claimed then - answers that the id is taken (another request
        # under it claimed it there while this one waited for the journal).
        class TakenInMemory(EmergencyOrderJournal):
            def claim(self, intent_id, fingerprint, account):
                return False

        d.server._emergency_order_journal = TakenInMemory()
        with d.storage(UNREACHABLE):
            taken = await d.ask(path, 'SELL', 100, 'the-close')
        assert str(taken.error) == 'UNKNOWN: emergency intent the-close already claimed; reconcile broker orders'
        assert taken.journal_status == 'UNKNOWN' and taken.not_submitted is False
        assert d.sent() == [] and d.cancels == []


@pytest.mark.asyncio
@pytest.mark.parametrize('symbol', ['AUDIT', 'UNKNOWN', 'DEFERRED'])
async def test_the_part_the_server_split_off_as_opening_is_an_opening_whatever_the_position_reads(
        monkeypatch, symbol):
    """The class of the after-hours refusal is stated only for an order the
    server READ as opening. The opening part of a crossing order is one by
    construction (``force_open``): its closing part went out a moment ago, so
    the position still reads 100 long and a read alone would call SELL 50 a
    reduction. Final for its request id, whatever the contract is called."""
    with desk({100: 100}) as d:
        _it_is_after_hours(d, monkeypatch)

        result = await d.server.place_expressive_order(
            _named(symbol), 'SELL', 50, MARKET, force_open=True, client_intent_id='the-opening-part')

        assert not result.is_success() and f'{symbol}: {AFTER_HOURS}' in str(result.error)
        assert d.sent() == []
        assert (result.journal_status, _filed(d, 'the-opening-part')) == ('REJECTED', ('REJECTED', 0))


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['the approve path', 'the direct path'])
@pytest.mark.parametrize('owner', ['orb_wds', 'UNKNOWN', 'DEFERRED'])
async def test_the_gates_refusal_of_the_part_split_off_as_opening_is_final_whatever_its_owner_is_called(path, owner):
    """The class of the gate's refusal is stated only for an order the server
    READ as opening when it classified it - or split off as opening itself
    (``force_open``): the classifier is not asked about that part, and with
    its closing part just placed the position still reads 100 long. Refused
    by a cap that is spent, it is final for its request id, whatever its
    owner is called."""
    with desk({100: 100}) as d:
        _a_strategy_turnover_cap_of_one_dollar(d)

        if path == 'the approve path':
            result = await d.server.place_expressive_order(
                stock(), 'SELL', 50, MARKET, algo_name=owner, force_open=True, client_intent_id='the-opening-part')
        else:
            # As Trader._place_order_simple hands the opening part of a
            # crossing order to the executioner, under a request of its own.
            async def the_opening_part(contract, action, quantity):
                order = d.server.executioner.helper_create_order(
                    contract, action, await d.server.client.get_snapshot(contract), None, quantity, None, True, 0.0,
                    algo_name=owner)
                return await d.server.executioner.place_order(
                    contract_order=order, condition=ExecutorCondition.SANITY_CHECK, position_value_hint=480.0,
                    force_open=True)

            async with d.server.serialized_orders():
                result = await d.server._run_order_intent(
                    'simple', 'the-opening-part', the_opening_part, (stock(), Action.SELL, 50), {})

        assert not result.is_success() and f'daily turnover cap for {owner}:' in str(result.error), result.error
        assert d.sent() == []
        assert (result.journal_status, _filed(d, 'the-opening-part')) == ('REJECTED', ('REJECTED', 0))


@pytest.mark.asyncio
async def test_the_classifier_records_what_its_own_read_said_and_nothing_older():
    """``Trader._classified_as_opening`` after each classification: True only
    for a read that answered a finite position the order does not reduce. A
    reduction, a size that is not a number, a read that failed and an order
    that cannot be judged all leave "not read as opening" - also directly
    after a classification that was."""
    with desk({}) as d:
        def classified(action, quantity, conid=100):
            return (d.server.order_reduces_exposure(Stock('AUDIT', 'SMART', 'USD', conId=conid), action, quantity),
                    d.server._classified_as_opening)

        assert classified('SELL', 100) == (False, True)             # nothing held: SELL 100 opens a short
        d.held[100] = 100
        assert classified('SELL', 100) == (True, False)             # a reduction
        assert classified('BUY', 100) == (False, True)              # adds to the long
        d.held[100] = float('nan')
        assert classified('BUY', 100) == (False, False)             # not a number is not a read
        d.held[100] = 100
        assert classified('BUY', 100) == (False, True)
        assert classified('BUY', 0) == (False, False)               # no order to judge
        assert classified('BUY', 100) == (False, True)
        assert classified('BUY', 100, conid=0) == (False, False)    # no instrument to read

        def unreadable():
            raise RuntimeError('probe: the positions cannot be read')

        assert classified('BUY', 100) == (False, True)
        d.server.get_positions = unreadable
        assert classified('BUY', 100) == (False, False)             # the read failed


@pytest.mark.asyncio
@pytest.mark.parametrize('path', PATHS)
async def test_a_classifier_that_read_nothing_leaves_the_gates_refusal_to_its_words(monkeypatch, path):
    """"Read as opening" is the classifier's own read and nothing older: an
    opening just read as one (BUY 40 from flat, filed final) leaves no trace
    for the next request. That one's classification makes no read of the
    position (the classifier is answered for it here), so the cap's refusal
    states no class and is filed by its words: an owner called UNKNOWN,
    "may be asked again" - as before the class existed."""
    with desk({}) as d:
        _a_strategy_turnover_cap_of_one_dollar(d)
        read = await d.ask(path, 'BUY', 40, 'read-as-opening', owner='UNKNOWN')
        assert not read.is_success() and _filed(d, 'read-as-opening') == ('REJECTED', 0)

        monkeypatch.setattr(d.server, 'order_reduces_exposure', lambda contract, action, quantity: False)
        unread = await d.ask(path, 'BUY', 40, 'not-read', owner='UNKNOWN')

        assert not unread.is_success() and 'daily turnover cap for UNKNOWN:' in str(unread.error)
        assert d.sent() == []
        assert _filed(d, 'not-read') == ('RETRYABLE', 0)


# ---------------------------------------------------------------------------
# Where a status is still read out of an error's text
# ---------------------------------------------------------------------------

# file -> the lines that look for the marker words in a text. Another one
# cannot appear unnoticed: say here what it decides, or state a field.
WORD_READERS = {
    'trader/trading/trading_runtime.py': [
        # _is_transient_refusal: a refusal that states no class
        "return 'UNKNOWN:' in text or 'DEFERRED:' in text",
        # _opening_part_label: the word counts only beside a reserved order
        # (or with no request id in force, where there is no reservation to read)
        "worded_unknown = 'UNKNOWN' in str(error)",
        # _place_and_wait: whether a leg's failure aborts the placement
        "if errors and ('UNKNOWN:' in str(errors[0]) or leg_reason is ExitReason.POSITION_CLASSIFIED):",
        # _place_standalone_order: whether `protect` puts the old stop back
        "restore=not failure.startswith('UNKNOWN'))",
    ],
    'trader/trading/executioner.py': [
        # the chokepoint: whether a failure is handed on as it is or wrapped
        "if 'UNKNOWN:' in str(ex) or 'DEFERRED:' in str(ex):",
    ],
    'trader/sdk.py': [
        # MMR.approve: after the trader's filed status, for a reply that states none
        "if filed == 'UNKNOWN' or ('UNKNOWN:' in str(result.error)",
    ],
}
_READS_A_MARKER = re.compile(r"""['"](UNKNOWN|DEFERRED):?['"]\s+(not\s+)?in\s|startswith\(\s*['"](UNKNOWN|DEFERRED)""")


@pytest.mark.parametrize('module', sorted(WORD_READERS))
def test_the_places_that_read_a_status_out_of_an_errors_text_are_these(module):
    found = [line.strip() for line in (REPO / module).read_text().splitlines()
             if _READS_A_MARKER.search(line) and not line.lstrip().startswith('#')]
    assert found == WORD_READERS[module], (
        f'{module}: the lines that look for UNKNOWN / DEFERRED in a text have changed. An outcome is stated in '
        'a field (SuccessFail.journal_status, refusal_class, not_submitted), not read off a word: list the new '
        'line here with what it decides, or state the field')
