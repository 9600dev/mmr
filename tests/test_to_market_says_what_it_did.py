"""`mmr to-market N` says what it did (BUG-233).

The command printed one line - "Order #N converted to market", or "to-market
failed: <error>" - and nothing else of the reply. So the operator was not
told which working exits the replacement cancelled to make room (the service
names them in the reply's ``warnings`` and the SDK hands the reply on), nor,
when the replacement crossed the position and only its closing part was
placed, the number of the order that IS working. Example: 50 held, the
operator's stop for 30 working, a resting sell limit for 70, opens need an
approved proposal; `to-market` of the limit cancels the stop, sells 50 at
market and printed only that the opening part was refused.

WHAT IS BUILT, and held here: the command line prints the reply's "replaced"
lines and notes on a success, and for a failed reply that still placed
something the order number(s) of the closing part and one line per cancelled
exit - what `mmr sell` prints for the same reply. Under --json the output
stays one document. A reply that carries none of it prints what it printed.

WHAT IS NOT, and pinned here as strict expected failures: the SDK half -
``MMR.to_market`` naming, in the reply's notes, the attached orders it does
not carry over (a trailing stop, a take-profit) - and the words of decision
196 (a failed reply instead of a raised error when the cancel or the
placement raises). Both need new statements in ``MMR.to_market``, and
tests/test_to_market_ended_orders.py holds that method, statement for
statement, to its text before decision 39 plus two statements
(``test_the_frozen_copy_differs_from_the_method_only_where_the_repair_is``).
"""
import datetime as dt
import json
import logging

import pytest

from command_harness import a_wide_screen, no_role_and_no_key, run_cli
from gate_harness import GateClock
from staged_broker import audit, other
from test_to_market_at_the_broker import Desk
from test_to_market_machine import AMD, SHOP, Floor, _sent
from trader.common.reactivex import SuccessFail

SDK_HALF = ('BUG-233, the SDK half (not built): MMR.to_market names no attached order it does not carry over. '
            'It needs new statements in MMR.to_market, which '
            'tests/test_to_market_ended_orders.py::test_the_frozen_copy_differs_from_the_method_only_where_the_repair_is '
            'holds to its text before decision 39 plus two statements')
WORDS_196 = ('BUG-431 / decision 196, the words for `to-market` (not built): a cancel or a placement that raises '
             'leaves MMR.to_market as a raised error, not a failed reply. Same obstacle as the SDK half of BUG-233')

STOP_LINE = 'cancelled working STP SELL 30 AUDIT stop 8.25 (order 1) — reducing orders may not exceed the position'
PARTIAL_ERROR = ('PARTIAL: flip split: reduction 50 submitted, but the opening remainder of 20 was refused: '
                 'opening exposure requires an approved proposal matching this exact order')


@pytest.fixture(autouse=True)
def _an_operators_shell():
    with no_role_and_no_key():
        yield


class _Sdk:
    """Stands where the SDK stands in the dispatcher: `to-market` asks it one
    thing and prints the answer."""

    def __init__(self, reply):
        self.reply, self.asked = reply, []

    def to_market(self, order_id):
        self.asked.append(order_id)
        return self.reply


def _partial(warnings=(STOP_LINE,)):
    reply = SuccessFail.fail(error=PARTIAL_ERROR)
    reply.obj = {'reduction': {'status': 'SUBMITTED', 'quantity': 50.0, 'order_ids': [3]},
                 'opening': {'status': 'REJECTED', 'quantity': 20.0, 'error': 'opening exposure requires ...'}}
    reply.warnings = list(warnings)
    return reply


def _converted(warnings=(), notes=None):
    reply = SuccessFail.success(obj=[])
    reply.warnings = list(warnings)
    if notes is not None:
        reply.notes = list(notes)
    return reply


def _typed(reply, capsys, *, json_mode):
    sdk = _Sdk(reply)
    with a_wide_screen():
        run_cli(sdk, ['to-market', 36], json_mode=json_mode)
    assert sdk.asked == [36]
    return capsys.readouterr().out


# ---------------------------------------------------------------------------
# what the command line prints
# ---------------------------------------------------------------------------

class TestAFailedReplyThatStillPlacedSomething:

    def test_the_screen_names_the_working_reduction_and_the_cancelled_exit(self, capsys):
        said = _typed(_partial(), capsys, json_mode=False).splitlines()

        assert said[0] == f'to-market failed: {PARTIAL_ERROR}'
        assert said[1:] == ['  reduction order(s) working: [3]', f'  replaced: {STOP_LINE}']

    def test_under_json_it_is_one_document_that_lists_both(self, capsys):
        out = _typed(_partial(), capsys, json_mode=True)

        said = json.loads(out)                                  # one document: anything more does not parse
        assert said['success'] is False
        assert said['reduction_order_ids'] == [3] and said['replaced'] == [STOP_LINE]
        assert said['message'].startswith(f'to-market failed: {PARTIAL_ERROR}')
        assert STOP_LINE in said['message'] and 'reduction order(s) working: [3]' in said['message']

    def test_a_reduction_that_displaced_nothing_still_names_its_order(self, capsys):
        said = _typed(_partial(warnings=()), capsys, json_mode=False).splitlines()
        assert said == [f'to-market failed: {PARTIAL_ERROR}', '  reduction order(s) working: [3]']

    def test_a_server_line_in_brackets_is_printed_as_text(self, capsys):
        """The lines are the server's words; read as console markup a "[/...]"
        ended the command in a traceback (see ``_print_words``)."""
        line = 'cancelled working STP [/tmp/x] SELL 30 (order 1)'
        said = _typed(_partial(warnings=(line,)), capsys, json_mode=False)
        assert f'  replaced: {line}' in said.splitlines()


class TestASuccess:

    def test_the_screen_prints_the_exit_the_replacement_cancelled(self, capsys):
        said = _typed(_converted(warnings=(STOP_LINE,)), capsys, json_mode=False).splitlines()
        assert said == ['Order #36 converted to market', f'  replaced: {STOP_LINE}']

    def test_under_json_the_message_carries_it_in_one_document(self, capsys):
        said = json.loads(_typed(_converted(warnings=(STOP_LINE,)), capsys, json_mode=True))
        assert said['success'] is True and said['replaced'] == [STOP_LINE]
        assert said['message'] == f'Order #36 converted to market; replaced: {STOP_LINE}'
        assert 'reduction_order_ids' not in said and 'notes' not in said

    def test_a_note_on_the_reply_is_printed_as_a_note_of_its_own(self, capsys):
        note = 'the trailing stop #37 was not carried over: the new position has NO STOP'
        screen = _typed(_converted(notes=[note]), capsys, json_mode=False).splitlines()
        document = json.loads(_typed(_converted(notes=[note]), capsys, json_mode=True))

        assert screen == ['Order #36 converted to market', f'  note: {note}']
        assert document['notes'] == [note] and 'replaced' not in document
        assert document['message'] == f'Order #36 converted to market; note: {note}'


class TestAReplyThatCarriesNothingMorePrintsWhatItPrinted:
    """Byte for byte: the first three pass before the change and after it."""

    def test_a_plain_success(self, capsys):
        assert _typed(_converted(), capsys, json_mode=False) == 'Order #36 converted to market\n'
        assert json.loads(_typed(_converted(), capsys, json_mode=True)) == {
            'success': True, 'message': 'Order #36 converted to market'}

    def test_a_plain_failure(self, capsys):
        reply = SuccessFail.fail(error='Order #36 not found')
        assert _typed(reply, capsys, json_mode=False) == 'to-market failed: Order #36 not found\n'
        assert json.loads(_typed(reply, capsys, json_mode=True)) == {
            'success': False, 'message': 'to-market failed: Order #36 not found'}

    def test_a_failure_that_placed_nothing_lists_nothing(self, capsys):
        """As `sell`: the lines of a reply are printed for an order that went
        out. The server appends what a failed placement cancelled to the
        error itself."""
        reply = SuccessFail.fail(error='the broker did not accept the order')
        reply.warnings = [STOP_LINE]
        assert _typed(reply, capsys, json_mode=False) == 'to-market failed: the broker did not accept the order\n'
        assert json.loads(_typed(reply, capsys, json_mode=True)) == {
            'success': False, 'message': 'to-market failed: the broker did not accept the order'}

    def test_a_failure_sets_the_exit_code_with_and_without_lines(self):
        import trader.mmr_cli as cli
        for reply in (SuccessFail.fail(error='Order #36 not found'), _partial()):
            for json_mode in (False, True):
                saved = (cli._json_mode, cli._exit_code)
                cli._json_mode, cli._exit_code = json_mode, 0
                try:
                    cli._print_to_market_result(36, reply)
                    assert cli._exit_code == 1
                finally:
                    cli._json_mode, cli._exit_code = saved


# ---------------------------------------------------------------------------
# through the real SDK and the real trader
# ---------------------------------------------------------------------------

@pytest.mark.usefixtures('_quiet')
def test_the_operator_reads_the_cancelled_stop_and_the_working_order_on_the_command_line(
        tmp_path, monkeypatch, capsys):
    """50 held (of 100 when the orders were placed), the operator's stop for
    30 working, a resting SELL limit for 70, opens need an approved proposal.
    `mmr --json to-market 2`: the stop is cancelled, 50 go out at market, the
    opening 20 is refused - and the answer says all three."""
    GateClock(dt.datetime(2026, 12, 8, 10, 30)).install(monkeypatch)
    desk = Desk(tmp_path, held=100)
    try:
        stop = desk.stop(audit(), 'SELL', 30, 8.25)
        limit = desk.rest(audit(), 'SELL', 70, 10.5)
        desk.broker.hold(audit(), 50)
        desk.approval_required()
        capsys.readouterr()

        run_cli(desk.sdk, ['to-market', limit])

        # The stack logs to the console in this harness: the command's document is the line that is one.
        (document,) = [line for line in capsys.readouterr().out.splitlines() if line.startswith('{"success"')]
        said = json.loads(document)
        reduction = desk.broker.sent[-1]
        assert (reduction.action, reduction.quantity, reduction.order_type) == ('SELL', 50.0, 'MKT')
        assert said['success'] is False and said['message'].startswith('to-market failed: PARTIAL: flip split')
        assert said['reduction_order_ids'] == [reduction.order_id]
        assert len(said['replaced']) == 1 and f'(order {stop})' in said['replaced'][0]
        assert 'STP SELL 30' in said['replaced'][0]
    finally:
        desk.stack.close()


# ---------------------------------------------------------------------------
# the SDK half: pinned, not built
# ---------------------------------------------------------------------------

@pytest.fixture
def _quiet():
    logging.disable(logging.CRITICAL)
    yield
    logging.disable(logging.NOTSET)


def _notes(reply):
    return [str(note) for note in (getattr(reply, 'notes', None) or [])]


@pytest.mark.usefixtures('_quiet')
class TestTheLegsThatAreNotCarriedOver:

    @pytest.mark.xfail(strict=True, reason=SDK_HALF)
    def test_a_trailing_stop_is_named_in_a_note(self):
        """A resting BUY limit with a trailing-stop child: one BUY at market,
        no legs, success - and the new position has no stop."""
        floor = Floor({AMD.conId: 0, SHOP.conId: 200})
        entry = floor.rest('BUY', 40)
        trail = floor.rest('SELL', 40, order_type='TRAIL', parent=entry.order_id)

        reply = floor.to_market(entry, script=[('end', 'Cancelled', 'reported')])

        assert reply.is_success() and _sent(floor) == [('BUY', 40, 'MARKET', AMD.conId)]
        assert floor.replacements[0][1].spec['exit_type'] == 'NONE'
        assert any(str(trail.order_id) in note and 'NO STOP' in note for note in _notes(reply)), _notes(reply)
        assert list(reply.warnings) == [], 'a leg that is not carried over is not an exit cancelled to make room'

    @pytest.mark.xfail(strict=True, reason=SDK_HALF)
    def test_the_take_profit_of_a_bracket_is_named_in_a_note(self):
        """A BUY limit with a bracket: BUY at market with the stop, and the
        take-profit is gone."""
        floor = Floor({AMD.conId: 0, SHOP.conId: 200})
        entry = floor.rest('BUY', 40)
        take_profit = floor.rest('SELL', 40, order_type='LMT', parent=entry.order_id)
        floor.rest('SELL', 40, order_type='STP', parent=entry.order_id, stop=75)

        reply = floor.to_market(entry, script=[('end', 'Cancelled', 'reported')])

        assert reply.is_success()
        assert floor.replacements[0][1].spec['stop_loss_price'] == 75.0
        assert any(str(take_profit.order_id) in note and 'take-profit' in note for note in _notes(reply)), _notes(reply)

    def test_control_a_plain_stop_is_carried_over_and_carries_no_note(self):
        floor = Floor({AMD.conId: 0, SHOP.conId: 200})
        entry = floor.rest('BUY', 40)
        floor.rest('SELL', 40, order_type='STP', parent=entry.order_id, stop=75)

        reply = floor.to_market(entry, script=[('end', 'Cancelled', 'reported')])

        assert reply.is_success() and floor.replacements[0][1].spec['stop_loss_price'] == 75.0
        assert _notes(reply) == []

    def test_control_a_conversion_of_an_exit_carries_no_note(self):
        floor = Floor({AMD.conId: 50, SHOP.conId: 200})
        order = floor.rest('SELL', 50)

        reply = floor.to_market(order, script=[('end', 'Cancelled', 'reported')])

        assert reply.is_success() and _sent(floor) == [('SELL', 50, 'MARKET', AMD.conId)]
        assert _notes(reply) == []


@pytest.mark.usefixtures('_quiet')
class TestACancelOrAPlacementThatRaises:

    @pytest.mark.xfail(strict=True, raises=ConnectionError, reason=WORDS_196)
    def test_a_cancel_that_raises_is_a_failed_reply_and_nothing_is_placed(self):
        floor = Floor({AMD.conId: 50, SHOP.conId: 200})
        order = floor.rest('SELL', 50)

        def not_connected(order_id):
            raise ConnectionError(f'order {order_id} was NOT cancelled: trader_service is not connected to IB; '
                                  f'nothing was sent')
        floor.cancel_order = not_connected

        reply = floor.to_market(order)

        assert not reply.is_success() and floor.replacements == []
        assert f'order {order.order_id} was NOT cancelled' in reply.error and 'nothing was placed' in reply.error

    @pytest.mark.xfail(strict=True, raises=TimeoutError, reason=WORDS_196)
    def test_a_placement_that_raises_after_a_confirmed_cancel_names_the_cancelled_order(self):
        floor = Floor({AMD.conId: 50, SHOP.conId: 200})
        order = floor.rest('SELL', 50)

        def no_reply(*args, **kwargs):
            raise TimeoutError('place_expressive_order timed out')
        floor.place_expressive_order = no_reply

        reply = floor.to_market(order, script=[('end', 'Cancelled', 'reported')])

        assert not reply.is_success() and not reply.not_submitted
        assert f'{order.order_id} was cancelled' in reply.error and 'MAY have been placed' in reply.error
