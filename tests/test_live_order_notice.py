"""Which IB order messages say "this order is alive" - ``is_live_order_notice``.

``order_acceptance.classify`` reads the warning marker on a just-placed
protective order with this function. A message it answers True for is not a
rejection: the order has no verdict yet and MMR goes on waiting for IB's
status. A message it answers False for, on an order that never worked, IS a
rejection: MMR cancels the replacement (through the restore) and puts the
displaced stop back. So a wrong True reports a dead order as placed, and a
wrong False removes a live one (BUG-43: 10349 and the 399 "held until the
venue opens" notice were False, and so were 404, 481, 10233, 131 and 10018
until the owner decided on 2026-12-13 that they are notices - decision 48).

The rule is written out in this file, not imported from the module, so that a
change to the module's tables cannot rewrite the expectation with it.
"""
import logging
from decimal import Decimal

import pytest
from hypothesis import example, given, settings, strategies as st

from trader.listeners import ib_informational
from trader.listeners.ib_informational import ib_log_level, is_live_order_notice

NEEDLE = 'will not be placed at the exchange until'
ODD = 'IdealPro minimum and will be routed as an odd lot order'
ODD_AS_LOGGED = 'Order Message:\nBUY 20K AUD.USD Forex\nWarning: Your order size is below the AUD 25000 IdealPro minimum and will be routed as an odd lot order.'
# As IB sent it on 2026-11-14 (a bracket placed on a Saturday) ...
HELD = ('Order Message:\nBUY 1 AIG NYSE\nWarning: Your order will not be placed at the '
        'exchange until 2026-11-16 04:00:00 US/Eastern')
# ... and as ib_async logs it on the Trade (the text order_acceptance reads).
HELD_AS_LOGGED = f'Warning 399, reqId 101: {HELD}'
OUTSIDE_RTH = ("Order Event Warning:Attribute 'Outside Regular Trading Hours' is ignored based on the "
               'order type and destination.')
TIF_PRESET = 'Info 10349: Order TIF was set to DAY based on order preset.'
ALREADY_CANCELLED = 'OrderId 2476 that needs to be cancelled cannot be cancelled, state: Cancelled.'

# Decision 48 (2026-12-13): "404, 481, 10233, 131, 10018 are notices; 110 and
# 321 stay rejections when the order never worked; 105, 329, 434, 492 and
# other 399 texts keep today's verdict". Each of the five with IBKR's own
# text for it (as ib_async's wrapper quotes it): the order is held or was
# adjusted, not refused.
DECIDED_NOTICES = {
    404: 'Shares for this order are not immediately available for short sale. The order will be held while '
         'we attempt to locate the shares.',
    481: 'Order size was reduced.',
    10233: 'Defaults were inherited from CASH preset during the creation of this order.',
    131: 'The sweep-to-fill flag and display size are only valid for US stocks routed through SMART, and '
         'will be ignored.',
    10018: 'Orders use EV warning.',
}
# The warning codes of ib_async that the decision names and leaves as they are.
KEPT_AS_TODAY = (105, 329, 434, 492)

TEXTS = ('', 'x', HELD, HELD_AS_LOGGED, OUTSIDE_RTH, TIF_PRESET, ALREADY_CANCELLED,
         'Order Message: something IB has never been seen to say',
         'API scanner subscription cancelled: 1054', 'No scanner subscription found for ticker id:1053')


def _the_rule(code: int, message: str) -> bool:
    """The whole rule: the 2100-2199 range, 2109 and 10349, the five notices
    of decision 48 whatever their text, and 399 carrying the hold text or that
    of an odd lot in a currency pair (2026-12-27: twelve orders drew it on the
    paper gateway, and every one filled or worked). Nothing else is known to be
    a notice."""
    return (2100 <= code < 2200 or code in (2109, 10349) or code in (131, 404, 481, 10018, 10233)
            or (code == 399 and (NEEDLE in message or ODD in message)))


class TestTheTable:
    @pytest.mark.parametrize('code, notice', [(2099, False), (2100, True), (2199, True), (2200, False)])
    @pytest.mark.parametrize('text', TEXTS)
    def test_the_warning_range_is_2100_to_2199_whatever_the_text(self, code, notice, text):
        # ... the hold text included: outside the range the text alone makes nothing a notice.
        assert is_live_order_notice(code, text) is notice

    @pytest.mark.parametrize('code', [2109, 10349])
    @pytest.mark.parametrize('text', TEXTS)
    def test_the_two_informational_order_codes_are_notices_whatever_the_text(self, code, text):
        assert is_live_order_notice(code, text) is True
        assert is_live_order_notice(code) is True                   # the message is optional

    @pytest.mark.parametrize('text', [
        HELD, HELD_AS_LOGGED, NEEDLE, f'x {NEEDLE} y', ODD, ODD_AS_LOGGED,
        # lower-case "your", as the gateway also writes it
        'Order Message:\nSELL 100 AAPL NASDAQ.NMS\nWarning: your order will not be placed at the exchange until '
        '2026-12-10 09:30:00 US/Eastern'])
    def test_399_with_the_hold_text_is_a_notice(self, text):
        assert is_live_order_notice(399, text) is True

    @pytest.mark.parametrize('text', [
        '', 'x', 'Order Message: something IB has never been seen to say', OUTSIDE_RTH, TIF_PRESET,
        'your order size is below the minimum and will be routed as an odd lot order',          # of a share: nobody has seen what that does
        NEEDLE.upper(), NEEDLE.replace(' ', ''), NEEDLE[:-1], NEEDLE[1:], 'will not be placed at the exchange',
        'Order Message:\nBUY 1 AIG NYSE\nWarning: Your order will be placed at the exchange at 04:00:00'])
    def test_399_with_any_other_text_is_not(self, text):
        assert is_live_order_notice(399, text) is False

    def test_399_without_a_text_is_not(self):
        assert is_live_order_notice(399) is False
        assert is_live_order_notice(399, None) is False

    @pytest.mark.parametrize('code', sorted(DECIDED_NOTICES))
    @pytest.mark.parametrize('text', [*TEXTS, *DECIDED_NOTICES.values()])
    def test_the_five_notices_of_decision_48_are_notices_whatever_the_text(self, code, text):
        # 404: held while shares are located; 481: the size was reduced; 10233: a preset default was
        # applied; 131: an attribute was ignored; 10018: a pricing warning. IB took the order.
        assert is_live_order_notice(code, text) is True
        assert is_live_order_notice(code) is True                   # the message is optional
        assert is_live_order_notice(code, None) is True

    def test_the_five_are_the_five_the_owner_named(self):
        assert sorted(DECIDED_NOTICES) == [131, 404, 481, 10018, 10233]
        assert not set(DECIDED_NOTICES) & {110, 321, 399, *KEPT_AS_TODAY}

    @pytest.mark.parametrize('code', [
        110, 321,                                   # refuse the request they name: ib_async ends a new order for them
        104, 135, 201, 10052, 10327,                # rejections
        *KEPT_AS_TODAY,                             # warnings ib_async keeps live: "keep today's verdict" (decision 48)
        165, 10090, 10091, 10167,                   # on ib_async's warning list, about data: no decision names them
        130, 132, 403, 405, 480, 482, 10017, 10019, 10232, 10234,     # the neighbours of the five
        -131, -404, -481, -10018, -10233, 1310, 4040, 4810, 100180, 102330,
        398, 400, 0, -1, 1, 1100, 1101, 1102])
    @pytest.mark.parametrize('text', [*TEXTS, *DECIDED_NOTICES.values()])
    def test_no_other_code_is_a_notice_even_with_the_hold_text(self, code, text):
        # ... nor with the text of one of the five: a CODE was decided, not a wording.
        assert is_live_order_notice(code, text) is False

    @pytest.mark.parametrize('code, text', [
        (202, 'Order Canceled - reason:'), (202, HELD), (202, ''),
        (10148, ALREADY_CANCELLED), (10148, 'cannot be cancelled, state: Filled.'), (10148, HELD),
        (162, 'Historical Market Data Service error message:API scanner subscription cancelled: 1054'),
        (365, 'No scanner subscription found for ticker id:1053'),
        (10089, 'Requested market data requires additional subscription for API.'),
        (310, "Can't find the subscribed market depth"),
    ])
    def test_a_code_outside_the_rule_is_not_a_notice_however_it_is_logged(self, code, text):
        assert is_live_order_notice(code, text) is False

    @pytest.mark.parametrize('code, text, level', [
        (202, 'Order Canceled - reason:', logging.DEBUG),
        (10148, ALREADY_CANCELLED, logging.INFO),
        (10148, 'OrderId 7 that needs to be cancelled cannot be cancelled, state: PendingCancel.', logging.INFO),
        (162, 'Historical Market Data Service error message:API scanner subscription cancelled: 1054', logging.INFO),
        (365, 'No scanner subscription found for ticker id:1053', logging.INFO),
        (10089, 'Requested market data requires additional subscription for API.', logging.WARNING),
    ])
    def test_quiet_in_the_log_does_not_make_a_notice(self, code, text, level):
        # 202 confirms a cancel and 10148 "state: Cancelled" answers a second
        # one: both are logged below ERROR and neither says an order is alive.
        # This is why the function is not `ib_log_level(...) < ERROR`.
        assert ib_log_level(code, text) == level < logging.ERROR
        assert is_live_order_notice(code, text) is False

    @pytest.mark.parametrize('code', sorted(DECIDED_NOTICES))
    @pytest.mark.parametrize('text', ['', 'x', HELD, 'anything'])
    def test_each_of_the_five_is_logged_at_warning(self, code, text):
        # Not ERROR: a notice about a live order is not a failure (the rule
        # test_nothing_mmr_logs_as_a_failure_is_called_a_notice, below).
        # Not INFO or DEBUG either: "held" and "size reduced" on a protective
        # order have to be seen, and that line is their only trace.
        assert ib_log_level(code, text) == logging.WARNING
        assert ib_log_level(code, DECIDED_NOTICES[code]) == logging.WARNING
        assert ib_log_level(code) == logging.WARNING

    @pytest.mark.parametrize('code', [110, 321, *KEPT_AS_TODAY, 201, 135, 10052, 10327])
    @pytest.mark.parametrize('text', ['', 'x', HELD, *DECIDED_NOTICES.values()])
    def test_the_codes_the_decision_leaves_alone_are_logged_as_a_failure_as_before(self, code, text):
        # "keep today's verdict" - and today's level, whatever the text.
        assert ib_log_level(code, text) == logging.ERROR


class _SomethingElse:
    """A value that is neither a number nor text. Its repr is fixed: a bare
    ``object()`` prints its address, and a test id that changes from run to
    run cannot be selected again by name."""

    def __repr__(self):
        return '<something else>'


class TestACodeThatIsNotANumber:
    @pytest.mark.parametrize('code', [
        None, '', 'abc', 'Warning', '21o9', ' ', (), [], {}, [2109], (2109,), {2109}, _SomethingElse(),
        float('nan'), float('inf'), float('-inf'), 2109j, b'abc'], ids=repr)
    @pytest.mark.parametrize('text', ['', HELD])
    def test_it_is_not_a_notice_and_nothing_is_raised(self, code, text):
        assert is_live_order_notice(code, text) is False

    # Named by hand. An ids= callable whose result holds a backslash (repr of
    # the multi-line hold text) is escaped once more at every later collection
    # in the same process, so such a case could not be selected again by id.
    @pytest.mark.parametrize('code, text, notice', [
        pytest.param('2109', '', True, id='text 2109'),
        pytest.param(' 10349 ', '', True, id='text 10349 in spaces'),
        pytest.param('399', HELD, True, id='text 399, hold text'),
        pytest.param('399', 'x', False, id='text 399, another text'),
        pytest.param('2200', HELD, False, id='text 2200, hold text'),
        pytest.param(2109.0, '', True, id='float 2109.0'),
        pytest.param(Decimal('10349'), '', True, id='Decimal 10349'),
        pytest.param(399.0, HELD, True, id='float 399.0, hold text'),
        pytest.param(Decimal('2099'), HELD, False, id='Decimal 2099, hold text'),
        pytest.param(True, HELD, False, id='True, hold text'),
        pytest.param(False, HELD, False, id='False, hold text'),
        pytest.param('404', '', True, id='text 404'),
        pytest.param(' 131 ', '', True, id='text 131 in spaces'),
        pytest.param(481.0, '', True, id='float 481.0'),
        pytest.param(Decimal('10233'), '', True, id='Decimal 10233'),
        pytest.param('10018', HELD, True, id='text 10018, hold text'),
        pytest.param('4o4', '', False, id='text 4o4'),
        pytest.param(Decimal('405'), HELD, False, id='Decimal 405, hold text')])
    def test_a_number_written_another_way_is_read_as_the_number(self, code, text, notice):
        # ib_async carries an int. The reader this replaced (order_acceptance._is_informational)
        # read the code with int() as well, so nothing it called a notice stops being one.
        assert is_live_order_notice(code, text) is notice

    @pytest.mark.parametrize('message', [None, 0, 12345, 3.5, _SomethingElse(), (), [NEEDLE], b''], ids=repr)
    def test_a_message_that_is_not_text_is_read_without_raising(self, message):
        assert is_live_order_notice(2109, message) is True
        assert is_live_order_notice(10349, message) is True
        assert all(is_live_order_notice(code, message) is True for code in DECIDED_NOTICES)
        assert is_live_order_notice(201, message) is False
        assert is_live_order_notice(399, message) is (NEEDLE in str(message or ''))


_CODE = st.one_of(
    st.sampled_from([0, 104, 110, 201, 202, 321, 398, 399, 400, 404, 481, 2099, 2100, 2101, 2109, 2150, 2198,
                     2199, 2200, 10148, 10233, 10348, 10349, 10350,
                     # the two of the five the list above lacked, the neighbours of all five, and the
                     # warning codes decision 48 leaves as they are
                     131, 10018, 130, 132, 403, 405, 480, 482, 10017, 10019, 10232, 10234, 105, 329, 434, 492]),
    st.integers(min_value=-100_000, max_value=100_000))
_TEXT = st.one_of(
    st.sampled_from(TEXTS),
    st.text(max_size=30),
    st.builds(lambda before, after: before + NEEDLE + after, st.text(max_size=20), st.text(max_size=20)),
    st.builds(lambda cut: NEEDLE[:cut], st.integers(min_value=0, max_value=len(NEEDLE) - 1)))


class TestOverEveryCodeAndText:
    @settings(max_examples=2000, deadline=None)
    @given(code=_CODE, text=_TEXT)
    def test_it_is_exactly_the_rule(self, code, text):
        answer = is_live_order_notice(code, text)
        assert type(answer) is bool
        assert answer is _the_rule(code, text)

    @settings(max_examples=2000, deadline=None)
    @example(code=404, text='')
    @example(code=481, text='Order size was reduced.')
    @example(code=10233, text=HELD)
    @example(code=131, text='x')
    @example(code=10018, text='')
    @given(code=_CODE, text=_TEXT)
    def test_nothing_mmr_logs_as_a_failure_is_called_a_notice(self, code, text):
        # One direction only: quiet in the log does not make a notice (above).
        if is_live_order_notice(code, text):
            assert ib_log_level(code, text) < logging.ERROR

    def test_every_integer_from_zero_to_twelve_thousand(self):
        # The whole range IB's order codes live in, with and without the hold text.
        for code in range(0, 12_001):
            assert is_live_order_notice(code, '') is _the_rule(code, ''), code
            assert is_live_order_notice(code, HELD) is _the_rule(code, HELD), code
        notices = [code for code in range(0, 12_001) if is_live_order_notice(code, HELD)]
        assert notices == [131, 399, 404, 481, *range(2100, 2200), 10018, 10233, 10349]
        # ... and with no text, or the text of one of the five, 399 is not among them
        for text in ('', *DECIDED_NOTICES.values()):
            notices = [code for code in range(0, 12_001) if is_live_order_notice(code, text)]
            assert notices == [131, 404, 481, *range(2100, 2200), 10018, 10233, 10349], text

    def test_no_notice_from_zero_to_twelve_thousand_is_logged_as_a_failure(self):
        # The rule of the property above, over every code instead of a sample
        # of them: what MMR calls a notice about a live order it never logs at
        # ERROR (errors_<ts>.log is what the health monitor escalates).
        for code in range(0, 12_001):
            for text in ('', HELD, 'x'):
                if is_live_order_notice(code, text):
                    assert ib_log_level(code, text) < logging.ERROR, (code, text)
        # and what each of them IS logged at, written out
        levels = {code: ib_log_level(code, HELD) for code in range(0, 12_001) if is_live_order_notice(code, HELD)}
        assert {code: level for code, level in levels.items() if not 2100 <= code < 2200} == {
            131: logging.WARNING, 399: logging.WARNING, 404: logging.WARNING, 481: logging.WARNING,
            10018: logging.WARNING, 10233: logging.WARNING, 10349: logging.INFO}


class TestTheTablesItReads:
    def test_they_hold_what_this_file_says(self):
        # A code added to either table stops being a rejection of a just-placed
        # protective order (and a displaced stop is then not put back for it).
        # That has to be decided, not inherited from a logging change: state
        # the new member here and in _the_rule, with what the order does.
        assert ib_informational.INFO_CODES == {2109, 10349}
        assert ib_informational._WARNING_MESSAGES == ((399, NEEDLE), (399, ODD))
        # Decision 48, and nothing beside it: 110 and 321 stay rejections of an order that never
        # worked; 105, 329, 434, 492 keep the verdict they had.
        assert ib_informational.LIVE_ORDER_NOTICE_CODES == {131, 404, 481, 10018, 10233}
        assert type(ib_informational.LIVE_ORDER_NOTICE_CODES) is frozenset

    def test_every_member_of_the_tables_is_a_notice(self):
        for code in ib_informational.INFO_CODES:
            assert is_live_order_notice(code, '') is True
        for code in ib_informational.LIVE_ORDER_NOTICE_CODES:
            assert is_live_order_notice(code, '') is True
            assert is_live_order_notice(code, HELD) is True
        for code, needle in ib_informational._WARNING_MESSAGES:
            assert is_live_order_notice(code, f'... {needle} ...') is True
            assert is_live_order_notice(code, '') is False

    def test_every_notice_is_a_code_ib_async_keeps_an_order_alive_for(self):
        # ib_async ends a NEW order for 110 / 321 and for every code outside
        # its warning list; a notice must be none of those, or MMR would wait
        # on an order the library has already ended.
        import ib_async.wrapper as wrapper
        for code in (399, 2109, 10349, 2100, 2199, 131, 404, 481, 10018, 10233):
            assert is_live_order_notice(code, HELD) is True
            assert code in wrapper._WARNING_CODES or 2100 <= code < 2200
            assert code not in wrapper._REFUSED_REQUEST_CODES
            assert code not in wrapper._ENDS_UNMODIFIED_ORDER_CODES and code not in wrapper._REFUSED_CANCEL_CODES

    def test_every_code_on_a_table_of_the_module_is_one_ib_async_keeps_an_order_alive_for(self):
        # The same, read from the module's own tables: a code added to one of
        # them that ib_async ENDS a new order for (110, 321, 201, ...) fails
        # here whatever the list above says.
        import ib_async.wrapper as wrapper
        on_a_table = (set(ib_informational.INFO_CODES) | set(ib_informational.LIVE_ORDER_NOTICE_CODES)
                      | {code for code, _ in ib_informational._WARNING_MESSAGES})
        assert on_a_table == {131, 399, 404, 481, 2109, 10018, 10233, 10349}
        for code in on_a_table:
            assert code in wrapper._WARNING_CODES or 2100 <= code < 2200, code
            assert code not in wrapper._REFUSED_REQUEST_CODES, code
            assert code not in wrapper._ENDS_UNMODIFIED_ORDER_CODES and code not in wrapper._REFUSED_CANCEL_CODES, code
