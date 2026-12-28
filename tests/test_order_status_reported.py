"""What status an order response shows (found live 2026-11-16).

Every MARKET / STOP order carries the outside-regular-hours attribute; IB
answers with warning 2109 and ib_async sets the trade's local status to
'ValidationError' for the moment the CLI reads it. `buy`, `sell` and `close`
therefore answered `"status": "ValidationError"` beside `"success": true` for
orders IB had accepted and filled.
"""
from __future__ import annotations

import datetime as dt
import json
from types import SimpleNamespace

import pytest

import trader.mmr_cli as cli
from trader.common.reactivex import SuccessFail
from trader.listeners.ib_informational import ORDER_WARNING_STATUS, order_status_and_warnings

NOW = dt.datetime(2026, 11, 16, 20, 15, tzinfo=dt.timezone.utc)
OUTSIDE_RTH = ("Warning 2109, reqId 2467: Order Event Warning:Attribute 'Outside Regular Trading Hours' is "
               "ignored based on the order type and destination. PlaceOrder is now being processed.")
TIF_PRESET = 'Warning 10349, reqId 2467: Order TIF was set to DAY based on order preset.'
MISSING_EXCHANGE = 'Warning 321, reqId 1073: Error validating request.-\'bN\' : cause - Missing order exchange'


def _entry(status, message='', code=0):
    return SimpleNamespace(time=NOW, status=status, message=message, errorCode=code)


def _trade(status, *log, order_id=2467):
    return SimpleNamespace(order=SimpleNamespace(orderId=order_id), orderStatus=SimpleNamespace(status=status),
                           log=list(log))


def test_the_marker_is_ib_asyncs():
    from ib_async.order import OrderStatus
    assert ORDER_WARNING_STATUS == OrderStatus.ValidationError == 'ValidationError'


def test_an_order_accepted_with_an_informational_notice_shows_its_broker_status():
    trade = _trade('ValidationError', _entry('PendingSubmit'), _entry('PreSubmitted'),
                   _entry('ValidationError', OUTSIDE_RTH, 2109))
    assert order_status_and_warnings(trade) == ('PreSubmitted', [OUTSIDE_RTH])


def test_with_no_broker_status_yet_it_is_pending_submission():
    trade = _trade('ValidationError', _entry('ValidationError', OUTSIDE_RTH, 2109))
    assert order_status_and_warnings(trade) == ('PendingSubmit', [OUTSIDE_RTH])


def test_several_informational_notices_are_all_carried():
    trade = _trade('ValidationError', _entry('PendingSubmit'), _entry('ValidationError', TIF_PRESET, 10349),
                   _entry('ValidationError', OUTSIDE_RTH, 2109))
    assert order_status_and_warnings(trade) == ('PendingSubmit', [TIF_PRESET, OUTSIDE_RTH])


def test_a_real_validation_failure_keeps_the_marker():
    """2026-11-05: a TRAIL with a blank exchange came back 321 and the order
    was dead; ib_async files that as a "warning" too. It must not read as
    PreSubmitted."""
    trade = _trade('ValidationError', _entry('PendingSubmit'), _entry('ValidationError', MISSING_EXCHANGE, 321))
    assert order_status_and_warnings(trade) == ('ValidationError', [MISSING_EXCHANGE])


def test_one_real_failure_among_notices_keeps_the_marker():
    trade = _trade('ValidationError', _entry('PendingSubmit'), _entry('ValidationError', OUTSIDE_RTH, 2109),
                   _entry('ValidationError', MISSING_EXCHANGE, 321))
    assert order_status_and_warnings(trade)[0] == 'ValidationError'


@pytest.mark.parametrize('code, text', [
    (404, 'Warning 404, reqId 2467: Shares for this order are not immediately available for short sale. The '
          'order will be held while we attempt to locate the shares.'),
    (481, 'Warning 481, reqId 2467: Order size was reduced.'),
    (10233, 'Warning 10233, reqId 2467: Defaults were inherited from CASH preset during the creation of this order.'),
    (131, 'Warning 131, reqId 2467: The sweep-to-fill flag and display size are only valid for US stocks routed '
          'through SMART, and will be ignored.'),
    (10018, 'Warning 10018, reqId 2467: Orders use EV warning.'),
])
def test_an_order_held_or_adjusted_by_ib_shows_the_brokers_status_and_the_message(code, text):
    """Decision 48 (2026-12-13) made these five notices for the VERDICT on a
    protective order, and moved them from ERROR to WARNING in the log. What a
    reply SHOWS was left open, and until 2026-12-21 the marker stayed:
    ``('ValidationError', [text])``.

    Revised 2026-12-21 (the owner left the choice to the recommendation).
    Seen on the paper gateway that day: a SELL that opened a short, held by
    IB while it looked for shares (404), was listed ``ValidationError`` - the
    word for a failed order, on an order that was alive, which invites the
    reader to send it again. The marker is ib_async's and no broker status;
    in all five the order is alive. The broker's last status is shown, with
    IB's message as before; that a held order is not at the exchange (404)
    and that an order is smaller than asked (481) is said in a sentence of
    the reply instead (``held_order_notes``, below)."""
    trade = _trade('ValidationError', _entry('PendingSubmit'), _entry('PreSubmitted'),
                   _entry('ValidationError', text, code))
    assert order_status_and_warnings(trade) == ('PreSubmitted', [text])
    # ... also beside the 2109 every MARKET / STOP order draws
    trade = _trade('ValidationError', _entry('PendingSubmit'), _entry('ValidationError', OUTSIDE_RTH, 2109),
                   _entry('ValidationError', text, code))
    assert order_status_and_warnings(trade) == ('PendingSubmit', [OUTSIDE_RTH, text])
    # ... and one real failure beside it still keeps the marker
    trade = _trade('ValidationError', _entry('PendingSubmit'), _entry('ValidationError', text, code),
                   _entry('ValidationError', MISSING_EXCHANGE, 321))
    assert order_status_and_warnings(trade) == ('ValidationError', [text, MISSING_EXCHANGE])


def test_a_marker_with_nothing_behind_it_is_not_explained_away():
    assert order_status_and_warnings(_trade('ValidationError')) == ('ValidationError', [])
    assert order_status_and_warnings(_trade('ValidationError', _entry('PendingSubmit'))) == ('ValidationError', [])


@pytest.mark.parametrize('status', ['Submitted', 'PreSubmitted', 'Filled', 'Cancelled', 'Inactive', None])
def test_any_other_status_is_reported_as_it_is(status):
    assert order_status_and_warnings(_trade(status, _entry('PendingSubmit')))[0] == status


def test_an_earlier_notice_is_still_reported_once_the_broker_has_moved_on():
    trade = _trade('Filled', _entry('PendingSubmit'), _entry('ValidationError', OUTSIDE_RTH, 2109), _entry('Filled'))
    assert order_status_and_warnings(trade) == ('Filled', [OUTSIDE_RTH])


def test_an_object_that_is_not_a_trade_has_no_status():
    assert order_status_and_warnings(None) == (None, [])
    assert order_status_and_warnings(SimpleNamespace()) == (None, [])
    assert order_status_and_warnings(SimpleNamespace(orderStatus=SimpleNamespace(status='Submitted'), log=None)) == (
        'Submitted', [])


# ---------------------------------------------------------------- the CLI

def _accepted_market_sell():
    return _trade('ValidationError', _entry('PendingSubmit'), _entry('ValidationError', OUTSIDE_RTH, 2109))


def test_sell_json_shows_the_broker_status_and_the_notice(monkeypatch, capsys):
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._print_trade_result(SuccessFail.success(obj=_accepted_market_sell()), 'SELL', 'PFE')
    out = json.loads(capsys.readouterr().out)
    assert out['success'] is True and out['orderId'] == 2467
    assert out['status'] == 'PendingSubmit'
    assert out['ib_messages'] == [OUTSIDE_RTH]
    assert out['replaced'] == []


def test_sell_json_says_which_working_exits_it_cancelled(monkeypatch, capsys):
    """`sell PFE --limit 35` beside a protective stop cancelled the stop and
    said nothing: the server had the note, the printer dropped it."""
    monkeypatch.setattr(cli, '_json_mode', True)
    result = SuccessFail.success(obj=_trade('Submitted', order_id=2464))
    result.warnings = ['cancelled working STP SELL 2 PFE stop 26 (order 2457) — reducing orders may not exceed the position']
    cli._print_trade_result(result, 'SELL', 'PFE')
    out = json.loads(capsys.readouterr().out)
    assert out['replaced'] == result.warnings and out['status'] == 'Submitted'


def test_a_failed_order_has_no_status_or_replaced_keys(monkeypatch, capsys):
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._print_trade_result(SuccessFail.fail(error='Direct order rejected'), 'BUY', 'PFE')
    out = json.loads(capsys.readouterr().out)
    assert out['success'] is False and 'status' not in out and 'replaced' not in out


def _partial_flip():
    """`sell PFE --limit 40 --quantity 8` against 5 held with a trailing stop
    working (live, 2026-12-08): the reduction of 5 was placed and displaced the
    stop, the opening 3 were refused."""
    result = SuccessFail.fail(error='PARTIAL: reduction SUBMITTED; opening REJECTED: opening exposure '
                                    'requires an approved proposal')
    result.obj = {'reduction': {'status': 'SUBMITTED', 'quantity': 5.0, 'order_ids': [2944]},
                  'opening': {'status': 'REJECTED', 'quantity': 3.0,
                              'error': 'opening exposure requires an approved proposal'}}
    result.warnings = ['cancelled working TRAIL SELL 5 PFE (order 2943) — reducing orders may not exceed the position']
    return result


def test_a_partial_flip_says_which_exits_its_reduction_replaced(monkeypatch, capsys):
    """The position's trailing stop was cancelled and the answer was only
    "PARTIAL: reduction SUBMITTED; opening REJECTED"."""
    monkeypatch.setattr(cli, '_json_mode', True)
    result = _partial_flip()
    cli._print_trade_result(result, 'SELL', 'PFE')
    out = json.loads(capsys.readouterr().out)
    assert out['success'] is False and out['error'].startswith('PARTIAL:')
    assert out['replaced'] == result.warnings
    assert out['reduction_order_ids'] == [2944]


def test_a_partial_flip_in_the_text_view(monkeypatch):
    printed = []
    monkeypatch.setattr(cli, '_json_mode', False)
    monkeypatch.setattr(cli.console, 'print', lambda *args, **kwargs: printed.append(' '.join(str(a) for a in args)))
    cli._print_trade_result(_partial_flip(), 'SELL', 'PFE')
    text = '\n'.join(printed)
    assert 'replaced: cancelled working TRAIL SELL 5 PFE (order 2943)' in text
    assert '[2944]' in text


def test_the_text_view_lists_what_was_replaced(monkeypatch):
    printed = []
    monkeypatch.setattr(cli, '_json_mode', False)
    monkeypatch.setattr(cli.console, 'print', lambda *args, **kwargs: printed.append(' '.join(str(a) for a in args)))
    monkeypatch.setattr(cli, 'print_dict', lambda data, **kwargs: printed.append(str(data)))
    result = SuccessFail.success(obj=_accepted_market_sell())
    result.warnings = ['cancelled working STP SELL 2 PFE stop 26 (order 2457)']
    cli._print_trade_result(result, 'SELL', 'PFE')
    text = '\n'.join(printed)
    assert 'replaced: cancelled working STP SELL 2 PFE stop 26 (order 2457)' in text
    assert "'status': 'PendingSubmit'" in text and 'ValidationError' not in text


def test_close_summary_shows_the_broker_status(monkeypatch):
    summary = cli._trade_summary(SuccessFail.success(obj=_accepted_market_sell()))
    assert summary['broker_status'] == 'PendingSubmit'
    assert summary['ib_messages'] == [OUTSIDE_RTH]
    assert summary['order_id'] == 2467 and summary['replaced'] == []


def test_close_summary_keeps_a_real_failure_visible():
    dead = _trade('ValidationError', _entry('ValidationError', MISSING_EXCHANGE, 321), order_id=1073)
    summary = cli._trade_summary(SuccessFail.success(obj=dead))
    assert summary['broker_status'] == 'ValidationError' and summary['ib_messages'] == [MISSING_EXCHANGE]


# ------------------------------------------------- an order IB is HOLDING (BUG-441)
#
# `mmr close BHP` on a Saturday answered success with broker_status
# 'ValidationError': IB had accepted the order and said (399) that it "will
# not be placed at the exchange until" the venue opens. The repair of November
# explained the marker away only for messages logged at INFO or below, and
# the hold notice is logged at WARNING on purpose. The status reporter now
# asks the rule for "a notice about an order IB accepted"
# (ib_informational.is_live_order_notice) - since 2026-12-21 the whole rule,
# the five notices of decision 48 included (the test above).

HELD = ('Warning 399, reqId 2467: Order Message:\nSELL 2 PFE NYSE\nWarning: Your order will not be placed at the '
        'exchange until 2026-11-17 09:30:00 US/Eastern')
OTHER_399 = 'Warning 399, reqId 2467: Order Message:\nSELL 2 PFE NYSE\nWarning: your order may be rejected'
CROSS_SIDE = 'Warning 2137, reqId 2467: The closing order quantity is greater than your current position.'
SIZE_REDUCED = 'Warning 481, reqId 2467: Order size was reduced.'
CANCEL_CONFIRMED = 'Error 202, reqId 2467: Order Canceled - reason:'
ALREADY_CANCELLED = 'Error 10148, reqId 2467: OrderId 2467 that needs to be cancelled cannot be cancelled, state: Cancelled'
SDK_HOLD_NOTE = ('XNYS has no regular session on 2026-11-14: a market order sent now is held until the next one. '
                 'A limit order can trade before that (extended hours, and the overnight session for US stocks): '
                 'state `--limit PRICE` in place of `--market`')
HELD_SENTENCE = 'IB is holding this order until the venue opens'


def _held(*, broker_status='PreSubmitted', order_id=2467):
    earlier = [_entry('PendingSubmit')] + ([_entry(broker_status)] if broker_status else [])
    return _trade('ValidationError', *earlier, _entry('ValidationError', HELD, 399), order_id=order_id)


def test_an_order_ib_is_holding_for_the_open_shows_the_brokers_last_status():
    """Before the repair this was ('ValidationError', [HELD])."""
    assert order_status_and_warnings(_held()) == ('PreSubmitted', [HELD])


def test_a_held_order_with_no_broker_status_yet_is_pending_submission():
    trade = _trade('ValidationError', _entry('ValidationError', HELD, 399))
    assert order_status_and_warnings(trade) == ('PendingSubmit', [HELD])


def test_a_held_stop_beside_its_everyday_notice_shows_the_brokers_status_and_both_messages():
    trade = _trade('ValidationError', _entry('PendingSubmit'), _entry('ValidationError', OUTSIDE_RTH, 2109),
                   _entry('PreSubmitted'), _entry('ValidationError', HELD, 399))
    assert order_status_and_warnings(trade) == ('PreSubmitted', [OUTSIDE_RTH, HELD])


def test_a_notice_of_the_warning_range_other_than_2109_shows_the_brokers_status():
    """The widening is stated, not accidental: every code of 2100-2199 is a
    notice about an order IB accepted, also one MMR logs at WARNING."""
    import logging
    from trader.listeners.ib_informational import ib_log_level
    assert ib_log_level(2137, CROSS_SIDE) == logging.WARNING
    trade = _trade('ValidationError', _entry('PendingSubmit'), _entry('Submitted'),
                   _entry('ValidationError', CROSS_SIDE, 2137))
    assert order_status_and_warnings(trade) == ('Submitted', [CROSS_SIDE])


def test_a_399_with_any_other_text_keeps_the_marker():
    trade = _trade('ValidationError', _entry('PendingSubmit'), _entry('PreSubmitted'),
                   _entry('ValidationError', OTHER_399, 399))
    assert order_status_and_warnings(trade) == ('ValidationError', [OTHER_399])


@pytest.mark.parametrize('text, code', [(MISSING_EXCHANGE, 321), (OTHER_399, 399),
                                        ('Warning 99999, reqId 2467: a code nobody has classed', 99999),
                                        ('a message with no code', 0)])
def test_a_held_order_with_anything_else_behind_the_marker_keeps_the_marker(text, code):
    """321, another 399 text, an unknown code, a message with no code: one of
    them beside the hold notice does not make the order read as plainly
    working. (Until 2026-12-21 decision 48's five were in this list, 481 as
    its example: they are notices about a live order now - next test.)"""
    trade = _trade('ValidationError', _entry('PendingSubmit'), _entry('PreSubmitted'),
                   _entry('ValidationError', HELD, 399), _entry('ValidationError', text, code))
    assert order_status_and_warnings(trade) == ('ValidationError', [HELD, text])


def test_a_held_order_that_ib_also_made_smaller_shows_the_brokers_status():
    trade = _trade('ValidationError', _entry('PendingSubmit'), _entry('PreSubmitted'),
                   _entry('ValidationError', HELD, 399), _entry('ValidationError', SIZE_REDUCED, 481))
    assert order_status_and_warnings(trade) == ('PreSubmitted', [HELD, SIZE_REDUCED])


@pytest.mark.parametrize('text, code', [(CANCEL_CONFIRMED, 202), (ALREADY_CANCELLED, 10148)])
def test_a_message_that_is_only_quiet_in_the_log_does_not_explain_the_marker_away(text, code):
    """The rule is "a notice about an order IB accepted", not "logged at INFO
    or below": a confirmed cancel (DEBUG) and "cannot be cancelled, state:
    Cancelled" (INFO) say nothing about an order being alive. ib_async files
    neither behind the marker (they are not warnings to it); if one ever sits
    there, the marker stays."""
    import logging
    from trader.listeners.ib_informational import ib_log_level, is_live_order_notice
    assert ib_log_level(code, text) <= logging.INFO and not is_live_order_notice(code, text)
    trade = _trade('ValidationError', _entry('PendingSubmit'), _entry('PreSubmitted'),
                   _entry('ValidationError', text, code))
    assert order_status_and_warnings(trade) == ('ValidationError', [text])


def test_the_hold_notice_is_still_logged_at_warning():
    """A held exit is not protection: the line stays visible."""
    import logging
    from trader.listeners.ib_informational import ib_log_level
    assert ib_log_level(399, HELD) == logging.WARNING


def test_nothing_on_an_order_path_reads_the_status_a_reply_shows():
    """The exit-safety statement of the repair: the status reporter, and the
    question whether an order drew the hold notice, are read by the command
    line's replies and by nothing that places, sizes, cancels or judges an
    order. `first_word` is the second look a reply takes at an order just sent:
    the command line and the dashboard ask it, and nothing else does."""
    import pathlib
    import re
    root = pathlib.Path(cli.__file__).resolve().parent
    readers = sorted(str(path.relative_to(root)) for path in root.rglob('*.py')
                     if re.search(r'\b(order_status_and_warnings|order_drew_the_hold_notice)\b', path.read_text()))
    assert readers == ['listeners/ib_informational.py', 'mmr_cli.py']
    asked_by = sorted(str(path.relative_to(root.parent)) for folder in (root, root.parent / 'web') for path in folder.rglob('*.py')
                      if 'trader.common.first_word' in path.read_text())
    assert asked_by == ['trader/mmr_cli.py', 'web/app.py']


# ---- the replies

def _printed_json(capsys):
    return json.loads(capsys.readouterr().out.strip().splitlines()[-1])


def test_buy_limit_json_for_a_held_order_shows_the_brokers_status_and_says_ib_is_holding_it(monkeypatch, capsys):
    """A limit order has no note from the SDK (that one is for MARKET orders):
    the reply gains the sentence."""
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._print_trade_result(SuccessFail.success(obj=_held()), 'BUY', 'PFE')
    out = _printed_json(capsys)
    assert out['success'] is True and out['orderId'] == 2467
    assert out['status'] == 'PreSubmitted'
    assert out['ib_messages'] == [HELD]
    assert out['notes'] == [HELD_SENTENCE]


def test_buy_market_json_for_a_held_order_keeps_the_note_it_already_carries(monkeypatch, capsys):
    monkeypatch.setattr(cli, '_json_mode', True)
    result = SuccessFail.success(obj=_held(broker_status=None))
    result.notes = [SDK_HOLD_NOTE]
    cli._print_trade_result(result, 'BUY', 'PFE')
    out = _printed_json(capsys)
    assert out['success'] is True and out['status'] == 'PendingSubmit' and out['ib_messages'] == [HELD]
    assert out['notes'] == [SDK_HOLD_NOTE]


def test_buy_text_view_for_a_held_limit_order(monkeypatch):
    printed = []
    monkeypatch.setattr(cli, '_json_mode', False)
    monkeypatch.setattr(cli.console, 'print', lambda *args, **kwargs: printed.append(' '.join(str(a) for a in args)))
    monkeypatch.setattr(cli, 'print_dict', lambda data, **kwargs: printed.append(str(data)))
    monkeypatch.setattr(cli, '_print_words', lambda message, style: printed.append(str(message)))
    cli._print_trade_result(SuccessFail.success(obj=_held()), 'BUY', 'PFE')
    text = '\n'.join(printed)
    assert "'status': 'PreSubmitted'" in text and 'ValidationError' not in text
    assert f'note: {HELD_SENTENCE}' in text


def test_an_order_that_drew_no_hold_notice_gains_no_note(monkeypatch, capsys):
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._print_trade_result(SuccessFail.success(obj=_accepted_market_sell()), 'SELL', 'PFE')
    assert 'notes' not in _printed_json(capsys)


class _Holding:
    """An SDK that holds 2 PFE (marked 30.00) and answers every order with one
    IB accepted and is holding for the open."""

    def __init__(self, notes=(), trade=None):
        self.notes, self.trade, self.sent, self._position_map = list(notes), trade, [], {}

    def portfolio(self):
        import pandas as pd
        return pd.DataFrame([{'symbol': 'PFE', 'conId': 11031, 'position': 2.0, 'currency': 'USD', 'mktPrice': 30.0}])

    positions = portfolio

    def _answer(self, **order):
        self.sent.append(order)
        result = SuccessFail.success(obj=self.trade or _held())
        if self.notes:
            result.notes = list(self.notes)
        return result

    def close_position(self, symbol, quantity=None, con_id=None, _pos_size=None, **kw):
        return self._answer(symbol=symbol, quantity=quantity, con_id=con_id)

    def place_protective_order(self, **kwargs):
        return self._answer(**kwargs)


def test_close_json_for_a_held_order_shows_the_brokers_status_and_its_own_note(monkeypatch, capsys):
    """`mmr close BHP` on a Saturday: success, and broker_status read
    'ValidationError'. `close` already says IB holds the order (the SDK's
    note); it is not said twice."""
    import argparse
    monkeypatch.setattr(cli, '_json_mode', True)
    monkeypatch.setattr(cli, '_exit_code', 0)
    monkeypatch.setattr(cli, '_interactive', False)
    sdk = _Holding(notes=[SDK_HOLD_NOTE])
    cli._handle_close(sdk, argparse.Namespace(target='PFE', conid=None, quantity=None, yes=True))
    out = _printed_json(capsys)
    assert sdk.sent == [{'symbol': 'PFE', 'quantity': 2.0, 'con_id': 11031}]
    assert out['success'] is True and out['order_id'] == 2467
    assert out['broker_status'] == 'PreSubmitted'
    assert out['ib_messages'] == [HELD]
    assert out['notes'] == [SDK_HOLD_NOTE]
    assert cli._exit_code == 0


def _protect(sdk, *argv):
    cli._handle_protect(sdk, cli.build_parser().parse_args(['protect', *argv]))


def test_protect_json_for_a_held_stop_shows_the_brokers_status_and_says_ib_is_holding_it(monkeypatch, capsys):
    """The plainer status must not hide that a held stop is not working yet:
    `protect` has no note of its own, so it gains the sentence."""
    monkeypatch.setattr(cli, '_json_mode', True)
    monkeypatch.setattr(cli, '_exit_code', 0)
    sdk = _Holding()
    _protect(sdk, 'PFE', '--stop', '26')
    out = _printed_json(capsys)
    assert [(o['symbol'], o['order_type'], o['action'], o['quantity'], o['aux_price']) for o in sdk.sent] == [
        ('PFE', 'STP', 'SELL', 2.0, 26.0)]
    assert out['success'] is True and out['order_id'] == 2467
    assert out['broker_status'] == 'PreSubmitted'
    assert out['ib_messages'] == [HELD]
    assert out['notes'] == [HELD_SENTENCE]
    assert out['message'] == 'SELL STP (stop @ 26) for 2 PFE' and out['replaced'] == []
    assert cli._exit_code == 0


def test_protect_text_view_for_a_held_stop(monkeypatch, capsys):
    monkeypatch.setattr(cli, '_json_mode', False)
    monkeypatch.setattr(cli, '_exit_code', 0)
    _protect(_Holding(), 'PFE', '--stop', '26')
    text = ' '.join(capsys.readouterr().out.split())
    assert 'order 2467, PreSubmitted' in text and 'ValidationError' not in text
    assert f'note: {HELD_SENTENCE}' in text


def test_protect_json_for_a_stop_that_drew_no_hold_notice_has_no_notes_key(monkeypatch, capsys):
    monkeypatch.setattr(cli, '_json_mode', True)
    monkeypatch.setattr(cli, '_exit_code', 0)
    _protect(_Holding(trade=_accepted_market_sell()), 'PFE', '--stop', '26')
    out = _printed_json(capsys)
    assert out['success'] is True and out['broker_status'] == 'PendingSubmit' and 'notes' not in out


# ---- the sentence itself

@pytest.mark.parametrize('ended', ['Cancelled', 'ApiCancelled', 'Inactive', 'Filled'])
def test_an_order_that_has_ended_is_not_said_to_be_held(ended):
    trade = _trade(ended, _entry('PendingSubmit'), _entry('ValidationError', HELD, 399), _entry(ended))
    assert cli.held_order_notes(trade, ended, []) == []


@pytest.mark.parametrize('status', ['PreSubmitted', 'PendingSubmit', 'Submitted', 'ValidationError'])
def test_a_held_order_is_said_to_be_held_whatever_its_working_status_reads(status):
    """Also when the marker stays (another message stands beside the notice),
    and beside a note about something else."""
    assert cli.held_order_notes(_held(), status, []) == [HELD_SENTENCE]
    assert cli.held_order_notes(_held(), status, ['some other note']) == [HELD_SENTENCE]


# ---- held for a locate (404), made smaller (481): what the plain status would hide

LOCATING = 'Warning 404, reqId 2467: Order held while securities are located.'


def _noticed(*notices, broker_status='PreSubmitted'):
    return _trade('ValidationError', _entry('PendingSubmit'), _entry(broker_status),
                  *[_entry('ValidationError', text, code) for text, code in notices])


def test_an_order_held_for_a_locate_says_it_is_not_at_the_exchange_yet():
    assert cli.held_order_notes(_noticed((LOCATING, 404)), 'PreSubmitted', []) == [cli.HELD_FOR_A_LOCATE]
    assert 'not at the exchange yet' in cli.HELD_FOR_A_LOCATE


def test_an_order_ib_made_smaller_says_so_and_where_to_read_the_size():
    assert cli.held_order_notes(_noticed((SIZE_REDUCED, 481)), 'Submitted', []) == [cli.SIZE_REDUCED_BY_IB]
    assert 'reduced the size' in cli.SIZE_REDUCED_BY_IB and 'mmr orders' in cli.SIZE_REDUCED_BY_IB


def test_each_sentence_is_said_once_and_beside_the_others():
    trade = _noticed((HELD, 399), (LOCATING, 404), (LOCATING, 404), (SIZE_REDUCED, 481))
    assert cli.held_order_notes(trade, 'PreSubmitted', []) == [
        HELD_SENTENCE, cli.HELD_FOR_A_LOCATE, cli.SIZE_REDUCED_BY_IB]
    assert cli.held_order_notes(trade, 'PreSubmitted', [cli.HELD_FOR_A_LOCATE]) == [
        HELD_SENTENCE, cli.SIZE_REDUCED_BY_IB]


@pytest.mark.parametrize('ended', ['Filled', 'Cancelled', 'ApiCancelled', 'Inactive'])
def test_an_order_that_has_ended_is_not_said_to_be_held_or_reduced(ended):
    assert cli.held_order_notes(_noticed((LOCATING, 404), (SIZE_REDUCED, 481)), ended, []) == []


@pytest.mark.parametrize('text, code', [
    ('Warning 10233, reqId 2467: Defaults were inherited from CASH preset during the creation of this order.', 10233),
    ('Warning 131, reqId 2467: The sweep-to-fill flag and display size are only valid for US stocks.', 131),
    ('Warning 10018, reqId 2467: Orders use EV warning.', 10018)])
def test_the_three_housekeeping_notices_add_no_sentence(text, code):
    """A preset default, an ignored attribute, a pricing warning: IB's
    message is in the reply and nothing about the order needs saying twice."""
    assert cli.held_order_notes(_noticed((text, code)), 'Submitted', []) == []


def test_sell_json_for_a_short_held_for_a_locate_shows_the_brokers_status_and_the_sentence(monkeypatch, capsys):
    """As seen on paper 2026-12-21: the order that opened a short."""
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._print_trade_result(SuccessFail.success(obj=_noticed((OUTSIDE_RTH, 2109), (LOCATING, 404))), 'SELL', 'BHP')
    out = _printed_json(capsys)
    assert out['success'] is True and out['status'] == 'PreSubmitted'
    assert out['ib_messages'] == [OUTSIDE_RTH, LOCATING]
    assert out['notes'] == [cli.HELD_FOR_A_LOCATE]


def test_only_the_hold_text_of_399_is_the_hold_notice():
    for text, code in ((OTHER_399, 399), (OUTSIDE_RTH, 2109), (HELD, 2109), (HELD, 0), (MISSING_EXCHANGE, 321)):
        trade = _trade('ValidationError', _entry('PendingSubmit'), _entry('ValidationError', text, code))
        assert cli.held_order_notes(trade, 'PendingSubmit', []) == [], (code, text)
    assert cli.held_order_notes(None, '', []) == []
    assert cli.held_order_notes(SimpleNamespace(log=None), 'Submitted', []) == []


def test_every_wording_of_the_sdks_note_counts_as_already_said():
    """The note `close` and a market `buy` / `sell` carry is composed by
    market_session.market_order_hold; whichever of its wordings is on the
    reply, the sentence is not added beside it."""
    from trader.data import market_session
    new_york = dt.timezone(dt.timedelta(hours=-5))
    instants = {'no session': dt.datetime(2026, 11, 14, 12, 0, tzinfo=new_york),       # a Saturday
                'not opened': dt.datetime(2026, 11, 16, 8, 0, tzinfo=new_york),
                'closed': dt.datetime(2026, 11, 16, 18, 0, tzinfo=new_york)}
    notes = {name: market_session.market_order_hold(at, 'SMART', 'NYSE', 'STK') for name, at in instants.items()}
    assert all(notes.values()), notes
    assert len(set(notes.values())) == 3
    for note in notes.values():
        assert cli.held_order_notes(_held(), 'PreSubmitted', ['another note', note]) == []


def test_a_close_that_is_held_for_the_open_names_the_command_that_trades_before_it(monkeypatch):
    """`close F` at 06:17 in New York (2026-12-28) cancelled the stop, was held until 09:30, and advised `--limit`, which close does not take."""
    from ib_async import Contract

    from trader.data import market_session
    from trader.sdk import MMR
    monkeypatch.setattr(market_session, 'market_order_hold', lambda *_: SDK_HOLD_NOTE)
    ford = Contract(symbol='F', secType='STK', exchange='SMART', primaryExchange='NYSE', currency='USD')
    note, = MMR._market_order_notes(ford, ('SELL', 3.0))
    assert note.endswith('for US stocks): `mmr sell F --quantity 3 --limit PRICE --currency USD` does, and takes the place of this order')
    assert MMR._market_order_notes(ford) == [SDK_HOLD_NOTE]                                         # a direct order takes --limit itself
    assert MMR._market_order_notes(Contract(symbol='F', secType='OPT'), ('SELL', 1.0)) == [SDK_HOLD_NOTE]
    assert MMR._market_order_notes(ford, ('SELL',)) == []                                  # the order has been sent: whatever fails here is no answer to it
    monkeypatch.setattr(market_session, 'market_order_hold', lambda *_: None)
    assert MMR._market_order_notes(ford, ('SELL', 3.0)) == []
