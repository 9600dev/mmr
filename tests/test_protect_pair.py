"""`mmr protect X --stop S --take-profit T`: a stop and a target for the same shares (2026-12-29).

`protect` took one of its three, and the new stop replaced both legs of a bracket: whoever moved a stop up behind
a gain gave up the target that worked at the broker, and had to wait at the screen for it.

The two are one group at IB, of type 2 ("reduces with block"). Measured on paper with 2 F: an order may join the
group of one that works; when the target filled, IB ended the stop; the cancel of either ends the other; a target that IB
refuses leaves the stop alone.

From the command line to the broker, on the harness of tests/test_protect_handler.py."""
import asyncio
import re

import pytest

import trader.mmr_cli as cli
from staged_broker import audit, other
from test_protect_handler import command  # noqa: F401  (a fixture)

PAIR = ('AUDIT', '--stop', '9', '--take-profit', '12')


def _at_the_broker(command):
    return [(s.symbol, s.order_type, s.action, s.quantity, s.limit_price, s.aux_price, s.trailing_percent) for s in command.broker.working()]


def _groups(command):
    return {(trade.order.ocaGroup, trade.order.ocaType) for trade in command.broker.open_trades()}


def test_the_stop_goes_first_and_the_target_joins_its_group(command):  # noqa: F811
    reply = command.protect(*PAIR)
    assert reply['success'] is True and cli._exit_code == 0, reply
    assert _at_the_broker(command) == [('AUDIT', 'STP', 'SELL', 100.0, None, 9.0, None), ('AUDIT', 'LMT', 'SELL', 100.0, 12.0, None, None)]
    (group, kind), = _groups(command)
    assert re.fullmatch('mmr-[0-9a-f]{12}', group) and kind == 2
    assert [call['order_type'] for call in command.rpc_calls] == ['STP', 'LMT'] and command.broker.cancels == []
    assert reply['order_id'] == command.broker.sent[0].order_id and reply['take_profit'] == {
        'success': True, 'order_id': command.broker.sent[1].order_id, 'price': 12.0, 'broker_status': reply['broker_status']}


@pytest.mark.parametrize('argv, expected', [
    (('OTHER', '--action', 'BUY', '--stop', '22', '--take-profit', '17'), [('OTHER', 'STP', 'BUY', 40.0, None, 22.0, None), ('OTHER', 'LMT', 'BUY', 40.0, 17.0, None, None)]),
    (('AUDIT', '--trail', '5', '--take-profit', '12'), [('AUDIT', 'TRAIL', 'SELL', 100.0, None, None, 5.0), ('AUDIT', 'LMT', 'SELL', 100.0, 12.0, None, None)]),
    ((*PAIR, '--quantity', '30'), [('AUDIT', 'STP', 'SELL', 30.0, None, 9.0, None), ('AUDIT', 'LMT', 'SELL', 30.0, 12.0, None, None)])], ids=['a short', 'a trailing stop', 'a part'])
def test_what_the_broker_holds(command, argv, expected):  # noqa: F811
    assert command.protect(*argv)['success'] is True and _at_the_broker(command) == expected


FROM_HERE = ('from 10, where IB has it now, it has {} to its target and {} to its stop: to be worth holding it needs a chance of {} to get there first, '
             'and more by the cost of the exit')


@pytest.mark.parametrize('stop, target, said', [('9', '12', ('2', '1', '33%')), ('9', '10.5', ('0.5', '1', '67%'))])
def test_the_answer_says_what_is_left_to_gain_and_to_lose(command, stop, target, said):  # noqa: F811
    """Two desks of 2026-12-30 pulled a target closer "to be within reach" and left the stop where it was: what had been 1.50 against 0.70 of CSL
    was 0.69 against 0.74 then, and the fee of the exit. Both lost."""
    assert command.protect('AUDIT', '--stop', stop, '--take-profit', target)['notes'][-1] == FROM_HERE.format(*said)


def test_of_a_short_it_is_the_other_way_round():
    assert cli._odds_from_here(136.0, 136.35, 135.15, -1).startswith('from 136, where IB has it now, it has 0.85 to its target and 0.35 to its stop')
    for mark, stop, target, side in ((None, 9, 12, 1), (float('nan'), 9, 12, 1), (12.5, 9, 12, 1), (8.0, 9, 12, 1), (0.1, 9, 12, 1)):
        assert cli._odds_from_here(mark, stop, target, side) is None


def test_a_trailing_stop_and_a_stop_alone_say_nothing_of_it(command):  # noqa: F811
    for argv in (('AUDIT', '--trail', '5', '--take-profit', '12'), ('AUDIT', '--stop', '9')):
        assert not any('worth holding' in note for note in command.protect(*argv).get('notes', []))


def test_a_second_pair_replaces_the_first_whole(command):  # noqa: F811
    """A stop that is moved up keeps a target: this is what it is for."""
    first = command.protect(*PAIR)
    second = command.protect('AUDIT', '--stop', '9.5', '--take-profit', '12')
    assert second['success'] is True and sorted(command.broker.cancels) == sorted([first['order_id'], first['take_profit']['order_id']])
    assert _at_the_broker(command) == [('AUDIT', 'STP', 'SELL', 100.0, None, 9.5, None), ('AUDIT', 'LMT', 'SELL', 100.0, 12.0, None, None)]
    assert len(second['replaced']) == 2 and len(_groups(command)) == 1


@pytest.mark.parametrize('argv, why', [
    (('AUDIT', '--stop', '9', '--take-profit', '9.5'), 'at or below the market'), (('AUDIT', '--stop', '11', '--take-profit', '12'), 'at or above the market'),
    (('AUDIT', '--stop', '12', '--take-profit', '9', '--force'), 'not on the other side of a stop'), (('AUDIT', '--stop', '9', '--take-profit', '0'), 'positive number'),
    (('AUDIT', '--stop', '9', '--take-profit', 'nan', '--force'), 'positive number'), (('OTHER', '--action', 'BUY', '--stop', '22', '--take-profit', '25', '--force'), 'not on the other side')])
def test_a_pair_with_a_price_that_is_none_is_refused_whole(command, argv, why):  # noqa: F811
    reply = command.protect(*argv)
    assert reply['success'] is False and why in reply['message'] and 'Nothing was placed or cancelled' in reply['message']
    assert command.rpc_calls == [] and command.broker.sent == [] and cli._exit_code == 1


def test_a_target_that_the_broker_refuses_leaves_the_stop_and_says_so(command, monkeypatch):  # noqa: F811
    command.broker.on_exchange(lambda sent: sent.order_type == 'LMT', command.broker.reject(code=110, message='The price does not conform to the minimum price variation for this contract.'))
    reply = command.protect(*PAIR)
    assert reply['success'] is False and cli._exit_code == 1
    assert _at_the_broker(command) == [('AUDIT', 'STP', 'SELL', 100.0, None, 9.0, None)] and command.broker.cancels == []
    assert reply['order_id'] == command.broker.sent[0].order_id and reply['take_profit']['success'] is False
    assert 'the target of 12 was NOT placed' in reply['message'] and 'The stop works without it' in reply['message'] and 'NOT protected' not in reply['message']

    command.broker.on_exchange(lambda sent: sent.order_type == 'LMT', command.broker.reject())
    monkeypatch.setattr(cli, '_json_mode', False)
    text = command.protect_as_text(*PAIR)
    assert 'Protective SELL STP placed' in text and 'the target of 12 was NOT placed' in text


def test_no_target_is_asked_for_when_the_stop_was_not_placed(command):  # noqa: F811
    command.broker.on_exchange(lambda sent: sent.order_type == 'STP', command.broker.reject())
    reply = command.protect(*PAIR)
    assert reply['success'] is False and 'take_profit' not in reply and [sent.order_type for sent in command.broker.sent] == ['STP']


async def _of_a_strategy(command):
    theirs = await command.stack.api.place_standalone_order(audit(), 'SELL', 40, 'STP', aux_price=8.0, order_ref='some_strategy')
    assert theirs.is_success(), theirs.error
    return theirs.obj.order.orderId


def test_a_stop_that_was_cut_has_a_target_of_its_size(command):  # noqa: F811
    """A strategy's stop holds 40 of the 100: the pair is one of 60, and a target of 100 would have sold more than is left."""
    theirs = asyncio.run(_of_a_strategy(command))
    reply = command.protect(*PAIR)
    assert reply['success'] is True and reply['quantity_sent'] == 60 and reply['cut'], reply
    assert _at_the_broker(command)[1:] == [('AUDIT', 'STP', 'SELL', 60.0, None, 9.0, None), ('AUDIT', 'LMT', 'SELL', 60.0, 12.0, None, None)]
    assert command.broker.cancels == [] and command.broker.record(theirs).quantity == 40


@pytest.mark.asyncio
async def test_a_target_that_does_not_fit_beside_its_stop_is_deferred_and_cancels_nothing(command):  # noqa: F811
    """The rule of the server, asked for itself: 100 held, the pair's stop for 60, and a target of the same group for all 100."""
    api, broker, group = command.stack.api, command.broker, 'mmr-0123456789ab'
    stop = await api.place_standalone_order(audit(), 'SELL', 60, 'STP', aux_price=9.0, oca_group=group)
    theirs = await api.place_standalone_order(audit(), 'SELL', 40, 'STP', aux_price=8.0, order_ref='some_strategy')
    assert stop.is_success() and theirs.is_success()
    target = await api.place_standalone_order(audit(), 'SELL', 100, 'LMT', limit_price=12.0, oca_group=group)
    assert not target.is_success() and target.error.split('DEFERRED: ', 1)[1].startswith('SELL 100 not placed') and str(stop.obj.order.orderId) in target.error
    assert broker.cancels == [] and [sent.order_type for sent in broker.working(audit())] == ['STP', 'STP']

    fits = await api.place_standalone_order(audit(), 'SELL', 60, 'LMT', limit_price=12.0, oca_group=group)
    assert fits.is_success(), fits.error
    assert broker.cancels == []


@pytest.mark.asyncio
@pytest.mark.parametrize('group', ['mmr-', 'x', 'mmr-0123456789AB', '517776972', 'mmr-0123456789ab\n'])
async def test_a_group_of_another_name_is_no_group(command, group):  # noqa: F811
    """IB's own groups are numbers: an order of ours that named one would join somebody's bracket."""
    refused = await command.stack.api.place_standalone_order(audit(), 'SELL', 60, 'STP', aux_price=9.0, oca_group=group)
    assert not refused.is_success() and 'nothing was placed' in refused.error and command.broker.sent == []


@pytest.mark.asyncio
async def test_a_close_of_the_whole_goes_out_whole_over_a_pair(command):  # noqa: F811
    """Rule 1: an exit goes out at the size it was asked for. The pair is the caller's own and makes room, as a bracket does."""
    from test_pulse_counts_blocking_reservations import _close
    api = command.stack.api
    group = 'mmr-0123456789ab'
    for kind, price in (('STP', {'aux_price': 9.0}), ('LMT', {'limit_price': 12.0})):
        assert (await api.place_standalone_order(audit(), 'SELL', 100, kind, oca_group=group, **price)).is_success()
    order_id = await _close(command.stack)
    assert command.broker.record(order_id).quantity == 100 and command.broker.record(order_id).oca_group == ''
    assert len(command.broker.cancels) == 2 and [sent.order_type for sent in command.broker.working(audit())] == ['MKT']


def test_one_order_alone_is_the_order_it_was(command):  # noqa: F811
    """Neither the request nor the order has a word of a group where no pair was asked for."""
    for argv in (('AUDIT', '--stop', '9'), ('AUDIT', '--take-profit', '12'), ('OTHER', '--action', 'BUY', '--trail', '5')):
        assert command.protect(*argv)['success'] is True
    assert all('oca_group' not in call for call in command.rpc_calls) and _groups(command) == {('', 0)}
    assert {sent.oca_group for sent in command.broker.sent} == {''} and other().conId != audit().conId


def test_the_answer_in_words(command, monkeypatch):  # noqa: F811
    monkeypatch.setattr(cli, '_json_mode', False)
    text = command.protect_as_text(*PAIR)
    assert 'and a target @ 12 - order' in text and 'what one of the two fills is taken off the other, and the cancel of one ends both' in text
