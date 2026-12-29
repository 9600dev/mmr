"""The trader pulse names working exits larger than the position (D47).

Owner decision 20 of 2026-12-13 (BUG-79): "operator exits never touched,
mismatch reported in reconcile and the pulse". This file holds the pulse half
on the real Trader over a real ib_async session
(``tests/test_coordination_wire_identity.py``'s desk): the orders are placed
through the real protective path or reported by an all-clients read, and the
position is whatever the broker says it is.

  1. a position that shrinks with no order of ours changes no order: nothing
     is written to the socket by a pulse, and the stop works for what it did;
  3. the pulse line ends `` exits_over=[<conId>:<working>/<held>,...]`` while
     the mismatch stands - from the SECOND pulse that sees it (IB reports an
     execution before the position it creates) - and a healthy line is
     byte for byte what it was;
  5. another account's orders are not this account's exits;
  6. an order that ended elsewhere, which ib_async lists until the next
     connection, is not counted;
  7. the attached children of a working entry are not counted;
  8. nothing is said from a table that was not read: no socket, no positions
     sync on this connection, an order list that cannot be read. An exception
     in the comparison costs the suffix, never the pulse.
"""
import logging

import pytest
from ib_async import Contract

from test_coordination_wire_identity import AAA, BBB, OTHER_CLIENT, TWS, desk  # noqa: F401
from trader.trading import trading_runtime


def _pulses(d):
    """A desk whose Trader can be asked for its pulse: as after
    ``setup_subscriptions``, the positions of this connection are synced."""
    d.trader._positions_synced_ib = d.ib
    d.trader._ib_upstream_connected = True              # what connected_event sets; the pulse line prints it
    return d


def _suffix(d):
    return d.trader._exits_over_pulse_text()


def _line(d, caplog):
    """The pulse line ``_log_pulse`` writes, with the pulse's other work (the
    link probe, the proposal sweep) left out of the test."""
    d.trader._probe_link = lambda: None
    d.trader._proposal_sweep_counter = 1
    caplog.clear()
    with caplog.at_level(logging.INFO):
        d.trader._log_pulse()
    lines = [record.getMessage() for record in caplog.records
             if record.getMessage().startswith('pulse ib_connected=')]
    assert len(lines) == 1, [record.getMessage() for record in caplog.records]
    return lines[0]


def _wire(d):
    return (len(d.gateway.placed), list(d.gateway.cancels))


@pytest.mark.asyncio
async def test_a_stop_for_140_over_40_shares_is_named_from_the_second_pulse_and_never_touched(desk, caplog):  # noqa: F811
    d = _pulses(desk(aaa=140))
    stop = await d.protect(AAA, 140)
    healthy = _line(d, caplog)
    assert 'exits_over' not in healthy
    written = _wire(d)

    d.positions[AAA.conId] = 40                         # 100 called away: no execution, no order of ours
    first = _line(d, caplog)
    second = _line(d, caplog)
    third = _line(d, caplog)

    assert first == healthy, 'a mismatch one pulse old is not said: the position may not have been reported yet'
    assert second == healthy + f' exits_over=[{AAA.conId}:140/40]'
    assert third == second
    # rule 1: reported, never corrected
    assert _wire(d) == written
    assert stop.orderStatus.status in ('Submitted', 'PreSubmitted') and float(stop.order.totalQuantity) == 140.0
    assert d.believed_working(AAA) == [(stop.order.clientId, stop.order.orderId)]

    d.positions[AAA.conId] = 140                        # the shares are back
    assert _line(d, caplog) == healthy


@pytest.mark.asyncio
async def test_a_stop_over_no_position_and_a_buy_stop_over_a_short_that_shrank(desk):  # noqa: F811
    d = _pulses(desk(aaa=5, bbb=-3))
    await d.protect(AAA, 5)
    await d.protect(BBB, 3)
    assert _suffix(d) == '' and _suffix(d) == ''
    d.positions[AAA.conId] = 0                          # expired
    d.positions[BBB.conId] = -1                         # two of three assigned
    assert _suffix(d) == ''
    assert _suffix(d) == f' exits_over=[{AAA.conId}:5/0,{BBB.conId}:3/-1]'


@pytest.mark.asyncio
async def test_a_mismatch_that_went_away_starts_again_and_an_unread_pulse_remembers_nothing(desk):  # noqa: F811
    d = _pulses(desk(aaa=140))
    await d.protect(AAA, 140)
    d.positions[AAA.conId] = 40
    assert (_suffix(d), _suffix(d)) == ('', f' exits_over=[{AAA.conId}:140/40]')
    d.positions[AAA.conId] = 140
    assert _suffix(d) == ''
    d.positions[AAA.conId] = 40
    assert (_suffix(d), _suffix(d)) == ('', f' exits_over=[{AAA.conId}:140/40]')

    # rule 8: this connection has not synced its positions - "no position" is not an answer
    d.trader._positions_synced_ib = object()
    assert _suffix(d) == ''
    d.trader._positions_synced_ib = d.ib
    assert (_suffix(d), _suffix(d)) == ('', f' exits_over=[{AAA.conId}:140/40]')
    # ... nor is anything said of a socket that is not connected
    d.ib.isConnected = lambda: False
    assert _suffix(d) == '' and _suffix(d) == ''


@pytest.mark.asyncio
async def test_another_accounts_stop_is_not_this_accounts_exit(desk):  # noqa: F811
    """The live login manages a second account. Its stop on an instrument the
    pinned account does not hold is in ib_async's list after every all-clients
    read; counted, it would be in the live pulse for good."""
    d = _pulses(desk(aaa=0, bbb=0))
    theirs = d.gateway.other_order(AAA, 'SELL', 5000, order_id=41, order_type='STP')
    theirs.account = 'U_MASTER'
    await d.connect_time_read()
    assert [trade.order.account for trade in d.ib.openTrades()] == ['U_MASTER'], 'control: the order was read'
    assert _suffix(d) == '' and _suffix(d) == ''

    # control: the same order in the pinned account is a stop without a position
    ours = d.gateway.other_order(BBB, 'SELL', 50, order_id=42, order_type='STP')
    await d.connect_time_read()
    assert ours.account == d.trader.ib_account
    assert (_suffix(d), _suffix(d)) == ('', f' exits_over=[{BBB.conId}:50/0]')


@pytest.mark.asyncio
async def test_a_manual_stop_that_ended_elsewhere_is_not_counted(desk):  # noqa: F811
    d = _pulses(desk(aaa=0))
    manual = d.gateway.other_order(AAA, 'SELL', 100, client_id=TWS, order_id=0, order_type='STP')
    await d.connect_time_read()
    assert (_suffix(d), _suffix(d)) == ('', f' exits_over=[{AAA.conId}:100/0]')

    d.gateway.ends_elsewhere(manual)                    # it filled, or was cancelled in TWS: we are told nothing
    await d.connect_time_read()
    assert len(d.ib.openTrades()) == 1, 'control: ib_async lists it until the next connection'
    assert _suffix(d) == ''


@pytest.mark.asyncio
async def test_the_attached_children_of_a_working_entry_are_not_counted(desk):  # noqa: F811
    """An operator's bracket ADD to a held, protected position: the entry is
    working and its stop and target wait for it."""
    d = _pulses(desk(aaa=100))
    await d.protect(AAA, 100)
    entry = d.gateway.other_order(AAA, 'BUY', 50, order_id=40, order_type='LMT')
    children = [d.gateway.other_order(AAA, 'SELL', 50, order_id=41, order_type='STP', status='PreSubmitted'),
                d.gateway.other_order(AAA, 'SELL', 50, order_id=42, order_type='LMT', status='PreSubmitted')]
    for child in children:
        child.parentId, child.ocaGroup, child.ocaType = 40, 'add', 1
    await d.connect_time_read()
    assert len(d.ib.openTrades()) == 4
    assert _suffix(d) == '' and _suffix(d) == ''

    d.gateway.ends_elsewhere(entry)                     # the entry is gone and the position did not grow
    await d.connect_time_read()
    assert (_suffix(d), _suffix(d)) == ('', f' exits_over=[{AAA.conId}:150/100]')


@pytest.mark.asyncio
async def test_the_two_legs_of_a_filled_bracket_are_one_exit(desk):  # noqa: F811
    """65 SLV with a target and a stop of 65 were ``130/65`` in every pulse, and so was every bracket: IB reports the legs
    as one group of type 3, without the block (paper gateway, 2026-12-23), and ends the one when the other fills."""
    d = _pulses(desk(aaa=65))
    legs = [d.gateway.other_order(AAA, 'SELL', 65, order_id=4932, order_type='LMT'), d.gateway.other_order(AAA, 'SELL', 65, order_id=4933, order_type='STP')]
    for leg in legs:
        leg.parentId, leg.ocaGroup, leg.ocaType = 4931, '1156357420', 3
    await d.connect_time_read()
    assert _suffix(d) == '' and _suffix(d) == ''
    d.positions[AAA.conId] = 40                         # and one that is too large for what is held is still said
    assert (_suffix(d), _suffix(d)) == ('', f' exits_over=[{AAA.conId}:65/40]')
    d.positions[AAA.conId] = 65
    assert _suffix(d) == ''
    third = d.gateway.other_order(AAA, 'SELL', 65, order_id=4940, order_type='STP')
    third.ocaGroup, third.ocaType = '', 0
    await d.connect_time_read()
    assert (_suffix(d), _suffix(d)) == ('', f' exits_over=[{AAA.conId}:130/65]')


@pytest.mark.asyncio
@pytest.mark.parametrize('group, kind, said', [('517776981', 3, ''), ('', 0, f' exits_over=[{AAA.conId}:16/8]')])
async def test_the_legs_of_a_bracket_of_this_session_are_one_exit_too(desk, group, kind, said):  # noqa: F811
    """8 SPY, bought with a target and a stop, were ``16/8`` in every pulse: ib_async keeps an order as it was sent, and has the
    group that IB gave it in ``trade.serverOrder`` alone (paper, 2026-12-29)."""
    d = _pulses(desk(aaa=8))
    for number, order_type in ((13278, 'LMT'), (13279, 'STP')):
        leg = d.gateway.other_order(AAA, 'SELL', 8, order_id=number, order_type=order_type)
        leg.parentId, leg.ocaGroup, leg.ocaType = 13277, group, kind
    await d.connect_time_read()
    for trade in d.ib.openTrades():
        assert trade.serverOrder.ocaGroup == group, 'control: this is where it is'
        trade.order.ocaGroup, trade.order.ocaType = '', 0
    assert (_suffix(d), _suffix(d)) == ('', said)


@pytest.mark.asyncio
@pytest.mark.parametrize('types, one', [(('LMT', 'STP'), True), (('TRAIL', 'LMT'), True), (('STP', 'STP PRT'), False), (('STP PRT', 'LMT'), True), (('STP', 'MKT'), False), (('LMT', 'LMT'), False), (('STP LMT', 'MOC'), False)])
async def test_only_a_stop_and_a_limit_are_alternatives(desk, types, one):  # noqa: F811
    """Whatever was no stop of the four that were known was taken for a target: a stop beside a market order (the twenty-second review)."""
    d = _pulses(desk(aaa=65))
    for number, kind in enumerate(types):
        leg = d.gateway.other_order(AAA, 'SELL', 65, order_id=4932 + number, order_type=kind)
        leg.orderType, leg.parentId, leg.ocaGroup, leg.ocaType = kind, 4931, '1156357420', 3       # the gateway of these tests makes four types itself
    await d.connect_time_read()
    assert (_suffix(d), _suffix(d)) == ('', '' if one else f' exits_over=[{AAA.conId}:130/65]')


@pytest.mark.asyncio
async def test_of_a_currency_pair_nothing_is_said(desk):  # noqa: F811
    """20,000 AUD were bought with a target and a stop: `exits_over=[14433401:20000/0]` in every pulse, for IB reports no position of a pair (paper, 2026-12-24)."""
    d = _pulses(desk(aaa=65))
    pair = Contract(conId=14433401, symbol='AUD', secType='CASH', exchange='IDEALPRO', currency='USD')
    for number, contract in ((4956, pair), (4957, AAA)):
        d.gateway.other_order(contract, 'SELL', 20000, order_id=number, order_type='STP')
    await d.connect_time_read()
    assert (_suffix(d), _suffix(d)) == ('', f' exits_over=[{AAA.conId}:20000/65]')


@pytest.mark.asyncio
async def test_two_stops_of_one_group_and_of_two_parents_are_two_exits(desk):  # noqa: F811
    """Type 3 reduces the others when one fills, and does not keep both from filling: only the two legs of ONE bracket are taken for one (the twentieth review)."""
    d = _pulses(desk(aaa=65))
    for number, parent in ((4932, 4931), (4942, 4941)):
        stop = d.gateway.other_order(AAA, 'SELL', 65, order_id=number, order_type='STP')
        stop.parentId, stop.ocaGroup, stop.ocaType = parent, 'one group', 3
    await d.connect_time_read()
    assert (_suffix(d), _suffix(d)) == ('', f' exits_over=[{AAA.conId}:130/65]')


@pytest.mark.asyncio
async def test_an_exception_in_the_comparison_costs_the_suffix_and_never_the_pulse(desk, caplog, monkeypatch):  # noqa: F811
    d = _pulses(desk(aaa=140))
    await d.protect(AAA, 140)
    d.positions[AAA.conId] = 40
    _line(d, caplog)
    assert _line(d, caplog).endswith(f' exits_over=[{AAA.conId}:140/40]')

    def broken(positions, orders):
        raise LookupError('the comparison is broken')

    monkeypatch.setattr(trading_runtime, 'exits_exceeding_position', broken)
    line = _line(d, caplog)
    assert line.startswith('pulse ib_connected=True') and 'exits_over' not in line
    said = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert len(said) == 1 and 'LookupError: the comparison is broken' in said[0] and 'pulse failed' not in said[0]
    _line(d, caplog)
    assert [record for record in caplog.records if record.levelno >= logging.WARNING] == [], 'said once'

    monkeypatch.undo()                                  # and the count starts again when it can be asked
    d.trader._probe_link = lambda: None
    assert 'exits_over' not in _line(d, caplog)
    assert _line(d, caplog).endswith(f' exits_over=[{AAA.conId}:140/40]')


@pytest.mark.asyncio
async def test_an_order_list_that_cannot_be_read_says_nothing(desk):  # noqa: F811
    d = _pulses(desk(aaa=140))
    await d.protect(AAA, 140)
    d.positions[AAA.conId] = 40
    assert (_suffix(d), _suffix(d)) == ('', f' exits_over=[{AAA.conId}:140/40]')
    d.ib.openTrades = lambda: None                      # not a list of orders
    assert _suffix(d) == ''
    del d.ib.openTrades
    assert (_suffix(d), _suffix(d)) == ('', f' exits_over=[{AAA.conId}:140/40]')
