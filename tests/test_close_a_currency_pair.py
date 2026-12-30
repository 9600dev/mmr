"""`mmr close AUDUSD` closes a pair that is held, and `mmr positions` lists it (2026-12-29).

IBKR's list of positions leaves out the first trade in a pair, so 40,000 AUD.USD that MMR had bought were in no table and
`close` said "no open position". The trader knows them by its own fills (tests/test_pair_holding.py); an order that sells them
was an exit already. The desk that held them had to end its session with a proposal and its approval."""
import json

import pandas as pd
import pytest

from command_harness import AMD, AMD_CALL, AUDUSD, LISTINGS, SHOP, Desk, Holding, run_cli, sdk_over
from trader.sdk import rows_named


def _desk(pair=40_000.0, listed=False, **more):
    pairs = [Holding(AUDUSD, pair, 0.6495)] if pair else []
    shares = [Holding(AMD, 11.0, 200.0), Holding(SHOP, -40.0, 90.0)]
    return Desk(holdings=shares + [Holding(AUDUSD, pair, 0.6495, in_summary=False)] * listed, unlisted_pairs=[] if listed else pairs,
                listings=LISTINGS + (AUDUSD,), **more)


def _reply(capsys):
    said = capsys.readouterr()
    return json.loads(said.out)


@pytest.mark.parametrize('listed', [False, True], ids=['IBKR leaves it out', 'IBKR lists it'])
@pytest.mark.parametrize('typed, pair, action, size', [
    ('AUDUSD', 40_000.0, 'SELL', 40_000.0), ('aud/usd', 40_000.0, 'SELL', 40_000.0), ('AUD.USD', -20_000.0, 'BUY', 20_000.0),
    ('--conid 14433401', 40_000.0, 'SELL', 40_000.0), ('AUDUSD --quantity 15000', 40_000.0, 'SELL', 15_000.0), ('AUDUSD --quantity 90000', 40_000.0, 'SELL', 40_000.0)])
def test_a_pair_is_closed_by_its_name(capsys, listed, typed, pair, action, size):
    mmr, rpc = sdk_over(_desk(pair, listed))
    run_cli(mmr, f'close {typed} --yes'.split())
    sent = rpc.only('place_order_simple')
    assert (sent.con_id, sent['contract'].secType, sent['contract'].exchange) == (14433401, 'CASH', 'IDEALPRO')
    assert (sent['action'], sent['quantity'], sent['market_order'], sent['reduce_only']) == (action, size, True, True)
    assert '"success": true' in capsys.readouterr().out


def test_the_other_side_of_the_name_is_not_it(capsys):
    mmr, rpc = sdk_over(_desk())
    run_cli(mmr, 'close AUD --yes'.split())
    reply = _reply(capsys)
    assert rpc.orders() == [] and reply['success'] is False
    assert 'Held on AUD: AUD.USD - `close --conid 14433401` closes it' in reply['message']


@pytest.mark.parametrize('typed', ['USDAUD', 'EURUSD', 'NOSUCH', '--conid 999'])
def test_what_is_not_held_is_not_closed(capsys, typed):
    mmr, rpc = sdk_over(_desk())
    run_cli(mmr, f'close {typed} --yes'.split())
    assert rpc.orders() == [] and 'no open position' in _reply(capsys)['message']


def test_the_pairs_are_asked_for_when_nothing_else_has_the_name(capsys):
    """The close of anything else makes the reads it made."""
    mmr, rpc = sdk_over(_desk())
    for typed in ('AMD', 'SHOP --quantity 4'):
        run_cli(mmr, f'close {typed} --yes'.split())
    assert len(rpc.sent('place_order_simple')) == 2 and rpc.sent('get_pairs_held') == []


def test_a_trader_that_cannot_say_which_pairs_are_held(capsys, caplog):
    desk = _desk()
    desk.get_pairs_held = lambda: (_ for _ in ()).throw(ConnectionError('gone'))
    mmr, rpc = sdk_over(desk)
    run_cli(mmr, 'close AUDUSD --yes'.split())
    assert rpc.orders() == [] and 'could not say which currency pairs are held' in caplog.text and 'gone' in caplog.text
    caplog.clear()
    assert len(mmr.positions_with_pairs()) == 2 and 'may be missing from this list' in caplog.text


def test_a_trader_of_before_has_none(caplog):
    desk = _desk()
    desk.get_pairs_held = lambda: (_ for _ in ()).throw(AttributeError("'TraderServiceApi' has no attribute 'get_pairs_held'"))
    mmr, _ = sdk_over(desk)
    assert mmr.pairs_held().empty and len(mmr.positions_with_pairs()) == 2 and caplog.text == ''


@pytest.mark.parametrize('listed', [False, True], ids=['IBKR leaves it out', 'IBKR lists it'])
def test_the_positions_have_the_pair_and_a_row_number(capsys, listed):
    mmr, rpc = sdk_over(_desk(listed=listed))
    run_cli(mmr, ['positions'])
    rows = {row['symbol']: row for row in _reply(capsys)['data']}
    assert (rows['AUD.USD']['position'], rows['AUD.USD']['avgCost'], rows['AUD.USD']['secType']) == (40_000.0, 0.6495, 'CASH') and len(rows) == 3
    run_cli(mmr, ['close', str(rows['AUD.USD']['#']), '--yes'], interactive=True)
    assert (rpc.only('place_order_simple').con_id, rpc.only('place_order_simple')['quantity']) == (14433401, 40_000.0)


def test_a_pair_alone_is_the_whole_list():
    desk = _desk()
    desk.holdings.clear()
    mmr, _ = sdk_over(desk)
    assert list(mmr.positions_with_pairs()['symbol']) == ['AUD.USD'] and mmr._position_map == {1: 'AUD.USD'}


def test_the_sdk_finds_it_by_itself():
    mmr, rpc = sdk_over(_desk())
    assert mmr.close_position('AUDUSD').is_success() and rpc.only('place_order_simple')['quantity'] == 40_000.0


def test_the_question_counts_units(monkeypatch, capsys):
    import trader.mmr_cli as cli
    asked = []
    monkeypatch.setattr(cli, '_confirm', lambda question, yes: asked.append(question) or False)
    for desk, typed in ((_desk(), 'AUDUSD'), (_desk(), 'AMD'), (Desk(holdings=[Holding(AMD_CALL, 2.0, 5.0)]), '--conid 700001')):
        run_cli(sdk_over(desk)[0], f'close {typed}'.split(), json_mode=False)
    assert ['(40000 units)' in asked[0], '(11 shares)' in asked[1], '(2 contracts)' in asked[2]] == [True] * 3


@pytest.mark.parametrize('typed, found', [('AUDUSD', 1), ('AUD.USD', 1), ('aud/usd', 1), ('AUD', 0), ('BRKB', 0), ('BRK.B', 1), (None, 0)])
def test_only_a_pair_is_called_by_a_name_that_is_not_its_own(typed, found):
    frame = pd.DataFrame([{'symbol': 'AUD.USD', 'secType': 'CASH'}, {'symbol': 'BRK.B', 'secType': 'STK'}])
    assert len(rows_named(frame, typed)) == found and rows_named(frame[['symbol']], 'AUDUSD').empty


@pytest.mark.parametrize('shares', [True, False], ids=['beside shares', 'alone'])
def test_close_all_says_that_a_pair_is_still_held(capsys, shares):
    """It cancels every working order, the stop of the pair among them, and said nothing of the pair."""
    desk = _desk()
    if not shares:
        desk.holdings.clear()
    mmr, rpc = sdk_over(desk)
    run_cli(mmr, ['close-all-positions', '--yes'])
    reply = _reply(capsys)
    assert reply['pairs_still_held'] == {'AUD.USD': 40_000.0} and reply['success'] is True
    assert [call.con_id for call in rpc.orders()] == ([4391, 100003] if shares else [])
    assert max([place for place, call in enumerate(rpc.calls) if call in rpc.orders()], default=-1) < next(
        place for place, call in enumerate(rpc.calls) if call.method == 'get_pairs_held')                 # no close waits for it
    run_cli(mmr, ['close-all-positions', '--yes'], json_mode=False)
    printed = capsys.readouterr()
    said = ' '.join((printed.out + printed.err).split())
    assert 'AUD.USD: 40000 units are still held' in said and ('its stop went with the other orders' in said) is shares      # with nothing to close no order is cancelled


def test_close_all_with_no_pair_says_what_it_said(capsys, caplog):
    mmr, _ = sdk_over(_desk(pair=0))
    run_cli(mmr, ['close-all-positions', '--yes'])
    assert 'pairs_still_held' not in _reply(capsys)
    desk = _desk()
    desk.get_pairs_held = lambda: 1 / 0
    run_cli(sdk_over(desk)[0], ['close-all-positions', '--yes'])
    said = capsys.readouterr().out                            # the log of a test is written there too
    assert 'pairs_still_held' not in said and '"success": true' in said and 'could not be read' in caplog.text


# ── its stop is moved like that of a share: `protect AUDUSD --stop S --take-profit T` ──

@pytest.fixture
def quoted(monkeypatch):
    """A desk whose pair is quoted at 0.6500 to 0.6580, of which the ask is a target of its own; what was asked is written down."""
    from trader.sdk import MMR
    asked = []
    monkeypatch.setattr(MMR, 'snapshot', lambda self, symbol, **more: asked.append((symbol, more)) or {'bid': 0.65, 'ask': 0.6580})
    return asked


@pytest.mark.parametrize('typed, pair, sent', [
    ('AUDUSD --stop 0.6480', 40_000.0, [('SELL', 40_000.0, 'STP', 0.6480, 0.0)]),
    ('aud/usd --take-profit 0.6550', 40_000.0, [('SELL', 40_000.0, 'LMT', 0.0, 0.6550)]),
    ('--conid 14433401 --stop 0.6480 --take-profit 0.6550', 40_000.0, [('SELL', 40_000.0, 'STP', 0.6480, 0.0), ('SELL', 40_000.0, 'LMT', 0.0, 0.6550)]),
    ('AUD.USD --stop 0.6590 --action BUY --quantity 5000', -20_000.0, [('BUY', 5_000.0, 'STP', 0.6590, 0.0)])])
def test_a_pair_is_protected(capsys, quoted, typed, pair, sent):
    mmr, rpc = sdk_over(_desk(pair))
    run_cli(mmr, ['protect', *typed.split()])
    orders = rpc.sent('place_standalone_order')
    assert [(o['action'], o['quantity'], o['order_type'], o['aux_price'], o['limit_price']) for o in orders] == sent
    assert {(o.con_id, o['contract'].secType, o['contract'].exchange) for o in orders} == {(14433401, 'CASH', 'IDEALPRO')}
    assert _reply(capsys)['success'] is True and quoted == [('AUDUSD', {'sec_type': 'CASH'})]


@pytest.mark.parametrize('typed, said', [
    ('AUDUSD --stop 0.6510', 'at or above the market (0.65)'), ('AUDUSD --stop 0.6480 --quantity 50000', 'exceeds position size 40000'),
    ('AUDUSD --stop 0.6530 --action BUY --take-profit 0.6540', 'not on the other side'), ('EURUSD --stop 1.02', 'no open position found'), ('--conid 999 --stop 1.02', 'no such position with conId 999')])
def test_what_is_wrong_with_the_stop_of_a_pair_is_refused(capsys, quoted, typed, said):
    mmr, rpc = sdk_over(_desk())
    run_cli(mmr, ['protect', *typed.split()])
    assert rpc.orders() == [] and said in _reply(capsys)['message']


def test_a_pair_whose_price_is_not_known_is_protected_by_force_alone(capsys, monkeypatch):
    from trader.sdk import MMR
    monkeypatch.setattr(MMR, 'snapshot', lambda self, symbol, **more: {'bid': float('nan'), 'ask': 0.65})
    for force, orders in (([], 0), (['--force'], 1)):
        mmr, rpc = sdk_over(_desk())
        run_cli(mmr, ['protect', 'AUDUSD', '--stop', '0.6480', *force])
        assert len(rpc.orders()) == orders and _reply(capsys)['success'] is bool(orders)


def test_the_protection_of_a_share_asks_for_no_pair(capsys, quoted):
    mmr, rpc = sdk_over(_desk())
    run_cli(mmr, ['protect', 'AMD', '--stop', '190'])
    run_cli(mmr, ['protect', 'NOSUCH', '--stop', '190'])
    assert rpc.sent('get_pairs_held') == [] and quoted == [] and len(rpc.sent('place_standalone_order')) == 1


@pytest.mark.parametrize('shares', [True, False], ids=['beside shares', 'alone'])
def test_the_portfolio_says_that_a_pair_is_held_as_well(capsys, shares):
    desk = _desk(-20_000.0)
    if not shares:
        desk.holdings.clear()
    run_cli(sdk_over(desk)[0], ['portfolio'])
    said = _reply(capsys)
    assert len(said['data']) == (2 if shares else 0) and [note for note in said['notes'] if note.startswith('AUD.USD: 20000 units are held short')]
    run_cli(sdk_over(desk)[0], ['portfolio'], json_mode=False)
    printed = capsys.readouterr()
    assert 'AUD.USD: 20000 units are held short as well' in ' '.join((printed.out + printed.err).split())
    run_cli(sdk_over(_desk(pair=0))[0], ['portfolio'])
    assert not [note for note in _reply(capsys).get('notes', []) if 'AUD' in note]


def test_what_is_left_of_changed_money_is_in_the_list_and_in_no_note(capsys):
    """30 GBP were bought for a share in London, 13 sold again and 17 went for its costs: "17 units are held long" of an account that has none."""
    mmr, _ = sdk_over(_desk(17.0))
    run_cli(mmr, ['portfolio'])
    assert 'AUD.USD' not in capsys.readouterr().out
    run_cli(mmr, ['close-all-positions', '--yes'])
    assert 'pairs_still_held' not in _reply(capsys)
    run_cli(mmr, ['positions'])
    assert 'AUD.USD' in [row['symbol'] for row in _reply(capsys)['data']]
