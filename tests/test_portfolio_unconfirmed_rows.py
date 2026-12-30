"""`mmr portfolio` says which of its rows the broker does not confirm (BUG-295).

When ``ib.portfolio()`` lists nothing, the portfolio summary is answered from
MMR's own memory: a cache that never removes an entry and has no account
filter (``Trader._get_portfolio_summary_sync``). The rows stay - the owner
decided that exits keep them (decision 11) - and until this repair nothing told
them from holdings: the trader's log said nothing when it answered from memory
(only a read that RAISED was logged), and ``mmr portfolio`` printed shares sold
while MMR was not listening, and another account's rows, exactly like the
rest.

What is held here:

  * trader_service logs ONE WARNING when the summary is answered from memory
    and a remembered row claims a size (or states none): it names those rows
    (symbol, conId, size, account), once per distinct set per process. Rows of
    size zero - the ordinary last marks of closed positions - are not named,
    so a flat account is not noisy. The summary lists the rows it listed.
  * ``mmr portfolio`` also asks the server's positions read - what the server
    judges an order against - and marks every row that read does not report:
    an additive key in ``--json``, a column in ``--table``, a line on the
    card, and one line that names ``mmr positions``. No row is left out.
  * a positions read that cannot be read marks nothing, and the command says
    so.
  * the second read is the RAW one: ``MMR.positions()`` rewrites the row
    numbers of the interactive prompt, and ``close N`` must go on meaning the
    row of the table that was shown.
  * nothing is sent by any of it.

The mark is a report: it says what the positions read reported, not that the
row is wrong (it can itself be behind for a moment after a fill).
"""
import io
import json
import logging
import re
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Optional
from unittest.mock import MagicMock

import pandas as pd
import pytest
from ib_async import Position, Stock
from rich.console import Console

from command_harness import (ACCOUNT as DESK_ACCOUNT, AMD, BHP_ASX, SHOP, Desk, Holding, _the_cli, a_wide_screen,
                             no_role_and_no_key, rows_on_the_screen, run_cli, sdk_over)
from ib_boundary_harness import ACCOUNT, OTHER_ACCOUNT, reader_on as _trader, real_ib, reconnect as _reconnected

AIG = Stock('AIG', 'NYSE', 'USD', conId=61319701)
XOM = Stock('XOM', 'NYSE', 'USD', conId=13977)
BHP = Stock('BHP', 'ASX', 'AUD', conId=4036812)

SAID = 'answered from memory'           # the words of the new WARNING


def _said(caplog):
    return [record for record in caplog.records if SAID in record.getMessage()]


def _rows(summary):
    return sorted((row.account, row.contract.symbol, row.position) for row in summary)


# ---------------------------------------------------------------------------
# trader_service: the log line
# ---------------------------------------------------------------------------

def _remembering_after_a_reconnect():
    """The documented reason for the fall-back: reconnected, and nothing has arrived on the
    new connection yet. AIG is remembered from the old one."""
    old, old_gateway = real_ib()
    trader = _trader(old, synced=False)
    old_gateway.portfolio(ACCOUNT, AIG, '11')
    old_gateway.drop_socket()
    fresh, _ = real_ib()
    trader.client = SimpleNamespace(ib=fresh)
    assert fresh.portfolio() == []
    return trader


class TestTheTraderSaysWhenItAnswersFromMemory:
    def test_one_warning_names_the_remembered_row_and_the_summary_lists_what_it_listed(self, caplog):
        trader = _remembering_after_a_reconnect()
        with caplog.at_level(logging.WARNING):
            summary = trader._get_portfolio_summary_sync()

        assert _rows(summary) == [(ACCOUNT, 'AIG', 11.0)]                # decision 11: the row stays
        line, = _said(caplog)
        assert line.levelno == logging.WARNING
        text = line.getMessage()
        assert 'AIG' in text and str(AIG.conId) in text and ACCOUNT in text and re.search(r'\b11\b', text)
        assert 'mmr positions' in text

    def test_the_same_set_is_said_once_per_process(self, caplog):
        trader = _remembering_after_a_reconnect()
        with caplog.at_level(logging.WARNING):
            answers = [_rows(trader._get_portfolio_summary_sync()) for _ in range(5)]
        assert answers == [[(ACCOUNT, 'AIG', 11.0)]] * 5
        assert len(_said(caplog)) == 1

    def test_another_set_is_said_once_more_and_another_accounts_row_is_named_with_its_account(self, caplog):
        # Two managed accounts under one login. The other account's item is in MMR's memory
        # (the cache has no account filter) and never in the pinned account's live list.
        ib, gateway = real_ib()
        trader = _trader(ib)
        gateway.portfolio(OTHER_ACCOUNT, XOM, '5000')
        with caplog.at_level(logging.WARNING):
            assert _rows(trader._get_portfolio_summary_sync()) == [(OTHER_ACCOUNT, 'XOM', 5000.0)]
            first, = _said(caplog)
            assert OTHER_ACCOUNT in first.getMessage() and 'XOM' in first.getMessage() and '5000' in first.getMessage()

            gateway.portfolio(OTHER_ACCOUNT, XOM, '4000')                 # the set is another one now
            trader._get_portfolio_summary_sync()
            trader._get_portfolio_summary_sync()
            assert len(_said(caplog)) == 2 and '4000' in _said(caplog)[1].getMessage()

            gateway.portfolio(OTHER_ACCOUNT, XOM, '5000')                 # a set that was already said
            trader._get_portfolio_summary_sync()
            assert len(_said(caplog)) == 2

    def test_rows_of_size_zero_are_not_named_so_a_flat_account_is_not_noisy(self, caplog):
        # The ordinary last mark of a closed position: ib_async drops the item, the cache keeps a
        # zero row, and the fall-back serves it (the CLI's table drops it).
        ib, gateway = real_ib()
        trader = _trader(ib)
        gateway.portfolio(ACCOUNT, AIG, '11')
        gateway.portfolio(ACCOUNT, AIG, '0')
        assert ib.portfolio(ACCOUNT) == []
        with caplog.at_level(logging.WARNING):
            assert _rows(trader._get_portfolio_summary_sync()) == [(ACCOUNT, 'AIG', 0.0)]
        assert _said(caplog) == []

    def test_only_the_rows_that_claim_a_size_are_named(self, caplog):
        ib, gateway = real_ib()
        trader = _trader(ib)
        gateway.portfolio(ACCOUNT, AIG, '11')
        gateway.portfolio(ACCOUNT, AIG, '0')                              # closed: a zero row is remembered
        gateway.portfolio(OTHER_ACCOUNT, XOM, '5000')                     # remembered with a size
        with caplog.at_level(logging.WARNING):
            assert len(trader._get_portfolio_summary_sync()) == 2
        text = _said(caplog)[0].getMessage()
        assert 'XOM' in text and 'AIG' not in text and len(_said(caplog)) == 1

    def test_a_remembered_row_that_states_no_size_is_named(self, caplog):
        ib, gateway = real_ib()
        trader = _trader(ib)
        gateway.portfolio(OTHER_ACCOUNT, XOM, None)                       # a message with no size
        with caplog.at_level(logging.WARNING):
            assert len(trader._get_portfolio_summary_sync()) == 1
        line, = _said(caplog)
        assert 'XOM' in line.getMessage() and 'no size stated' in line.getMessage()

    def test_a_summary_the_broker_answers_says_nothing(self, caplog):
        ib, gateway = real_ib()
        trader = _trader(ib)
        gateway.portfolio(ACCOUNT, AIG, '11')
        gateway.portfolio(OTHER_ACCOUNT, XOM, '5000')
        with caplog.at_level(logging.WARNING):
            assert _rows(trader._get_portfolio_summary_sync()) == [(ACCOUNT, 'AIG', 11.0)]
        assert _said(caplog) == []

    def test_a_read_that_raises_keeps_its_own_line_and_gets_no_second_one(self, caplog):
        ib, gateway = real_ib()
        trader = _trader(ib)
        gateway.portfolio(ACCOUNT, AIG, '11')
        trader.client = SimpleNamespace(ib=SimpleNamespace(portfolio=MagicMock(side_effect=ConnectionError('closed'))))
        with caplog.at_level(logging.WARNING):
            assert _rows(trader._get_portfolio_summary_sync()) == [(ACCOUNT, 'AIG', 11.0)]
        assert 'ib.portfolio() failed, falling back to local cache' in caplog.text
        assert _said(caplog) == []

    def test_a_row_that_cannot_be_described_costs_the_summary_nothing(self, caplog):
        """The line is a report. A remembered item the line cannot describe is still listed,
        as it was, and the summary raises nothing."""
        class NoWords:
            def __str__(self):
                raise RuntimeError('an account that cannot be written out')

            def __repr__(self):
                return repr(ACCOUNT)

        trader = _remembering_after_a_reconnect()
        item, = trader.portfolio.get_portfolio_items()
        odd = SimpleNamespace(contract=item.contract, position=item.position, marketValue=item.marketValue,
                              averageCost=item.averageCost, unrealizedPNL=0.0, realizedPNL=0.0,
                              account=NoWords(), marketPrice=item.marketPrice)
        trader.portfolio.get_portfolio_items = lambda: [odd]
        with caplog.at_level(logging.WARNING):
            summary = trader._get_portfolio_summary_sync()
        assert [(row.contract.symbol, row.position) for row in summary] == [('AIG', 11.0)]
        assert _said(caplog) == []


# ---------------------------------------------------------------------------
# `mmr portfolio`: the mark
# ---------------------------------------------------------------------------

@dataclass
class Service(Desk):
    """A trader_service whose positions read is ``Trader.get_positions``'s: the trading
    account's rows only. ``gone``: instruments it no longer reports (sold while MMR was not
    listening). ``flat``: instruments it reports with a size of zero."""
    gone: tuple = ()
    flat: tuple = ()
    positions_error: Optional[Exception] = None

    def get_positions(self):
        if self.positions_error is not None:
            raise self.positions_error
        return [Position(holding.account, holding.listing.held_contract(),
                         0.0 if holding.listing in self.flat else holding.position, holding.cost)
                for holding in self.holdings
                if holding.account == DESK_ACCOUNT and holding.listing not in self.gone]


def _holdings():
    """Three rows; the table lists them by daily P&L, best first: AMD, SHOP, BHP."""
    return [Holding(AMD, 100.0, 90.0, daily_pnl=40.0, avg_cost=80.0),
            Holding(SHOP, 50.0, 50.0, daily_pnl=30.0, avg_cost=40.0),
            Holding(BHP_ASX, 200.0, 22.0, daily_pnl=20.0, avg_cost=20.0)]


def _json_of(capsys):
    return json.loads(capsys.readouterr().out.strip().splitlines()[-1])


def _portfolio_json(server, capsys):
    with no_role_and_no_key():
        mmr, rpc = sdk_over(server)
        assert run_cli(mmr, ['portfolio']) is True
    return _json_of(capsys), mmr, rpc


class TestTheJsonDocument:
    def test_a_row_the_positions_read_reports_is_not_marked_and_there_is_no_note(self, capsys):
        payload, _mmr, rpc = _portfolio_json(Service(holdings=_holdings()), capsys)
        assert [(row['symbol'], row['unconfirmed']) for row in payload['data']] == [
            ('AMD', False), ('SHOP', False), ('BHP', False)]
        assert 'notes' not in payload and payload['title'] == 'Portfolio'
        assert rpc.changes() == []

    def test_a_row_the_positions_read_does_not_report_is_marked_and_no_row_is_left_out(self, capsys):
        payload, _mmr, rpc = _portfolio_json(Service(holdings=_holdings(), gone=(SHOP,)), capsys)
        assert [(row['#'], row['symbol'], row['position'], row['unconfirmed']) for row in payload['data']] == [
            (1, 'AMD', 100.0, False), (2, 'SHOP', 50.0, True), (3, 'BHP', 200.0, False)]
        note, = payload['notes']
        assert 'mmr positions' in note and '1 row' in note
        assert rpc.changes() == []                                        # a read: nothing was sent

    def test_another_accounts_row_is_marked(self, capsys):
        holdings = _holdings() + [Holding(AMD, 5000.0, 90.0, daily_pnl=10.0, account='DU_SOMEONE_ELSE')]
        payload, _mmr, _rpc = _portfolio_json(Service(holdings=holdings), capsys)
        assert [(row['account'], row['symbol'], row['unconfirmed']) for row in payload['data']] == [
            (DESK_ACCOUNT, 'AMD', False), (DESK_ACCOUNT, 'SHOP', False), (DESK_ACCOUNT, 'BHP', False),
            ('DU_SOMEONE_ELSE', 'AMD', True)]                             # the same instrument, the other account

    def test_a_size_of_zero_in_the_positions_read_confirms_nothing(self, capsys):
        payload, _mmr, _rpc = _portfolio_json(Service(holdings=_holdings(), flat=(BHP_ASX,)), capsys)
        assert {row['symbol']: row['unconfirmed'] for row in payload['data']} == {
            'AMD': False, 'SHOP': False, 'BHP': True}

    def test_an_empty_positions_read_marks_every_row(self, capsys):
        # What the server would judge an order against: nothing held. Said, never hidden.
        payload, _mmr, _rpc = _portfolio_json(Service(holdings=_holdings(), gone=(AMD, SHOP, BHP_ASX)), capsys)
        assert [row['unconfirmed'] for row in payload['data']] == [True, True, True]
        assert '3 rows' in payload['notes'][0]

    @pytest.mark.parametrize('error', [ConnectionError('socket closed'), TimeoutError('get_positions timed out'),
                                       RuntimeError('cache unreadable')])
    def test_positions_that_cannot_be_read_mark_nothing_and_the_command_says_so(self, error, capsys):
        payload, _mmr, rpc = _portfolio_json(Service(holdings=_holdings(), positions_error=error), capsys)
        assert [row['symbol'] for row in payload['data']] == ['AMD', 'SHOP', 'BHP']       # the rows, as they were
        assert all('unconfirmed' not in row for row in payload['data'])
        note, = payload['notes']
        assert 'could not be read' in note and 'no row is marked' in note and 'mmr positions' in note
        assert type(error).__name__ in note
        assert rpc.changes() == []

    def test_an_answer_that_is_not_a_list_of_positions_marks_nothing(self, capsys):
        server = Service(holdings=_holdings())
        server.get_positions = lambda: 'not a list of positions'
        payload, _mmr, _rpc = _portfolio_json(server, capsys)
        assert all('unconfirmed' not in row for row in payload['data'])
        assert 'could not be read' in payload['notes'][0]

    def test_an_empty_portfolio_asks_nothing_more(self, capsys):
        payload, _mmr, rpc = _portfolio_json(Service(holdings=[]), capsys)
        assert payload == {'data': [], 'title': 'Portfolio'}
        assert rpc.sent('get_positions') == []


class TestTheSecondReadIsTheRawOne:
    def test_the_row_numbers_stay_those_of_the_table_that_was_shown(self, capsys):
        """`MMR.positions()` rewrites the map behind `close N` (it orders by currency: BHP in
        AUD would become row 1). The portfolio table orders by daily P&L: AMD is row 1."""
        with no_role_and_no_key():
            mmr, rpc = sdk_over(Service(holdings=_holdings(), gone=(SHOP,)))
            mmr.positions = MagicMock(side_effect=AssertionError('MMR.positions() rewrites the row numbers'))
            assert run_cli(mmr, ['portfolio'], interactive=True) is True
        payload = _json_of(capsys)
        assert mmr._position_map == {1: 'AMD', 2: 'SHOP', 3: 'BHP'}
        assert {row['#']: row['symbol'] for row in payload['data']} == mmr._position_map
        assert [call.method for call in rpc.calls if call.method != 'get_status'] == [
            'get_portfolio_summary', 'get_positions', 'get_pairs_held']            # the last for the note of a currency pair

    def test_asking_the_sdk_leaves_the_row_numbers_alone(self):
        with no_role_and_no_key():
            mmr, _rpc = sdk_over(Service(holdings=_holdings(), gone=(SHOP,)))
            frame = mmr.portfolio()
            before = dict(mmr._position_map)
            assert mmr.unconfirmed_portfolio_rows(frame) == [False, True, False]
            assert mmr._position_map == before == {1: 'AMD', 2: 'SHOP', 3: 'BHP'}

    def test_positions_that_arrive_as_plain_lists_are_read_like_records(self):
        # msgpack may hand a NamedTuple back as a plain list (as `MMR.positions` allows for).
        server = Service(holdings=_holdings(), gone=(SHOP,))
        records = server.get_positions()
        server.get_positions = lambda: [[p.account, p.contract, p.position, p.avgCost] for p in records]
        with no_role_and_no_key():
            mmr, _rpc = sdk_over(server)
            assert mmr.unconfirmed_portfolio_rows(mmr.portfolio()) == [False, True, False]


class TestWhatIsOnTheScreen:
    def _table(self, server, capsys):
        with no_role_and_no_key(), a_wide_screen():
            mmr, rpc = sdk_over(server)
            assert run_cli(mmr, ['portfolio', '--table'], json_mode=False) is True
        printed = capsys.readouterr().out
        return printed, rows_on_the_screen(printed), rpc

    def test_the_table_has_a_column_that_marks_the_row(self, capsys):
        printed, rows, rpc = self._table(Service(holdings=_holdings(), gone=(SHOP,)), capsys)
        assert [(row['symbol'], row['unconfirmed']) for row in rows] == [
            ('AMD', ''), ('SHOP', 'not confirmed'), ('BHP', '')]
        assert 'mmr positions' in printed and '1 row' in printed
        assert rpc.changes() == []

    def test_a_table_with_nothing_to_mark_is_the_table_it_was(self, capsys):
        printed, rows, _rpc = self._table(Service(holdings=_holdings()), capsys)
        assert [row['symbol'] for row in rows] == ['AMD', 'SHOP', 'BHP']
        assert all('unconfirmed' not in row for row in rows)
        assert 'mmr positions' not in printed and 'not confirmed' not in printed

    def test_the_table_says_when_the_positions_could_not_be_read(self, capsys):
        server = Service(holdings=_holdings(), positions_error=ConnectionError('socket [closed]'))
        printed, rows, _rpc = self._table(server, capsys)
        assert [row['symbol'] for row in rows] == ['AMD', 'SHOP', 'BHP']
        assert all('unconfirmed' not in row for row in rows)
        flat = re.sub(r'\s+', ' ', printed)
        assert 'could not be read' in flat and 'no row is marked' in flat and 'socket [closed]' in flat

    def test_the_cards_mark_the_row_and_carry_the_line(self, capsys):
        with no_role_and_no_key(), a_wide_screen():
            mmr, _rpc = sdk_over(Service(holdings=_holdings(), gone=(SHOP,)))
            assert run_cli(mmr, ['portfolio'], json_mode=False) is True
        printed = capsys.readouterr().out
        assert printed.count('not confirmed') == 2                        # the card, and the line under them
        assert 'mmr positions' in printed

    def test_one_card_says_it_and_its_neighbour_does_not(self):
        cli = _the_cli()

        def card(unconfirmed):
            frame = pd.DataFrame([{'symbol': 'AAA', 'conId': 1, 'position': 10.0, 'mktPrice': 5.0, 'avgCost': 4.0,
                                   'marketValue': 50.0, 'unrealizedPNL': 10.0, 'dailyPNL': 0.0, '%': 25.0,
                                   'unconfirmed': unconfirmed}])
            out = io.StringIO()
            Console(file=out, width=120, force_terminal=False, color_system=None).print(
                cli._build_portfolio_cards(frame))
            return out.getvalue()

        assert 'not confirmed' in card(True) and 'not confirmed' not in card(False)
        assert 'Return: +25.00%' in re.sub(r'\s+', ' ', card(True))       # the card is otherwise the card it was


# ---------------------------------------------------------------------------
# Both together: the real readers of the trader behind the command
# ---------------------------------------------------------------------------

def test_rows_remembered_across_a_reconnect_are_marked_and_the_trader_names_them(capsys, caplog):
    """AIG and XOM were held when the socket dropped; XOM was sold while MMR was down. The new
    connection has synced its positions (AIG only) and no portfolio item has arrived yet, so the
    summary is answered from memory: AIG, XOM, and the other account's BHP."""
    old, old_gateway = real_ib()
    trader = _trader(old)
    for contract, size in ((AIG, '11'), (XOM, '30')):
        old_gateway.portfolio(ACCOUNT, contract, size)
        old_gateway.position(ACCOUNT, contract, size)
    old_gateway.portfolio(OTHER_ACCOUNT, BHP, '700')
    old_gateway.drop_socket()
    fresh, gateway = _reconnected(trader)
    gateway.position(ACCOUNT, AIG, '11')
    assert fresh.portfolio(ACCOUNT) == []

    server = Desk(holdings=[])
    server.get_portfolio_summary = trader._get_portfolio_summary_sync
    server.get_positions = trader.get_positions
    with no_role_and_no_key(), caplog.at_level(logging.WARNING):
        mmr, rpc = sdk_over(server)
        assert run_cli(mmr, ['portfolio']) is True
    payload = _json_of(capsys)

    assert sorted((row['account'], row['symbol'], row['position'], row['unconfirmed']) for row in payload['data']) == [
        (ACCOUNT, 'AIG', 11.0, False), (ACCOUNT, 'XOM', 30.0, True), (OTHER_ACCOUNT, 'BHP', 700.0, True)]
    assert '2 rows' in payload['notes'][0] and 'mmr positions' in payload['notes'][0]
    line, = _said(caplog)
    assert all(symbol in line.getMessage() for symbol in ('AIG', 'XOM', 'BHP'))
    assert rpc.changes() == []
