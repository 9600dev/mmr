"""The marks of `mmr portfolio` change no exit (BUG-295, BUG-405).

Two reports were added to the portfolio view: which of its rows the server's
positions read does not report (and one WARNING in the trader's log when the
summary is answered from memory), and "n/a" in place of a Return % for a
contract with a multiplier. The summary they are added to is what ``close``,
``close-all-positions``, ``protect`` and ``resize-positions`` size their
orders from, and the frame ``MMR.portfolio`` builds gained two columns. So:
six exits, through the real stack (tests/test_stale_portfolio_row_at_the_broker.py
says what is real: the CLI, the SDK, the RPC handlers, ``Trader``, the event
store and ib_async's ``IB``), IN THE STATE THE REPORTS ARE ABOUT - the summary
answered from memory: the held position's own row, the row of a position sold
while MMR was not listening, another account's row. Each exit is sent after
the operator looked (`mmr portfolio`, which now makes the second read and
marks two of the three rows).

What reaches the broker is written out below, frame by frame. THE SAME FILE
WAS RUN ON THE TREE BEFORE THE REPAIR (the unit's base): every test of
``TestTheExitsAreTheExitsTheyWere`` passes there unchanged; the test of
``TestTheStateTheyWereSentIn`` is the one that arrived with the repair and
fails there.
"""
import logging

import pytest

from test_stale_portfolio_row_at_the_broker import (AIG, AUDIT, ME, OUR_AUDIT, STALE_AIG, THEIR_XOM, THEM, _observe)

# 100 AUDIT are held and reported by the positions read. The summary is answered from memory.
REMEMBERED = dict(held=100, cache=[OUR_AUDIT, STALE_AIG, THEIR_XOM])
LISTED = [(ME, 'AUDIT', 100.0), (ME, 'AIG', 11.0), (THEM, 'XOM', 5000.0)]
LOOK = 'portfolio'

EXITS = {
    'a plain close': (
        [LOOK, 'close AUDIT --yes'],
        ['MKT SELL 100 AUDIT DAY for global [exit]'], []),
    'a partial close': (
        [LOOK, 'sell AUDIT --market --quantity 40'],
        ['MKT SELL 40 AUDIT DAY for global [exit]'], [('AUDIT', 100.0)]),
    'an exit beside a working stop': (
        ['protect AUDIT --stop 8', LOOK, 'close AUDIT --yes'],
        ['STP SELL 100 AUDIT stop 8 GTC [exit]', 'cancel 0', 'MKT SELL 100 AUDIT DAY for global [exit]'], []),
    'the reduction half of a position-crossing order': (
        [LOOK, 'sell AUDIT --market --quantity 150'],
        ['MKT SELL 100 AUDIT DAY for global [exit]', 'MKT SELL 50 AUDIT DAY for global [opening]'], []),
    'a stop on the held position': (
        [LOOK, 'protect AUDIT --stop 8'],
        ['STP SELL 100 AUDIT stop 8 GTC [exit]'], [('AUDIT', 100.0)]),
    'every position closed': (
        [LOOK, 'close-all-positions --yes'],
        ['MKT SELL 100 AUDIT DAY for global [exit]'], []),
}


class TestTheExitsAreTheExitsTheyWere:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('name', list(EXITS))
    async def test_what_reaches_the_broker_after_the_operator_looked(self, tmp_path, name):
        steps, sent, held_after = EXITS[name]
        seen = await _observe(tmp_path, REMEMBERED, steps)
        assert seen.listed == LISTED                        # every row is still listed (decision 11)
        assert seen.sent == sent
        assert [order for order in seen.sent if 'XOM' in order or 'AIG' in order] == []
        if name in ('a plain close', 'an exit beside a working stop', 'every position closed'):
            assert seen.held == [('AUDIT', 100.0)]          # (this gateway reports no fill: the order is working)

    @pytest.mark.asyncio
    async def test_a_strategys_holding_is_handed_to_its_executor(self, tmp_path):
        """`close` of a holding a strategy attributes to itself goes through that strategy's
        executor, whether or not the operator looked first."""
        holdings = [{'strategy': 'orb_x', 'conid': AUDIT.conId, 'quantity': 100.0}]
        looked = await _observe(tmp_path / 'looked', REMEMBERED, [LOOK, 'close AUDIT --yes'], strategy_holdings=holdings)
        blind = await _observe(tmp_path / 'blind', REMEMBERED, ['close AUDIT --yes'], strategy_holdings=holdings)
        assert looked.handed == blind.handed == [('orb_x', AUDIT.conId)]
        assert looked.sent == blind.sent
        assert looked.calls == blind.calls

    @pytest.mark.asyncio
    @pytest.mark.parametrize('name', list(EXITS))
    async def test_looking_first_changes_nothing_that_is_sent(self, tmp_path, name):
        steps, _sent, _held = EXITS[name]
        looked = await _observe(tmp_path / 'looked', REMEMBERED, steps)
        blind = await _observe(tmp_path / 'blind', REMEMBERED, [step for step in steps if step != LOOK])
        assert looked.sent == blind.sent and looked.working == blind.working and looked.held == blind.held
        assert looked.calls == blind.calls

    @pytest.mark.asyncio
    async def test_a_close_of_the_row_that_is_marked_is_asked_for_as_it_was(self, tmp_path):
        """The mark is a report. `close AIG` - a row the positions read does not report - is
        still asked of the server, sized from the row; the server finds nothing held and sends
        nothing (decision 25: a close only reduces)."""
        seen = await _observe(tmp_path, REMEMBERED, [LOOK, 'close AIG --yes'])
        assert seen.calls[-1] == ('place_order_simple', 'SELL', 11.0)
        assert seen.sent == [] and seen.held == [('AUDIT', 100.0)]


class TestTheStateTheyWereSentIn:
    @pytest.mark.asyncio
    async def test_the_view_marked_two_of_the_three_rows_and_the_trader_said_so_once(self, tmp_path, caplog):
        with caplog.at_level(logging.WARNING):
            seen = await _observe(tmp_path, REMEMBERED, [LOOK, 'close AUDIT --yes'])
        view = seen.replies[0]
        assert {(row['account'], row['symbol']): row['unconfirmed'] for row in view['data']} == {
            (ME, 'AUDIT'): False, (ME, 'AIG'): True, (THEM, 'XOM'): True}
        assert 'mmr positions' in view['notes'][0]
        said = [record.getMessage() for record in caplog.records if 'answered from memory' in record.getMessage()]
        assert len(said) == 1 and all(name in said[0] for name in ('AUDIT', 'AIG', 'XOM'))
        assert seen.read[:2] == ['get_portfolio_summary', 'get_positions']            # the look: two reads
        assert seen.sent == ['MKT SELL 100 AUDIT DAY for global [exit]']
