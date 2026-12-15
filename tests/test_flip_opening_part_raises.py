"""A crossing order names its closing part whatever happens to its opening part (BUG-184).

An order larger than the position is placed as two parts: the closing part
first, then the opening part. On the approve path the call for the opening
part was unguarded: when something RAISED while it was being judged (a gate
input, a contract's multiplier, a failed self-check) the reply read
``UNKNOWN: intent ...: <the error>`` and named no order, and the journal
record held no outcome - neither said that the closing part was working at
the broker. The direct path (``mmr buy`` / ``sell``) has always caught the
same event.

Measured here: 100 held, SELL 150, the margin check raises for the opening
part after the closing 100 were placed.

The reply KEEPS ``UNKNOWN`` as its first word. The strategy executor files a
failed reply it cannot match to an order by its words, and "PARTIAL ... was
refused" with no word of doubt is "refused, nothing sent" to it: it would ask
for its close again beside the closing part already working.

The real Trader, chokepoint, coordinator and journals run throughout
(``in_memory_journal_world``); only the broker is a fake.
"""
import pytest

from in_memory_journal_world import desk, outcome_of
from trader.trading.submission_outcome import CLOSE, UNKNOWN, classify_submission

RAISED = 'probe: a gate input raised'


def _a_gate_input_raises_for_an_opening(d, monkeypatch):
    """The margin check is asked for openings only: an exit never reaches it."""
    async def margin_checks(contract, order):
        raise RuntimeError(RAISED)

    monkeypatch.setattr(d.server, 'margin_checks', margin_checks)


@pytest.mark.asyncio
@pytest.mark.parametrize('path', ['expressive', 'rpc_expressive'])
async def test_the_reply_and_the_journal_name_the_closing_part_when_the_opening_part_raises(monkeypatch, path):
    with desk({100: 100}) as d:
        _a_gate_input_raises_for_an_opening(d, monkeypatch)

        result = await d.ask(path, 'SELL', 150, 'the-flip')

        # What reached the broker: the closing part, and nothing else.
        assert d.sent() == [('SELL', 100.0)]
        row = d.server.server_order_journal().get('the-flip')
        reserved = [leg['orderId'] for leg in row['orders']]
        assert (row['status'], len(reserved)) == ('UNKNOWN', 1)

        # The reply names it: submitted, its order id and its quantity.
        outcome = outcome_of(result)
        assert outcome is not None, f'the reply names no order: {result.error}'
        assert outcome['reduction'] == {'status': 'SUBMITTED', 'quantity': 100.0, 'order_ids': reserved}
        assert (outcome['opening']['status'], outcome['opening']['quantity']) == ('UNKNOWN', 50.0)
        assert RAISED in str(outcome['opening']['error'])
        # ... and the journal record holds that outcome.
        assert row['outcome'] == outcome

        # The verdict is the one it was: UNKNOWN, first word, never "nothing was sent".
        assert not result.is_success()
        assert str(result.error).startswith('UNKNOWN: intent the-flip: ') and RAISED in str(result.error)
        assert 'reduction 100 submitted' in str(result.error)
        # ... and it says what is known of the opening part: an error ended
        # it, and no order of it was reserved under the request - not "an
        # order of it may be at the broker", which is said when one was.
        assert str(result.error) == (
            'UNKNOWN: intent the-flip: PARTIAL: flip split: reduction 100 submitted, but the opening '
            f'remainder of 50 was not placed (an error ended it; no order of it was reserved): {RAISED}')
        assert getattr(result, 'not_submitted', False) is False
        assert result.journal_status == 'UNKNOWN'
        # What the strategy executor makes of a close answered this way: held as
        # unknown, as before - never "refused, nothing sent".
        assert classify_submission(CLOSE, True, False, str(result.error), False, False) == UNKNOWN


@pytest.mark.asyncio
async def test_control_the_direct_path_has_always_answered_partly_placed(monkeypatch):
    with desk({100: 100}) as d:
        _a_gate_input_raises_for_an_opening(d, monkeypatch)

        result = await d.simple('SELL', 150, 'the-flip')

        assert d.sent() == [('SELL', 100.0)]
        row = d.server.server_order_journal().get('the-flip')
        assert (row['status'], len(row['orders'])) == ('PARTIAL', 1)
        outcome = outcome_of(result)
        assert outcome['reduction']['order_ids'] == [leg['orderId'] for leg in row['orders']]
        assert outcome['opening']['status'] == 'REJECTED' and RAISED in outcome['opening']['error']


@pytest.mark.asyncio
async def test_a_closing_part_that_fails_still_stops_the_opening_part(monkeypatch):
    """The guard is around the OPENING part only: a closing part that was not
    placed ends the order before the opening part is asked for, as before."""
    with desk({100: 100}) as d:
        _a_gate_input_raises_for_an_opening(d, monkeypatch)
        d.foreign_working_stop(100)

        result = await d.expressive('SELL', 150, 'the-flip')

        assert d.sent() == []
        assert not result.is_success() and 'was NOT attempted' in str(result.error)
        assert RAISED not in str(result.error)
