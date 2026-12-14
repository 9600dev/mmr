"""The strategy log names the working exits a strategy's close cancelled (BUG-225).

A take-profit under the strategy's name is working for everything the listing
holds; the strategy closes its 4 shares. The close does not fit beside the
take-profit, so the trader's reduction coordination cancels it for the close
and names it in the reply (``warnings``, passed on by ``MMR.approve`` since
fix unit U05). The executor did not read that list: its own log said
``auto-executor: CLOSING ...`` and nothing about the cancelled order - only the
trader's log did.

Now: one WARNING per cancelled exit, under the executor's prefix, beside the
CLOSING line. Report only - what is filed and what is at the broker are those
of ``tests/test_displaced_record_one_placement.py::
test_approve_and_the_executor_file_a_close_the_same_with_and_without_the_report``,
whose fixtures these are.
"""
from __future__ import annotations

import logging

from staged_broker import names_order
from test_displaced_record_one_placement import FILED, _native_close
from test_executor_close_identity import native  # noqa: F401  (a fixture)

SAID = 'auto-executor: a working exit was cancelled to make room for the order(s) of proposal #'


def _said(caplog) -> list:
    return [record for record in caplog.records if record.getMessage().startswith(SAID)]


def test_a_strategys_close_names_the_take_profit_the_trader_cancelled_for_it(native, caplog):  # noqa: F811
    with caplog.at_level(logging.INFO):
        filed, _error, exit_id = _native_close(native, 'placed', silent=False)

    assert filed == FILED['placed']
    said = _said(caplog)
    assert len(said) == 1, [record.getMessage() for record in said]
    line = said[0].getMessage()
    assert said[0].levelno == logging.WARNING
    assert names_order(line, exit_id) and 'cancelled working LMT SELL 104' in line, line
    closing, = [record.getMessage() for record in caplog.records
                if record.getMessage().startswith('auto-executor: CLOSING ')]
    proposal = closing.split('proposal #')[1].split(',')[0]
    assert line.startswith(f'{SAID}{proposal} (')


def test_a_close_for_which_the_trader_names_no_cancelled_exit_adds_no_line(native, caplog):  # noqa: F811
    """The control: the same close with the trader's report switched off."""
    with caplog.at_level(logging.INFO):
        filed, _error, _exit_id = _native_close(native, 'placed', silent=True)

    assert filed == FILED['placed']
    assert _said(caplog) == []
    assert len([record for record in caplog.records
                if record.getMessage().startswith('auto-executor: CLOSING ')]) == 1
