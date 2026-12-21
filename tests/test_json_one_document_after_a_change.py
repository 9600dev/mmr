"""`mmr --json filter deny X` and `mmr --json risk --max-... N` print ONE document.

Found on the paper stack on 2026-12-21: both printed the status
(``{"success": true, "message": "Added to denylist: SOFI"}``) and then the
table (``{"data": [...], "title": "Trading Filters"}``) - two documents on
standard output, which a caller that parses the reply as JSON cannot read.
They are one now: the table's, with ``success`` and ``message`` beside
``data``. For people nothing changes, and a command that changes nothing
(`filter`, `risk`) prints the table's document as it did.
"""
from __future__ import annotations

import json

import pytest

from agent_surface_harness import (RecordingSdk, no_role_from_the_shell,  # noqa: F401 (fixture)
                                   run_mmr)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)

FILTERS = {'denylist': ['SOFI'], 'allowlist': [], 'exchanges': [], 'min_price': 0.0}
LIMITS = {'max_position_size_pct': 0.1, 'max_daily_loss': 1000.0, 'max_open_orders': 15.0}


def _sdk():
    return RecordingSdk(add_to_filter_list=FILTERS, remove_from_filter_list=FILTERS, reset_filters=FILTERS,
                        set_filters=FILTERS, get_filters=FILTERS, set_risk_limits=LIMITS, get_risk_limits=LIMITS)


@pytest.mark.parametrize('argv, message, title', [
    (['filter', 'deny', 'sofi'], 'Added to denylist: SOFI', 'Trading Filters'),
    (['filter', 'allow', 'aapl', 'msft'], 'Added to allowlist: AAPL, MSFT', 'Trading Filters'),
    (['filter', 'remove', 'SOFI'], 'Removed from filters: SOFI', 'Trading Filters'),
    (['filter', 'reset'], 'All filters reset to defaults', 'Trading Filters'),
    (['filter', 'set', '--min-price', '5'], 'Filters updated', 'Trading Filters'),
    (['risk', '--max-open-orders', '20'], 'Risk limits updated', 'Risk Limits'),
], ids=lambda value: ' '.join(value) if isinstance(value, list) else None)
def test_a_change_and_the_table_it_leaves_are_one_document(argv, message, title):
    result = run_mmr(['--json', *argv], _sdk())

    document = json.loads(result.stdout)                     # exactly one document
    assert document['success'] is True and document['message'] == message
    assert document['title'] == title and isinstance(document['data'], list) and document['data']
    assert result.returncode == 0


@pytest.mark.parametrize('argv, title', [(['filter'], 'Trading Filters'), (['filter', 'show'], 'Trading Filters'),
                                         (['risk'], 'Risk Limits')], ids=' '.join)
def test_showing_without_changing_is_the_tables_document_as_it_was(argv, title):
    document = json.loads(run_mmr(['--json', *argv], _sdk()).stdout)

    assert set(document) == {'data', 'title'} and document['title'] == title


def test_for_people_the_status_line_and_the_table_are_both_printed():
    said = run_mmr(['filter', 'deny', 'SOFI'], _sdk()).flat

    assert 'Added to denylist: SOFI' in said and 'Trading Filters' in said and 'denylist' in said
