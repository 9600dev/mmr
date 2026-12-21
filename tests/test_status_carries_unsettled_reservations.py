"""`mmr status` carries the reservation count the trader pulse carries.

An open line of the paper session of 2026-12-20 (docs/AUDIT_ROADMAP.md K5):
the documents say the count of reservations that hold exit capacity is "in
the pulse and in `status`", and `mmr --json status` did not carry it -
``MMR.status()`` copies a fixed set of the service's fields and this one was
not among them. It is copied now, as the service states it: a number, or None
while the service has not counted the rows yet.
"""
from __future__ import annotations

import json
from unittest.mock import MagicMock

import pytest

from agent_surface_harness import (RecordingSdk, no_role_from_the_shell,  # noqa: F401 (fixture)
                                   run_mmr)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)
from trader.sdk import MMR


def _sdk(service_status: dict) -> MMR:
    m = object.__new__(MMR)
    rpc = MagicMock()
    rpc.get_ib_account.return_value = 'DUM000001'
    rpc.get_status.return_value = service_status
    rpc.get_account_values.return_value = {}
    client = MagicMock()
    client.is_setup = True
    client.rpc.return_value = rpc
    m._client = client
    return m


@pytest.mark.parametrize('stated', [0, 3, None], ids=['none held', 'three held', 'not counted yet'])
def test_the_sdk_passes_on_what_the_service_states(stated):
    status = _sdk({'ib_upstream_connected': True, 'unsettled_reservations': stated}).status()

    assert 'unsettled_reservations' in status and status['unsettled_reservations'] == stated


def test_a_service_that_does_not_state_it_adds_no_key():
    """An older trader_service: the key is absent, not invented as zero."""
    assert 'unsettled_reservations' not in _sdk({'ib_upstream_connected': True}).status()


def _status(**fields) -> dict:
    return {'connected': True, 'account': 'DUM000001', 'ib_upstream_connected': True, 'open_orders': 0, **fields}


def test_json_status_carries_the_count():
    result = run_mmr(['--json', 'status'], RecordingSdk(status=_status(unsettled_reservations=2)))

    assert json.loads(result.stdout[result.stdout.index('{'):])['data']['unsettled_reservations'] == 2


def test_the_table_shows_the_count_and_says_when_it_is_not_counted_yet():
    counted = run_mmr(['status'], RecordingSdk(status=_status(unsettled_reservations=2)))
    assert 'unsettled_reservations' in counted.flat

    not_yet = run_mmr(['status'], RecordingSdk(status=_status(unsettled_reservations=None)))
    assert 'not counted yet' in not_yet.flat and 'mmr reservations' in not_yet.flat

    older = run_mmr(['status'], RecordingSdk(status=_status()))
    assert 'unsettled_reservations' not in older.flat
