"""Days to expiry are counted from New York's date, not the host's.

Seen 2026-12-21 at 10:50 New York, on a host in Sydney (already the 22nd):
`mmr options expirations F` listed the option expiring on 2026-12-24 with
``DTE 2``. It had three days to run. A relative expiration ("30d") was
measured from the same wrong day.
"""
from __future__ import annotations

import datetime as dt
import json

import pytest

from agent_surface_harness import (RecordingSdk, no_role_from_the_shell,  # noqa: F401 (fixture)
                                   run_mmr)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)
from trader import mmr_cli

UTC = dt.timezone.utc


@pytest.mark.parametrize('instant, new_york', [
    (dt.datetime(2026, 12, 21, 15, 50, tzinfo=UTC), dt.date(2026, 12, 21)),   # 10:50 New York, 02:50 next day Sydney
    (dt.datetime(2026, 12, 22, 4, 59, tzinfo=UTC), dt.date(2026, 12, 21)),    # 23:59 New York
    (dt.datetime(2026, 12, 22, 5, 0, tzinfo=UTC), dt.date(2026, 12, 22)),     # midnight New York
    (dt.datetime(2026, 7, 1, 3, 59, tzinfo=UTC), dt.date(2026, 6, 30)),       # summer time: UTC-4
])
def test_the_date_is_new_yorks_whatever_the_hosts_clock_says(instant, new_york):
    assert mmr_cli._option_market_date(instant) == new_york


def test_expirations_count_from_that_date(monkeypatch):
    monkeypatch.setattr(mmr_cli, '_option_market_date', lambda now=None: dt.date(2026, 12, 21))

    result = run_mmr(['--json', 'options', 'expirations', 'F'],
                     RecordingSdk(options_expirations=['2026-12-24', '2027-01-15']))

    assert json.loads(result.stdout)['data'] == [{'expiration': '2026-12-24', 'DTE': 3},
                                                 {'expiration': '2027-01-15', 'DTE': 25}]
