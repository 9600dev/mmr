"""A market scan IB refuses is an error with IB's words, not an empty list.

Found on the paper gateway on 2026-12-21: `mmr --json scan gainers --location
STK.AU.ASX` answered ``{"data": [], ... "warnings": []}`` with exit status 0,
while the trader log held

    ERROR ibrx reqId: 4620 errorCode: 162 errorString: Historical Market Data
    Service error message:Error: Market Scanner is not configured for one of
    the chosen locations.

ib_async ends a refused scanner request with the rows it has - none - and
raises nothing, so "IB refused the scan" and "the scan matched nothing" were
one answer. The design rule is the opposite ("Fail loudly, not silently":
scanner error 162 is its own example).

``IBAIORx.scanner_data`` now keeps the error IB sends for ITS request and
raises it. A scan that matches nothing is still an empty list.
"""
from __future__ import annotations

import asyncio
from unittest.mock import MagicMock

import pytest
from eventkit import Event
from ib_async import Contract

from trader.listeners.ibreactive import IBAIORx

REQ = 4620
NOT_CONFIGURED = ('Historical Market Data Service error message:Error: Market Scanner is not configured for one '
                  'of the chosen locations.')
CANCELLED = 'Historical Market Data Service error message:API scanner subscription cancelled: 4620'
NO_SUBSCRIPTION = 'No scanner subscription found for ticker id:4620'


def _ibrx(*events, rows=()):
    """An IBAIORx whose gateway sends ``events`` - ``(reqId, code, text)`` -
    for the scanner request and then ends it with ``rows``."""
    ibrx = IBAIORx.__new__(IBAIORx)
    ibrx.ib = MagicMock()
    ibrx.ib.errorEvent = Event('errorEvent')
    ibrx.ib.client._reqIdSeq = REQ

    async def scan(subscription, options, filters):
        await asyncio.sleep(0)
        for req_id, code, text in events:
            ibrx.ib.errorEvent.emit(req_id, code, text, Contract())
        return list(rows)

    async def details(contract):
        return []

    ibrx.ib.reqScannerDataAsync = scan
    ibrx.ib.reqContractDetailsAsync = details
    return ibrx


def _row(symbol='BHP', con_id=4036812):
    scan = MagicMock()
    scan.rank = 0
    scan.contractDetails.contract = Contract(conId=con_id, symbol=symbol, secType='STK', exchange='ASX',
                                             primaryExchange='ASX', currency='AUD')
    return scan


@pytest.mark.asyncio
async def test_a_scan_ib_refuses_raises_with_ibs_words_and_what_was_asked():
    ibrx = _ibrx((REQ, 162, NOT_CONFIGURED), (REQ, 365, NO_SUBSCRIPTION))

    with pytest.raises(RuntimeError) as refused:
        await ibrx.scanner_data(scan_code='TOP_PERC_GAIN', location_code='STK.AU.ASX')

    said = str(refused.value)
    assert said.startswith('IB refused the market scan (error 162): ')
    assert 'Market Scanner is not configured for one of the chosen locations' in said
    assert 'location STK.AU.ASX' in said and 'scan TOP_PERC_GAIN' in said


@pytest.mark.asyncio
async def test_a_scan_that_matches_nothing_is_still_an_empty_list():
    assert await _ibrx().scanner_data(location_code='STK.US.MAJOR') == []


@pytest.mark.asyncio
async def test_the_messages_that_end_every_scan_are_not_refusals():
    """IB says "API scanner subscription cancelled" (162) and "No scanner
    subscription found" (365) about a scan that was answered and torn down."""
    ibrx = _ibrx((REQ, 162, CANCELLED), (REQ, 365, NO_SUBSCRIPTION))

    assert await ibrx.scanner_data() == []


@pytest.mark.asyncio
async def test_another_requests_error_is_not_this_scans():
    ibrx = _ibrx((REQ + 1, 162, NOT_CONFIGURED), (-1, 2104, 'Market data farm connection is OK:usfarm'))

    assert await ibrx.scanner_data() == []


@pytest.mark.asyncio
async def test_a_scan_that_returned_rows_is_answered_with_them():
    ibrx = _ibrx((REQ, 162, NOT_CONFIGURED), rows=[_row()])

    rows = await ibrx.scanner_data(location_code='STK.AU.ASX')

    assert [row['symbol'] for row in rows] == ['BHP']


NOT_PRECISE = 'You must subscribe for additional permissions to obtain precise results for scanner.Parameter:Most Active;Real-Time Market Data:Japan (TSEJ)'


@pytest.mark.asyncio
async def test_what_ib_says_beside_the_rows_goes_with_them_once():
    """492 of a market without a subscription: the rows are there, and not precise (Tokyo, 2026-12-24)."""
    ibrx = _ibrx((REQ, 492, NOT_PRECISE), (REQ, 492, NOT_PRECISE), (REQ, 162, CANCELLED), rows=[_row(), _row('CBA', 4036818)])
    rows = await ibrx.scanner_data(location_code='STK.HK.TSE_JPN')
    assert [row.get('ib_says') for row in rows] == [f'{NOT_PRECISE} (error 492)', None]
    assert all('ib_says' not in row for row in await _ibrx((REQ, 162, CANCELLED), rows=[_row()]).scanner_data())


@pytest.mark.asyncio
@pytest.mark.parametrize('events', [(), ((REQ, 162, NOT_CONFIGURED),)], ids=['answered', 'refused'])
async def test_the_listener_is_gone_when_the_scan_is_over(events):
    ibrx = _ibrx(*events)
    before = len(ibrx.ib.errorEvent)
    try:
        await ibrx.scanner_data()
    except RuntimeError:
        pass

    assert len(ibrx.ib.errorEvent) == before
