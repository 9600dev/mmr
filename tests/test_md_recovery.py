"""Error 10197 (competing live session) must self-heal, not wait for an operator.

Observed 2026-07-27: a mobile-app login with the trading username at 08:53 made
IB revoke market data on every subscription mid-session. The subscriptions went
silent, contracts_cache still held the dead observables so nothing re-requested,
and the feed stayed dark for 22 minutes until a manual container restart — while
two positions were held (protected only by their broker-side GTC stops, which is
the designed degraded mode, but 22 minutes of operator-dependent recovery is
not). A single fresh reqMktData recovered the feed instantly once the competing
session released the entitlement — which is exactly what the retry loop automates.
"""
import asyncio
import time

from types import SimpleNamespace

from ib_async import Contract

from trader.listeners.ibreactive import IBAIORx


def _rx():
    return IBAIORx('tcp://127.0.0.1', 4002, ib_client_id=99)


class TestRetryDecision:
    def test_idle_when_no_loss_recorded(self):
        rx = _rx()
        assert rx._md_retry_action() == 'idle'

    def test_resubscribe_while_dark(self):
        rx = _rx()
        rx._md_last_tick_at = time.time() - 10
        rx._md_lost_at = time.time()          # loss AFTER the last tick
        assert rx._md_retry_action() == 'resubscribe'

    def test_clear_once_ticks_flow_again(self):
        rx = _rx()
        rx._md_lost_at = time.time() - 10
        rx._md_last_tick_at = time.time()     # tick AFTER the loss
        assert rx._md_retry_action() == 'clear'

    def test_a_tick_before_the_loss_does_not_clear(self):
        """The trap: the feed was alive right up until the competing session
        took it. A stale pre-loss tick must not read as recovery."""
        rx = _rx()
        rx._md_last_tick_at = time.time() - 60
        rx._md_lost_at = time.time() - 30
        assert rx._md_retry_action() == 'resubscribe'


class TestHandlerMarksTheLoss:
    def test_10197_sets_the_loss_timestamp(self):
        rx = _rx()
        assert rx._md_lost_at is None
        asyncio.new_event_loop().run_until_complete(
            rx._IBAIORx__handle_error(1, 10197, 'competing live session', Contract()))
        assert rx._md_lost_at is not None

    def test_10197_starts_the_retry_task(self):
        rx = _rx()

        async def drive():
            await rx._IBAIORx__handle_error(1, 10197, 'competing live session', Contract())
            return rx._md_retry_task

        task = asyncio.new_event_loop().run_until_complete(drive())
        assert task is not None
        task.cancel()

    def test_other_errors_do_not_mark_a_loss(self):
        rx = _rx()
        asyncio.new_event_loop().run_until_complete(
            rx._IBAIORx__handle_error(1, 200, 'no security definition', Contract()))
        assert rx._md_lost_at is None


class TestResubscribeReissuesEveryCachedContract:
    def test_reissues_reqmktdata_for_every_active_ticker(self):
        """The subscription set MUST come from ib.tickers(), not
        contracts_cache — the first live trial re-requested 0 subscriptions
        because the trader service's publisher path never populates the
        cache. ib_async's ticker registry sees every subscription."""
        from types import SimpleNamespace
        rx = _rx()
        calls = []
        rx.ib.reqMktData = lambda **kw: calls.append(kw['contract'].conId)
        rx.ib.tickers = lambda: [SimpleNamespace(contract=Contract(conId=1)),
                                 SimpleNamespace(contract=Contract(conId=2))]
        rx._contracts_source.call_event_subscriber_sync = (
            lambda fn, asend_result=False: fn())
        assert rx._resubscribe_market_data() == 2
        assert sorted(calls) == [1, 2]

    def test_falls_back_to_the_cache_when_no_tickers_exist(self):
        rx = _rx()
        calls = []
        rx.ib.reqMktData = lambda **kw: calls.append(kw['contract'].conId)
        rx.ib.tickers = lambda: []
        rx._contracts_source.call_event_subscriber_sync = (
            lambda fn, asend_result=False: fn())
        rx.contracts_cache[Contract(conId=3)] = object()
        assert rx._resubscribe_market_data() == 1
        assert calls == [3]

    def test_one_failing_contract_does_not_stop_the_rest(self):
        rx = _rx()
        calls = []

        def req(**kw):
            if kw['contract'].conId == 1:
                raise RuntimeError('boom')
            calls.append(kw['contract'].conId)

        from types import SimpleNamespace
        rx.ib.reqMktData = req
        rx.ib.tickers = lambda: [SimpleNamespace(contract=Contract(conId=1)),
                                 SimpleNamespace(contract=Contract(conId=2))]
        rx._contracts_source.call_event_subscriber_sync = (
            lambda fn, asend_result=False: fn())
        rx._resubscribe_market_data()
        assert calls == [2]

    def test_liveness_note_updates_the_timestamp(self):
        rx = _rx()
        before = rx._md_last_tick_at
        rx._note_market_data(set())
        assert rx._md_last_tick_at > before


def _streaming(rx, streams):
    """``streams`` are what ib_async has a stream for: ``tickers()``, and by contract ``ticker(contract)`` - what is not the latter is one quote, and no sign of life."""
    rx.ib.tickers = lambda: streams
    rx.ib.ticker = lambda contract: next((each for each in streams if each.contract is contract), None)
    return streams


class TestRecoveredAnnouncementCountsLiveTickers:
    def test_clear_branch_counts_tickers_not_the_cache(self, caplog):
        """The first live RECOVERED line said '0 subscriptions live again'
        while 12 streamed — it counted the same empty cache the resubscribe
        bug read. One loop tick, state arranged as post-recovery: the streams
        the line speaks of are the IB library's tickers (BUG-297: and of
        those, the ones that have ticked since the loss are counted and the
        others named)."""
        import logging as _logging
        from types import SimpleNamespace
        rx = _rx()
        rx._md_retry_interval = 0.01
        rx._md_lost_at = time.time() - 10
        streams = _streaming(rx, [SimpleNamespace(contract=Contract(conId=i)) for i in (1, 2, 3)])
        rx._note_market_data(streams[:2])          # ticks flowed after the loss, on two of the three
        rx._shutdown = False

        async def one_tick():
            task = asyncio.ensure_future(rx._market_data_retry_loop())
            await asyncio.sleep(0.05)
            rx._shutdown = True
            task.cancel()

        with caplog.at_level(_logging.WARNING):
            asyncio.new_event_loop().run_until_complete(one_tick())
        recovered = [r.message for r in caplog.records if 'RECOVERED' in r.message]
        assert recovered, 'the clear branch never announced'
        assert recovered[0].endswith('2 of 3 streams have ticked since the loss; not yet: ? (conId 3)')
        assert rx._md_lost_at is None

    def _announced(self, rx, caplog):
        import logging as _logging
        rx._md_retry_interval = 0.01
        rx._shutdown = False

        async def one_tick():
            task = asyncio.ensure_future(rx._market_data_retry_loop())
            await asyncio.sleep(0.05)
            rx._shutdown = True
            task.cancel()

        with caplog.at_level(_logging.WARNING):
            asyncio.new_event_loop().run_until_complete(one_tick())
        return [r.getMessage() for r in caplog.records if 'RECOVERED' in r.getMessage()]

    def test_the_streams_that_have_not_ticked_are_named_up_to_a_limit(self, caplog):
        """BUG-297: a capped list. Thirteen streams, one of which has ticked:
        ten are named and the other two are counted."""
        rx = _rx()
        rx._md_lost_at = time.time() - 10
        streams = _streaming(rx, [SimpleNamespace(contract=Contract(conId=i, symbol=f'S{i}')) for i in range(1, 14)])
        rx._note_market_data(streams[:1])
        said, = self._announced(rx, caplog)
        assert said == (
            'market data RECOVERED after competing-session loss (10197) - 1 of 13 streams have ticked since the '
            'loss; not yet: ' + ', '.join(f'S{i} (conId {i})' for i in range(2, 12)) + ' and 2 more')
        assert rx._md_lost_at is None

    def test_a_stream_that_cannot_be_identified_is_named_as_not_ticking_and_the_outage_is_still_closed(self, caplog):
        """The line is a report made on the way out of an outage: whatever
        the streams look like, the outage is closed and the loop lives."""
        rx = _rx()
        rx._md_lost_at = time.time() - 10
        streams = [SimpleNamespace(contract=Contract(symbol='UNQ')),            # no conId: not hashable
                   SimpleNamespace(contract=None),
                   SimpleNamespace(contract=Contract(conId=7, symbol='SEVEN'))]
        rx._note_market_data(_streaming(rx, streams))
        said, = self._announced(rx, caplog)
        assert said.endswith('1 of 3 streams have ticked since the loss; not yet: UNQ (conId 0), ? (conId ?)')
        assert rx._md_lost_at is None and rx._md_retry_action() == 'idle'

    def test_when_the_tickers_cannot_be_read_the_streams_are_the_cached_contracts(self, caplog):
        rx = _rx()
        rx._md_lost_at = time.time() - 10
        rx._note_market_data(_streaming(rx, [SimpleNamespace(contract=Contract(conId=3, symbol='CCC'))]))

        def unreadable():
            raise RuntimeError('ticker registry moved')

        rx.ib.tickers = unreadable
        rx.contracts_cache[Contract(conId=3, symbol='CCC')] = object()
        rx.contracts_cache[Contract(conId=4, symbol='DDD')] = object()
        said, = self._announced(rx, caplog)
        assert said.endswith('1 of 2 streams have ticked since the loss; not yet: DDD (conId 4)')


class TestOnlyStreamsAreResubscribed:
    """ib.tickers() is never pruned: it also holds every snapshot, scan row and
    depth ticker since connect. Each recovery pass re-requested ALL of them as
    streams and cancelled nothing, so one competing-session episode turned
    every symbol ever scanned into a permanent stream (IB allows ~100 lines)."""

    def _requests(self, rx):
        made = []
        rx.ib.reqMktData = lambda **kwargs: made.append(kwargs['contract'].conId)
        return made

    def test_recorded_streams_are_used_instead_of_every_ticker(self):
        rx = _rx()
        made = self._requests(rx)
        stream = Contract(conId=1)
        rx._streaming_contracts[hash(stream)] = stream
        rx.ib.tickers = lambda: [SimpleNamespace(contract=Contract(conId=i)) for i in (1, 2, 3, 4)]
        assert rx._resubscribe_market_data() == 1
        assert made == [1]

    def test_the_previous_request_is_cancelled_first(self):
        rx = _rx()
        calls = []
        stream = Contract(conId=1)
        rx._streaming_contracts[hash(stream)] = stream
        rx._has_market_data_stream = lambda contract: True
        rx.ib.cancelMktData = lambda contract: calls.append(('cancel', contract.conId))
        rx.ib.reqMktData = lambda **kwargs: calls.append(('request', kwargs['contract'].conId))
        rx._resubscribe_market_data()
        assert calls == [('cancel', 1), ('request', 1)]

    def test_nothing_is_cancelled_when_there_is_no_active_request(self):
        rx = _rx()
        calls = []
        stream = Contract(conId=1)
        rx._streaming_contracts[hash(stream)] = stream
        rx._has_market_data_stream = lambda contract: False
        rx.ib.cancelMktData = lambda contract: calls.append('cancel')
        rx.ib.reqMktData = lambda **kwargs: calls.append('request')
        rx._resubscribe_market_data()
        assert calls == ['request']

    def test_a_failed_cancel_is_a_warning_and_the_request_still_goes(self, caplog):
        import logging
        rx = _rx()
        calls = []
        stream = Contract(conId=1, symbol='AAA')
        rx._streaming_contracts[hash(stream)] = stream

        def unreadable(contract):
            raise AttributeError('stream registry moved')

        rx._has_market_data_stream = unreadable
        rx.ib.reqMktData = lambda **kwargs: calls.append('request')
        caplog.set_level(logging.DEBUG, logger='ibreactivex')
        rx._resubscribe_market_data()
        assert calls == ['request']
        record, = [r for r in caplog.records if 'could not cancel the previous stream' in r.getMessage()]
        # Not a debug line: a skipped cancel makes the re-request a no-op.
        assert record.levelno == logging.WARNING


class _WireRecorder:
    """Replace only what ib_async's client would SEND. The stream registry,
    the per-contract Ticker pool and the dedup of repeat requests stay real."""

    def __init__(self, ib):
        from ib3_harness import make_ready
        make_ready(ib)          # API-ready, as after a connect; no socket
        self.sent = []
        ib.client.reqMktData = lambda req_id, contract, *args: self.sent.append(('reqMktData', req_id, contract.conId))
        ib.client.cancelMktData = lambda req_id: self.sent.append(('cancelMktData', req_id))


class TestRecoveryAgainstTheRealStreamRegistry:
    """10197 leaves the stream registered at ib_async. ib_async 3 answers a
    second reqMktData for an instrument that has a live stream with the
    existing Ticker and sends NOTHING, so a recovery pass that does not cancel
    first re-arms no feed. Under ib_async 2 the cancel looked the request up
    in ``wrapper.ticker2ReqId``; that table is gone, the AttributeError was
    swallowed at DEBUG, and the cancel silently stopped happening."""

    def _streaming(self):
        rx = _rx()
        wire = _WireRecorder(rx.ib)
        contract = Contract(secType='STK', conId=265598, symbol='AAPL', exchange='SMART', currency='USD')
        first = rx.ib.reqMktData(contract=contract, genericTickList='', snapshot=False, regulatorySnapshot=False)
        rx._streaming_contracts[hash(contract)] = contract
        return rx, wire, contract, first

    def test_ib_async_dedups_a_repeat_request_which_is_why_the_cancel_matters(self):
        rx, wire, contract, first = self._streaming()
        again = rx.ib.reqMktData(contract=contract, genericTickList='', snapshot=False, regulatorySnapshot=False)
        assert again is first
        assert [kind for kind, *_ in wire.sent] == ['reqMktData']

    def test_a_live_stream_is_seen_and_a_snapshot_is_not_one(self):
        rx, wire, contract, _ = self._streaming()
        assert rx._has_market_data_stream(contract) is True
        # any Contract object for the instrument finds it
        assert rx._has_market_data_stream(Contract(conId=265598)) is True
        assert rx._has_market_data_stream(Contract(conId=1)) is False
        other = Contract(secType='STK', conId=4391, symbol='AMD', exchange='SMART', currency='USD')
        rx.ib.reqMktData(contract=other, genericTickList='', snapshot=True, regulatorySnapshot=False)
        assert rx._has_market_data_stream(other) is False

    def test_a_recovery_pass_cancels_and_really_sends_a_new_request(self):
        rx, wire, contract, first = self._streaming()
        first_req_id = wire.sent[0][1]
        assert rx._resubscribe_market_data() == 1
        kinds = [kind for kind, *_ in wire.sent]
        assert kinds == ['reqMktData', 'cancelMktData', 'reqMktData']
        assert wire.sent[1] == ('cancelMktData', first_req_id)
        assert wire.sent[2][1] != first_req_id and wire.sent[2][2] == 265598
        # ib_async 3 ends a Ticker with its last stream: the new request gets
        # a NEW Ticker. Nothing in MMR may keep the old object for the feed.
        current = rx.ib.ticker(contract)
        assert current is not None and current is not first
        assert rx._has_market_data_stream(contract) is True

    def test_every_pass_while_dark_sends_again(self):
        rx, wire, contract, _ = self._streaming()
        for _ in range(3):
            rx._resubscribe_market_data()
        assert [kind for kind, *_ in wire.sent] == ['reqMktData'] + ['cancelMktData', 'reqMktData'] * 3

    def test_the_new_ticker_feeds_the_same_downstream_pipeline(self):
        # Subscribers hang off pendingTickersEvent and filter on the contract,
        # so a replaced Ticker object needs no re-subscription anywhere.
        rx, wire, contract, first = self._streaming()
        seen = []
        rx.subscribe_contract(contract).subscribe(on_next=seen.append)
        rx._resubscribe_market_data()
        replacement = rx.ib.ticker(contract)
        replacement.last = 101.5
        rx.ib.pendingTickersEvent.emit({replacement})
        assert seen and seen[-1] is replacement and seen[-1].last == 101.5

    def test_tickers_on_an_mmr_connection_are_unset_as_nan(self):
        import math
        rx, wire, contract, first = self._streaming()
        assert math.isnan(first.bid) and math.isnan(first.last) and math.isnan(first.volume)
