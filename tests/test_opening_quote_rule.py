"""The rule for a quote an opening may use, from the Ticker to the Trader (D58, decision 7).

Owner decision 7 (2026-12-13, BUG-64): "Fresh live quote: live-type, not halted, a tick within
a configurable bound (default 60 s), not older than a recorded data loss; unknown age refuses;
openings only." The rule itself is ``trader/trading/quote_usability.py`` and its properties
are tests/invariants/test_quote_usability.py. This file holds what stands between it and an
order path - and NO order path calls it yet:

  * ``ib_compat.quote_facts``: what a real ib_async Ticker says about itself - a stream quote
    stamped by the wrapper, IBKR's type message for each of the four types, a halt on a live
    and on a delayed stream, a Ticker that crossed the RPC codec - and that it never raises;
  * ``Trader._quote_clock`` / ``Trader._opening_quote_gap``: the rule over a Ticker, this
    service's bound and the loss ``IBAIORx`` has on record; total;
  * the setting ``opening_quote_max_age_s``: 60 by default, read from the file and the
    environment, and - for a value that is no bound - a service that STARTS, says so once,
    and refuses every opening (decision 15's rule; what it does with exits is
    tests/test_exits_with_an_opening_quote_age_that_is_no_bound.py).
"""
import asyncio
import datetime as dt
import logging
import math
import time
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from ib_async.ticker import HaltedStatus, MarketDataType

from snapshot_path_harness import Wire, stock
from trader.common.ib_compat import UNSET_DOUBLE, new_ticker, quote_facts
from trader.container import Container, ContainerResolutionError
from trader.messaging.clientserver import pack, unpack
from trader.trading import quote_usability
from trader.trading.config_findings import FILING_WORDS, NOT_A_QUOTE_AGE, QUOTE_AGE, Finding, refusal_text
from trader.trading.quote_usability import QuoteFacts, opening_quote_gap
from trader.trading.trading_runtime import Trader

NAN = float('nan')
OWN = stock(4391, 'AMD')
TEMPLATE = Path(__file__).resolve().parent.parent / 'config_defaults' / 'trader.yaml'


def on_a_wire(staged):
    """Run ``staged(wire)`` beside a real ``IBAIORx`` whose socket is the harness."""
    async def main():
        return staged(Wire())
    return asyncio.run(main())


def stream_quote(kind=None, *, delayed=False, **fields):
    """A stream for ``OWN``, IBKR's type message (when ``kind``) and one packet of ticks: the
    Ticker ib_async filled, and the process clock around the packet."""
    def staged(wire):
        stream = wire.open_stream(OWN, delayed=delayed)
        if kind is not None:
            wire.data_type(stream, kind)
        before = time.time()
        if kind is None:
            # Integration, batch 12 (unit D59, decision 7): ``Wire.quote`` now brings IBKR's type message
            # with the first quote of a request no test staged one for. A stream IBKR has sent NO type
            # message for is what ``kind=None`` asks for, so its packet is delivered as the frames alone.
            wire.receive(*wire.quote_frames(stream, delayed=delayed, bid=101.0, ask=101.2, last=101.1, **fields))
        else:
            wire.quote(stream, delayed=delayed, bid=101.0, ask=101.2, last=101.1, **fields)
        return wire.ib.ticker(OWN), before, time.time()
    return on_a_wire(staged)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The adapter, over Tickers ib_async filled
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestWhatARealTickerStates:
    def test_a_stream_quote_is_stamped_by_the_wrapper_with_the_instant_its_packet_arrived(self):
        ticker, before, after = stream_quote(1)
        facts = quote_facts(ticker)
        assert ticker.time.utcoffset() == dt.timedelta(0), 'the fixture: ib_async stamps in UTC, aware'
        assert before - 0.001 <= facts.received_at <= after + 0.001
        assert facts == QuoteFacts(ticker.time.timestamp(), 1, None)

    def test_a_stream_ibkr_has_sent_no_type_message_for_states_no_type(self):
        ticker, _before, _after = stream_quote(None)
        assert ticker.marketDataType is None
        assert quote_facts(ticker).market_data_type is None

    @pytest.mark.parametrize('kind', [1, 2, 3, 4])
    def test_the_type_is_the_one_ibkr_reported_for_the_request(self, kind):
        ticker, _before, _after = stream_quote(kind, delayed=kind in (3, 4))
        assert ticker.marketDataType == MarketDataType(kind)
        facts = quote_facts(ticker)
        assert facts.market_data_type == kind and type(facts.market_data_type) is int

    @pytest.mark.parametrize('status', [-1.0, 0.0, 1.0, 2.0])
    def test_a_halt_status_on_a_live_stream_is_the_number_ibkr_sent(self, status):
        ticker, _before, _after = stream_quote(1, halted=status)
        assert ticker.halted == HaltedStatus(int(status))
        assert quote_facts(ticker).halted == status

    @pytest.mark.parametrize('kind', [3, 4])
    @pytest.mark.parametrize('status', [0.0, 1.0, 2.0])
    def test_a_halt_on_a_delayed_stream_is_read_from_the_delayed_field(self, kind, status):
        """ib_async writes tick 90 to ``delayedHalted``; ``halted`` stays unset. An adapter
        that never read the delayed field would state "no halt" for a halted instrument."""
        ticker, _before, _after = stream_quote(kind, delayed=True, halted=status)
        assert math.isnan(ticker.halted) and ticker.delayedHalted == HaltedStatus(int(status))
        assert quote_facts(ticker).halted == status

    def test_a_live_quote_is_not_judged_by_a_delayed_halt_left_on_the_ticker_nor_the_reverse(self):
        live = new_ticker(OWN, marketDataType=MarketDataType.LIVE, halted=0.0, delayedHalted=1.0)
        delayed = new_ticker(OWN, marketDataType=MarketDataType.DELAYED, halted=1.0, delayedHalted=0.0)
        assert quote_facts(live).halted == 0.0 and quote_facts(delayed).halted == 0.0

    @pytest.mark.parametrize('kind, delayed, status', [(1, False, 1.0), (3, True, 2.0), (2, False, None)])
    def test_a_ticker_that_crossed_the_rpc_codec_states_what_the_servers_ticker_stated(self, kind, delayed, status):
        fields = {} if status is None else {'halted': status}
        ticker, _before, _after = stream_quote(kind, delayed=delayed, **fields)
        crossed = unpack(pack(ticker))
        assert crossed is not ticker and type(crossed) is type(ticker)
        assert quote_facts(crossed) == quote_facts(ticker)
        assert quote_facts(crossed) == QuoteFacts(ticker.time.timestamp(), kind, status)


class TestTheAdapterIsTotal:
    """``quote_facts`` never raises. What cannot be read is "not stated" for the time and the
    type and a HALT for the halt - each of which the rule refuses."""

    AWARE = dt.datetime(2026, 12, 15, 15, 0, 0, tzinfo=dt.timezone.utc)

    def test_a_naive_time_is_no_time(self):
        """``.timestamp()`` reads a naive datetime as LOCAL time: hours off for a UTC stamp,
        in either direction depending on where the service runs."""
        naive = self.AWARE.replace(tzinfo=None)
        assert quote_facts(new_ticker(OWN, time=naive)).received_at is None
        assert quote_facts(new_ticker(OWN, time=self.AWARE)).received_at == self.AWARE.timestamp()

    def test_an_aware_time_in_another_zone_is_the_same_instant(self):
        sydney = self.AWARE.astimezone(dt.timezone(dt.timedelta(hours=11)))
        assert quote_facts(new_ticker(OWN, time=sydney)).received_at == self.AWARE.timestamp()

    @pytest.mark.parametrize('stamp', [None, 1765810800.0, '2026-12-15T15:00:00Z', dt.date(2026, 12, 15), NAN])
    def test_a_time_that_is_no_datetime_is_no_time(self, stamp):
        assert quote_facts(new_ticker(OWN, time=stamp)).received_at is None

    @pytest.mark.parametrize('kind', [None, True, False, 1.0, '1', NAN, Decimal(1)])
    def test_a_type_that_is_no_whole_number_is_no_type(self, kind):
        assert quote_facts(new_ticker(OWN, marketDataType=kind)).market_data_type is None

    @pytest.mark.parametrize('raw, read', [
        (None, None), (NAN, None), (UNSET_DOUBLE, None),                    # nothing reported
        (0.0, 0.0), (-1.0, -1.0), (1.0, 1.0), (HaltedStatus(2), 2.0), (Decimal('1'), 1.0), (1, 1.0),
        ('halted', math.inf), (True, math.inf), (False, math.inf), (object(), math.inf), ([1.0], math.inf),
    ])
    def test_the_halt_is_the_number_nothing_or_for_what_is_no_number_a_halt(self, raw, read):
        facts = quote_facts(new_ticker(OWN, marketDataType=MarketDataType.LIVE, halted=raw))
        assert facts.halted == read or (read is None and facts.halted is None)
        assert type(facts.halted) in (float, type(None))
        if read == math.inf:        # ... which the rule reads as a halt
            assert 'halted' in opening_quote_gap(QuoteFacts(1000.0, 1, facts.halted), 1001.0, 60.0)

    def test_an_object_that_is_no_ticker_at_all_is_answered_not_raised_on(self):
        class Raising:
            def __getattr__(self, name):
                raise RuntimeError(f'no {name} here')

        for thing in (None, object(), 'AMD', Raising()):
            assert quote_facts(thing) == QuoteFacts(None, None, math.inf)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The Trader's two methods
# ═════════════════════════════════════════════════════════════════════════════════════════════

NOW = 1_800_000_000.0


def bare_trader(*, lost_at=None, clock=NOW, **held):
    """A Trader that was never constructed, holding only what the two methods read."""
    trader = object.__new__(Trader)
    trader.client = SimpleNamespace(_md_lost_at=lost_at)
    trader._quote_clock = lambda: clock
    for name, value in held.items():
        setattr(trader, name, value)
    return trader


def quote(age=5.0, kind=MarketDataType.LIVE, **fields):
    stamp = dt.datetime.fromtimestamp(NOW - age, dt.timezone.utc)
    return new_ticker(OWN, time=stamp, marketDataType=kind, bid=101.0, ask=101.2, last=101.1, **fields)


class TestTheTradersClock:
    def test_it_is_the_process_clock_in_epoch_seconds(self):
        before = time.time()
        assert before <= object.__new__(Trader)._quote_clock() <= time.time()

    def test_it_is_not_the_instant_orders_are_judged_at(self):
        """tests/conftest.py pins ``Trader._order_instant`` to a Tuesday afternoon; a quote
        stamped by the real clock must not be aged against that."""
        trader = object.__new__(Trader)
        pinned = trader._order_instant()
        assert abs(trader._quote_clock() - pinned.timestamp()) > 3600, 'the fixture: the suite pins the order instant'


class TestTheRuleOverATicker:
    def test_a_fresh_live_quote_with_no_halt_and_no_loss_is_usable(self):
        assert bare_trader()._opening_quote_gap(quote()) is None

    def test_the_bound_is_sixty_seconds_when_nothing_states_one(self):
        assert quote_usability.DEFAULT_MAX_AGE_S == 60.0
        assert bare_trader()._opening_quote_gap(quote(age=60.0)) is None
        said = bare_trader()._opening_quote_gap(quote(age=61.0))
        assert said == 'the last tick arrived 61s ago; an opening needs one within 60s (opening_quote_max_age_s)'

    def test_the_bound_is_the_one_this_service_holds(self):
        trader = bare_trader(_opening_quote_max_age_s=90.0)
        assert trader._opening_quote_gap(quote(age=89.0)) is None
        assert 'within 90s' in trader._opening_quote_gap(quote(age=91.0))

    def test_a_quote_received_before_the_loss_on_record_is_not_usable(self):
        said = bare_trader(lost_at=NOW - 3.0)._opening_quote_gap(quote(age=5.0))
        lost = dt.datetime.fromtimestamp(NOW - 3.0, dt.timezone.utc).strftime('%H:%M:%S UTC')
        assert said == f'no tick has arrived since market data was lost at {lost}'
        assert bare_trader(lost_at=NOW - 8.0)._opening_quote_gap(quote(age=5.0)) is None

    @pytest.mark.parametrize('kind, said', [
        (MarketDataType.FROZEN, 'IBKR reports this quote as frozen data, not live'),
        (MarketDataType.DELAYED, 'IBKR reports this quote as delayed data, not live'),
        (MarketDataType.DELAYED_FROZEN, 'IBKR reports this quote as delayed frozen data, not live'),
        (None, 'IBKR has reported no market-data type for this quote, so it is not known to be live'),
    ])
    def test_a_quote_that_is_not_reported_live_is_not_usable(self, kind, said):
        assert bare_trader()._opening_quote_gap(quote(kind=kind)) == said

    def test_a_halted_instrument_is_not_usable_and_a_stream_that_never_reported_a_halt_is(self):
        assert bare_trader()._opening_quote_gap(quote(halted=1.0)) == 'the instrument is halted (IBKR halt status 1)'
        never_reported = quote()
        assert math.isnan(never_reported.halted), 'the fixture: unset is NaN, which is truthy'
        assert bare_trader()._opening_quote_gap(never_reported) is None

    def test_a_quote_with_no_time_is_not_usable(self):
        assert 'does not say when it was received' in bare_trader()._opening_quote_gap(new_ticker(OWN))

    def test_a_setting_that_is_no_bound_is_the_answer_for_every_quote(self):
        trader = bare_trader(_opening_quote_max_age_s=None,
                             _opening_quote_setting_error='opening_quote_max_age_s is not usable (0)')
        for ticker in (quote(), quote(age=4000.0), new_ticker(OWN), None):
            assert trader._opening_quote_gap(ticker) == 'opening_quote_max_age_s is not usable (0)'

    def test_whatever_goes_wrong_inside_is_a_sentence_never_an_exception(self):
        no_client = object.__new__(Trader)
        assert no_client._opening_quote_gap(quote()).startswith('the quote could not be judged (AttributeError: ')

        def stopped():
            raise OSError('no clock')
        broken_clock = bare_trader()
        broken_clock._quote_clock = stopped
        assert broken_clock._opening_quote_gap(quote()) == 'the quote could not be judged (OSError: no clock)'
        # a clock that answers with something that is no instant is the rule's precondition
        assert bare_trader(clock=NAN)._opening_quote_gap(quote()).startswith('the quote could not be judged (')
        assert bare_trader(lost_at='yesterday')._opening_quote_gap(quote()).startswith('the quote could not be judged (')
        for thing in (None, object(), 'AMD'):
            assert isinstance(bare_trader()._opening_quote_gap(thing), str)

    def test_a_stream_quote_stamped_by_the_wrapper_passes_now_and_fails_sixty_one_seconds_later(self):
        ticker, _before, after = stream_quote(1)
        trader = object.__new__(Trader)
        trader.client = SimpleNamespace(_md_lost_at=None)
        assert trader._opening_quote_gap(ticker) is None                # the real clock
        trader._quote_clock = lambda: after + 61.0
        assert 'the last tick arrived' in trader._opening_quote_gap(ticker)

    def test_the_loss_is_the_one_ibaiorx_has_on_record(self):
        """``IBAIORx._md_lost_at``: the process clock at the last IB 10197, None when there is none."""
        def staged(wire):
            stream = wire.open_stream(OWN)
            wire.data_type(stream, 1)
            wire.quote(stream, bid=101.0, ask=101.2, last=101.1)
            return wire, wire.ib.ticker(OWN)
        wire, ticker = on_a_wire(staged)
        trader = object.__new__(Trader)
        trader.client = wire.rx
        assert wire.rx._md_lost_at is None and trader._opening_quote_gap(ticker) is None
        wire.rx._md_lost_at = time.time()                               # what a 10197 records
        assert 'since market data was lost' in trader._opening_quote_gap(ticker)

    def test_no_sentence_carries_a_word_a_caller_files_a_reply_by(self):
        trader = bare_trader()
        sentences = [
            trader._opening_quote_gap(new_ticker(OWN)), trader._opening_quote_gap(quote(age=-9.0)),
            trader._opening_quote_gap(quote(age=4000.0)), bare_trader(lost_at=NOW)._opening_quote_gap(quote()),
            trader._opening_quote_gap(quote(halted=2.0)),
            *[trader._opening_quote_gap(quote(kind=kind)) for kind in (None, 2, 3, 4)],
            bare_trader(_opening_quote_setting_error=setting_error('soon'))._opening_quote_gap(quote()),
        ]
        assert all(isinstance(sentence, str) and sentence for sentence in sentences) and len(set(sentences)) == 10
        for sentence in sentences:
            assert not [word for word in FILING_WORDS if word in sentence.lower()], sentence


def setting_error(value):
    return f'opening_quote_max_age_s is not usable ({value!r})'


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The setting, through the real Container and the real constructor
# ═════════════════════════════════════════════════════════════════════════════════════════════

@pytest.fixture(autouse=True)
def _no_variable_decides_an_answer(monkeypatch):
    for name in ('TRADER_CONFIG', 'TRADING_MODE', 'REQUIRE_PROPOSAL_APPROVAL', 'APPROVER_REQUIRED_ABOVE_USD',
                 'CONFIG_FINDINGS', 'MMR_APPROVER_KEY', 'PROPOSAL_TTL_HOURS', 'IB_ACCOUNT', 'PAPER_TRADING',
                 'OPENING_QUOTE_MAX_AGE_S'):
        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def site(tmp_path):
    """Write the shipped template, re-rooted into the scratch directory, with ``changes``."""
    def write(changes=None, text=''):
        document = yaml.safe_load(TEMPLATE.read_text())
        document.update(
            trading_mode='paper', ib_paper_account='DU111', ib_live_account='U999', root_directory=str(tmp_path),
            config_file=str(tmp_path / 'trader.yaml'), logfile=str(tmp_path / 'trader.log'),
            duckdb_path=str(tmp_path / 'mmr.duckdb'), history_duckdb_path=str(tmp_path / 'history.duckdb'))
        document.update(changes or {})
        path = tmp_path / 'trader.yaml'
        path.write_text(yaml.safe_dump(document) + text)
        return path
    return write


def start(path) -> Trader:
    return Container(str(path)).resolve(Trader, simulation=False)


def opening_policy(trader):
    """The shared opening policy, as both order paths ask it."""
    return asyncio.run(trader.margin_checks(None, None))


THE_FINDING = Finding(NOT_A_QUOTE_AGE, QUOTE_AGE)
START = 'trader.yaml is not understood ('
END = '); new exposure is disabled until trader_service is restarted on a corrected file'
PHRASE = "'opening_quote_max_age_s' is not a number of seconds from 1 to 86400"
# What a trader.yaml can state under the key that is no bound, and how YAML is to state it.
NO_BOUND = [(0, '0'), (-1, '-1'), (NAN, '.nan'), ('soon', 'soon'), (86401, '86401'), (0.5, '0.5'),
            (math.inf, '.inf'), (True, 'true'), ('90', "'90'"), ([60], '[60]')]


class TestTheSetting:
    def test_the_key_stated_with_no_value_is_not_stated(self, site):
        """YAML null: the Container hands a constructor no value for it, as for every key,
        and the bound is the default."""
        trader = start(site(text=f'{QUOTE_AGE}:\n'))
        assert trader._opening_quote_max_age_s == 60.0 and trader._config_findings == ()

    def test_it_is_sixty_seconds_when_neither_the_file_nor_the_environment_states_it(self, site):
        assert QUOTE_AGE not in yaml.safe_load(TEMPLATE.read_text()), 'the fixture: the template does not state it'
        trader = start(site())
        assert trader._opening_quote_max_age_s == 60.0 and trader._opening_quote_setting_error is None
        assert trader._config_findings == () and trader.opening_config_error() is None

    @pytest.mark.parametrize('written, held', [(90, 90.0), (1, 1.0), (86400, 86400.0), (2.5, 2.5)])
    def test_a_number_of_seconds_in_the_file_is_the_bound(self, site, written, held):
        container = Container(str(site({QUOTE_AGE: written})))
        assert container.findings == (), 'the key is one the file may state'
        trader = container.resolve(Trader, simulation=False)
        assert trader._opening_quote_max_age_s == held and type(trader._opening_quote_max_age_s) is float
        assert trader._config_findings == ()

    def test_ninety_from_the_environment_is_ninety_seconds_and_wins_over_the_file(self, site, monkeypatch):
        monkeypatch.setenv('OPENING_QUOTE_MAX_AGE_S', '90')
        trader = start(site({QUOTE_AGE: 30}))
        assert trader._opening_quote_max_age_s == 90.0 and trader._config_findings == ()
        trader.client = SimpleNamespace(_md_lost_at=None)
        trader._quote_clock = lambda: NOW
        assert trader._opening_quote_gap(quote(age=89.0)) is None
        assert 'within 90s' in trader._opening_quote_gap(quote(age=91.0))

    @pytest.mark.parametrize('value, written', NO_BOUND, ids=[written for _value, written in NO_BOUND])
    def test_a_value_that_is_no_bound_starts_a_service_that_says_so_once_and_sends_no_opening(
            self, site, caplog, value, written):
        """Decision 15's rule, not a refusal to start: a refusal to start takes the service's
        exits with it, and this key governs openings only."""
        path = site(text=f'{QUOTE_AGE}: {written}\n')
        with caplog.at_level(logging.ERROR):
            trader = start(path)                                        # it STARTS
        assert trader._config_findings == (THE_FINDING,)
        assert trader._opening_quote_max_age_s is None
        # ... one ERROR, naming the key and the value
        said = [record.getMessage() for record in caplog.records
                if record.levelno == logging.ERROR and record.getMessage().startswith('trader.yaml is not understood')]
        assert len(said) == 1 and '(1 finding(s))' in said[0] and PHRASE in said[0]
        assert f'[opening_quote_max_age_s is not usable ({value!r})]' in said[0]
        # ... every opening is refused by the shared opening policy, with the fixed sentence
        sentence = trader.opening_config_error()
        assert sentence == f'{START}1 finding(s): {PHRASE}{END}'
        refused = opening_policy(trader)
        assert (refused.approved, refused.reason) == (False, sentence)
        # ... and the rule answers the setting for every quote
        assert trader._opening_quote_gap(quote()) == f'opening_quote_max_age_s is not usable ({value!r})'

    @pytest.mark.parametrize('raw', ['nan', '0', '-1', '86401', 'inf', '0.5'])
    def test_a_number_from_the_environment_that_is_no_bound_is_a_finding_on_what_the_trader_holds(
            self, site, monkeypatch, raw):
        monkeypatch.setenv('OPENING_QUOTE_MAX_AGE_S', raw)
        container = Container(str(site()))
        assert container.findings == ()                                 # the FILE is understood
        trader = container.resolve(Trader, simulation=False)
        assert trader._config_findings == (THE_FINDING,)
        assert opening_policy(trader).approved is False
        assert trader._opening_quote_gap(quote()) == f'opening_quote_max_age_s is not usable ({float(raw)!r})'

    def test_text_from_the_environment_is_refused_by_the_container_as_every_typed_variable_is(self, site, monkeypatch):
        """Pinned as it stands, not as it should be: ``Container._coerce_env_value`` raises for
        a variable that is no number BEFORE the Trader is handed anything, for this key as for
        ``APPROVER_REQUIRED_ABOVE_USD`` and ``GATEWAY_LOST_AFTER_S``. The same text in the
        FILE starts the service (the table above)."""
        monkeypatch.setenv('OPENING_QUOTE_MAX_AGE_S', 'soon')
        with pytest.raises(ContainerResolutionError, match="OPENING_QUOTE_MAX_AGE_S='soon'"):
            start(site())

    def test_the_finding_stands_beside_the_others_in_one_error(self, site, caplog):
        with caplog.at_level(logging.ERROR):
            trader = start(site({'require_proposal_aproval': True, QUOTE_AGE: 0}))
        assert [finding.kind for finding in trader._config_findings] == ['unread-key', NOT_A_QUOTE_AGE]
        said = [record.getMessage() for record in caplog.records
                if record.levelno == logging.ERROR and record.getMessage().startswith('trader.yaml is not understood')]
        assert len(said) == 1 and '(2 finding(s))' in said[0] and PHRASE in said[0]

    def test_the_sentence_an_opening_is_told_is_fixed_and_carries_no_filing_word(self):
        assert THE_FINDING.sentence == PHRASE
        assert refusal_text((THE_FINDING,)) == f'{START}1 finding(s): {PHRASE}{END}'
        assert not [word for word in FILING_WORDS if word in PHRASE.lower()]
