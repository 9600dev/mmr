"""Web dashboard (web/app.py): page content, payload compression, caching.

Runs the FastAPI app in-process against a fake SDK (no trader_service, no
DuckDB). Covers the 2026-11-05 speed fix: the risk section shares a
CorrelationHistoryCache across requests, reasoning markdown is memoised,
responses are gzip-compressed (losslessly), and per-section Server-Timing is
reported — without dropping any information from the page.
"""
import datetime as dt
import gzip
import html as html_lib
import logging
import re
import time
from types import SimpleNamespace
from urllib.parse import parse_qs, urlsplit

import pandas as pd
import pytest
from fastapi.testclient import TestClient
from ib_async.objects import TradeLogEntry

import web.app as webapp
from trader.common.reactivex import SuccessFail
from trader.trading.portfolio_risk import CorrelationHistoryCache

SYMBOLS = [f'SYM{i:02d}' for i in range(15)]


class FakeMMR:
    def __init__(self):
        self.risk_caches = []

    def account_cash(self):
        return {'account': 'U1234567', 'base_currency': 'CAD',
                'currencies': {'CAD': {'cash': 1000.0, 'exchange_rate': 1.0, 'base_value': 1000.0},
                               'USD': {'cash': 500.0, 'exchange_rate': 1.37, 'base_value': 685.0}},
                'total_base_value': 1685.0}

    def portfolio_snapshot(self, *, portfolio_df=None):
        return {'currency': 'CAD', 'total_value': 150000.0, 'net_liquidation': 210000.0,
                'daily_pnl': -321.5, 'position_count': len(SYMBOLS), 'exposure_pct': 0.71,
                'movers': [], 'timestamp': '2026-11-05 10:00:00'}

    def status(self):
        return {'connected': True, 'account': 'U1234567', 'leverage': 0.71, 'cushion': 0.4,
                'account_values': {'BuyingPower': {'value': 400000.0, 'currency': 'CAD'}}}

    def risk_report(self, history_cache=None, *, portfolio_df=None):
        self.risk_caches.append(history_cache)
        return {'total_positions': len(SYMBOLS), 'net_liquidation': 210000.0,
                'gross_exposure_pct': 0.71, 'net_exposure_pct': 0.71,
                'long_exposure_pct': 0.71, 'short_exposure_pct': 0.0, 'hhi': 0.07,
                'warnings': [{'level': 'warning', 'message': 'SYM00 is 11.0% of portfolio (>10%)',
                              'symbols': ['SYM00']}],
                'summary': 'Portfolio has 15 positions with 71% gross exposure.'}

    def get_risk_limits(self):
        return {'max_leverage': 2.0, 'max_position_size_pct': 0.1, 'max_daily_loss': 5000.0,
                'max_open_orders': 20, 'max_signals_per_hour': 30}

    def portfolio(self):
        return pd.DataFrame([{
            'account': 'U1234567', 'conId': 1000 + i, 'symbol': s, 'position': 10 + i,
            'mktPrice': 100.0 + i, 'avgCost': 95.0, 'marketValue': (10 + i) * (100.0 + i),
            'currency': 'USD', 'unrealizedPNL': 50.0 * i, 'realizedPNL': 0.0, 'dailyPNL': -5.0 * i,
        } for i, s in enumerate(SYMBOLS)])

    def strategies(self):
        return pd.DataFrame([{'name': f'strat{i}', 'state': 'RUNNING' if i % 2 else 'STOPPED',
                              'state_code': 3, 'bar_size': '1 min', 'conids': [1000 + i],
                              'hist_days_prior': 5, 'auto_execute': False} for i in range(5)])

    def proposal_detail(self, pid):
        return {'trusted': {'symbol': SYMBOLS[pid % 15], 'order_type': 'MARKET', 'status': 'PENDING'}}

    def pending_proposal_details(self, checks):
        rows = self.proposals(limit=100)
        return {int(pid): self.proposal_detail(int(pid)) for pid in rows[rows.status == 'PENDING'].id}

    def proposals(self, status=None, limit=50):
        return pd.DataFrame([{
            'id': i, 'created': '11/05 09:3{0}'.format(i % 10), 'symbol': SYMBOLS[i % 15],
            'action': 'BUY' if i % 2 else 'SELL', 'size': f'{i + 1} sh', 'conf': 0.6,
            'status': 'PENDING' if i < 3 else 'EXECUTED',
            'reasoning': f'## Thesis {i}\n\n' + ('- **momentum** breakout with volume ' * 20)
                         + f'\n\n[ref](https://example.com/{i})',
        } for i in range(limit)])


@pytest.fixture
def client(monkeypatch):
    fake = FakeMMR()
    monkeypatch.setattr(webapp, '_mmr', fake)
    monkeypatch.setattr(webapp, '_get_mmr', lambda: fake)
    monkeypatch.setattr(webapp, '_ACCESS_TOKEN', '')
    webapp._render_md_cached.cache_clear()
    return TestClient(webapp.app), fake


def test_page_renders_every_section(client):
    c, _ = client
    r = c.get('/')
    assert r.status_code == 200
    body = r.text
    for needle in ['U1234567', 'Cash by currency', 'strat1', 'Gross exposure', 'SYM14',
                   'Thesis 99', 'href="https://example.com/99"', 'Approve',
                   'SYM00 is 11.0% of portfolio']:
        assert needle in body, needle
    assert body.count('class="modal"') == 100     # every proposal keeps its popup


def test_gzip_is_lossless_and_much_smaller(client):
    c, _ = client
    plain = c.get('/', headers={'Accept-Encoding': 'identity'})
    zipped = c.get('/', headers={'Accept-Encoding': 'gzip'})
    assert 'content-encoding' not in plain.headers
    assert zipped.headers.get('content-encoding') == 'gzip'
    # httpx transparently decodes; compare the decoded page to the plain one
    # (modulo the per-request Server-Timing header, which is not in the body).
    assert zipped.text == plain.text
    wire = len(gzip.compress(plain.content))
    assert wire < len(plain.content) / 4


def test_risk_section_uses_shared_history_cache(client):
    c, fake = client
    c.get('/')
    c.get('/')
    assert len(fake.risk_caches) == 2
    assert all(isinstance(x, CorrelationHistoryCache) for x in fake.risk_caches)
    assert fake.risk_caches[0] is fake.risk_caches[1] is webapp._RISK_HISTORY_CACHE


def test_server_timing_reports_every_section(client):
    c, _ = client
    r = c.get('/')
    st = r.headers['server-timing']
    for key in ['cash', 'snapshot', 'status', 'risk', 'risk_limits', 'positions',
                'strategies', 'proposals', 'render']:
        assert f'{key};dur=' in st


def test_markdown_render_memoised_and_still_sanitized(client, monkeypatch):
    calls = {'n': 0}
    real_convert = webapp._MD.convert

    def counting(text):
        calls['n'] += 1
        return real_convert(text)

    monkeypatch.setattr(webapp._MD, 'convert', counting)
    payload = '<img src=x onerror=alert(1)> [x](javascript:alert(1)) **ok**'
    first = webapp._render_md(payload)
    second = webapp._render_md(payload)
    assert first == second
    assert calls['n'] == 1
    assert 'onerror' not in first and 'javascript:' not in first and '<strong>ok</strong>' in first
    assert webapp._render_md('') == ''
    assert webapp._render_md(None) == ''


def test_section_failure_still_degrades_to_banner(client, monkeypatch):
    c, fake = client

    def boom(history_cache=None, *, portfolio_df=None):
        raise ConnectionError('trader_service down')

    monkeypatch.setattr(fake, 'risk_report', boom)
    monkeypatch.setattr(fake, 'status', lambda: (_ for _ in ()).throw(ConnectionError('down')))
    r = c.get('/')
    assert r.status_code == 200
    assert 'trader_service: ConnectionError: trader_service down' in r.text
    assert 'SYM14' in r.text                       # other sections unaffected


def test_risk_history_ttl_env_validation(monkeypatch):
    monkeypatch.setenv('MMR_WEB_RISK_HISTORY_TTL', 'soon')
    with pytest.raises(ValueError, match='MMR_WEB_RISK_HISTORY_TTL'):
        webapp._risk_history_ttl()
    monkeypatch.setenv('MMR_WEB_RISK_HISTORY_TTL', '-5')
    with pytest.raises(ValueError):
        webapp._make_risk_history_cache()
    monkeypatch.setenv('MMR_WEB_RISK_HISTORY_TTL', '0')
    assert webapp._make_risk_history_cache().ttl_seconds == 0.0


def test_warm_page_overhead_is_small(client):
    """App-side cost of a warm page (fake SDK = zero RPC/DB time): template
    render + markdown + gzip. Generous bound; measured ~10-20ms."""
    c, _ = client
    c.get('/', headers={'Accept-Encoding': 'gzip'})
    t0 = time.perf_counter()
    for _ in range(5):
        c.get('/', headers={'Accept-Encoding': 'gzip'})
    per_page = (time.perf_counter() - t0) / 5
    assert per_page < 0.25, per_page


# ── the approval message names the exits the approved order replaced (BUG-342) ──
#
# An approved close beside a working stop cancels the stop (exits may never
# exceed the position). The trader names what it cancelled in the reply's
# ``warnings`` and `mmr approve` prints them as "... Replaced: <exit>; <exit>".
# The dashboard built its message from the proposal number alone: 100 shares
# held with a stop for 100, SELL 40 approved on the page, the stop cancelled,
# 60 shares left with no stop, and the page said "#12 approved & submitted".

STOP_GONE = ('cancelled working STP SELL 100 AMD stop 8 (order 5) — '
             'reducing orders may not exceed the position')
LIMIT_GONE = ('cancelled working LMT SELL 40 AMD limit 12 (order 6) — '
              'reducing orders may not exceed the position')
PARTIAL = ('PARTIAL: flip split: reduction 100 submitted, but the opening remainder of 50 '
           'was refused: risk gate unavailable')


def _approval(client, reply, pid=12):
    """Press Approve for #pid with ``reply`` as what ``MMR.approve`` answers
    (an exception instance is raised instead). Returns what the route asked
    of the SDK, the redirect it answered with, and the page the browser lands on."""
    c, fake = client
    asked = []

    def approve(*args, **kwargs):
        asked.append((args, kwargs))
        if isinstance(reply, BaseException):
            raise reply
        return reply

    fake.approve = approve
    response = c.post(f'/proposals/{pid}/approve', data={'csrf_token': webapp._CSRF_TOKEN},
                      follow_redirects=False)
    assert response.status_code == 303
    location = response.headers['location']
    landed = c.get(location)
    assert landed.status_code == 200
    return asked, location, landed.text


def _flash_sent(location):
    """The message the redirect carries, as the route wrote it."""
    return parse_qs(urlsplit(location).query, keep_blank_values=True)['flash'][0]


def _flash_shown(page):
    """The message as the page shows it: the flash banner, markup and all."""
    banner = re.search(r'<div class="flash">(.*?)</div>', page, re.DOTALL)
    assert banner, 'the page shows no message'
    return banner.group(1)


def _replied(ok, *, error=None, replaced=None, obj=None):
    reply = SuccessFail.success(obj=obj) if ok else SuccessFail.fail(error=error)
    reply.obj = obj
    reply.warnings = replaced
    return reply


def test_an_approval_that_replaced_a_stop_says_so_after_the_redirect(client):
    asked, location, page = _approval(client, _replied(True, obj=[7], replaced=[STOP_GONE]))
    assert _flash_sent(location) == f'#12 approved & submitted. Replaced: {STOP_GONE}'
    assert _flash_shown(page) == html_lib.escape(f'#12 approved & submitted. Replaced: {STOP_GONE}')
    assert asked == [((12,), {})]                 # the approval itself is asked for exactly as before


def test_every_replaced_exit_is_named_as_mmr_approve_prints_them(client):
    _, location, _ = _approval(client, _replied(True, obj=[7], replaced=[STOP_GONE, LIMIT_GONE]))
    assert _flash_sent(location) == f'#12 approved & submitted. Replaced: {STOP_GONE}; {LIMIT_GONE}'


@pytest.mark.parametrize('replaced', [None, [], ()], ids=['no list', 'an empty list', 'an empty tuple'])
def test_an_approval_that_replaced_nothing_is_byte_for_byte_what_it_was(client, replaced):
    """Control: with nothing replaced the redirect is today's, to the byte."""
    asked, location, page = _approval(client, _replied(True, obj=[7], replaced=replaced))
    assert location == '/?flash=%2312%20approved%20%26%20submitted'
    assert _flash_shown(page) == '#12 approved &amp; submitted'
    assert asked == [((12,), {})]


def test_a_reply_with_no_such_field_is_byte_for_byte_what_it_was(client):
    """Control: a reply object that has no ``warnings`` at all."""

    class Bare:
        def is_success(self):
            return True

    _, location, _ = _approval(client, Bare())
    assert location == '/?flash=%2312%20approved%20%26%20submitted'


def test_a_replaced_line_that_contains_markup_is_shown_as_text(client):
    """The lines are the server's words about an order and are escaped like
    every other text of the page: the banner sits on a page that carries the
    Approve button."""
    hostile = '<img src=x onerror=alert(1)> & <script>alert(2)</script>'
    _, location, page = _approval(client, _replied(True, obj=[7], replaced=[hostile]))
    assert _flash_sent(location) == f'#12 approved & submitted. Replaced: {hostile}'
    assert _flash_shown(page) == ('#12 approved &amp; submitted. Replaced: '
                                  '&lt;img src=x onerror=alert(1)&gt; &amp; &lt;script&gt;alert(2)&lt;/script&gt;')
    assert '<img src=x' not in page and '<script>alert(2)' not in page


def test_a_failure_that_still_placed_something_names_what_it_replaced_after_the_error(client):
    """A position-crossing order whose opening part was refused: the closing
    part went out and cancelled the stop. The page said the error and nothing
    of the stop."""
    reply = _replied(False, error=PARTIAL, replaced=[STOP_GONE],
                     obj={'reduction': {'status': 'SUBMITTED', 'quantity': 100.0, 'order_ids': [7]},
                          'opening': {'status': 'REJECTED', 'quantity': 50.0, 'order_ids': []}})
    asked, location, page = _approval(client, reply)
    assert _flash_sent(location) == f'#12 approve failed: {PARTIAL}. Replaced: {STOP_GONE}'
    assert _flash_shown(page) == html_lib.escape(f'#12 approve failed: {PARTIAL}. Replaced: {STOP_GONE}')
    assert asked == [((12,), {})]


def test_an_error_that_ends_its_sentence_is_not_given_a_second_full_stop(client):
    reply = _replied(False, error='PARTIAL: the opening remainder was refused.', replaced=[STOP_GONE])
    _, location, _ = _approval(client, reply)
    assert _flash_sent(location) == (f'#12 approve failed: PARTIAL: the opening remainder was refused. '
                                     f'Replaced: {STOP_GONE}')


@pytest.mark.parametrize('replaced', [None, []], ids=['no list', 'an empty list'])
def test_a_failure_that_replaced_nothing_is_byte_for_byte_what_it_was(client, replaced):
    """Control: a refusal's message is today's, to the byte."""
    reply = _replied(False, error='risk gate: max position size exceeded', replaced=replaced)
    _, location, page = _approval(client, reply)
    assert location == '/?flash=%2312%20approve%20failed%3A%20risk%20gate%3A%20max%20position%20size%20exceeded'
    assert _flash_shown(page) == '#12 approve failed: risk gate: max position size exceeded'


def test_an_approve_that_raises_is_reported_as_it_was(client):
    """Control: the exception branch reads no reply and is unchanged."""
    _, location, _ = _approval(client, ConnectionError('trader_service down'))
    assert _flash_sent(location) == '#12 approve error: ConnectionError: trader_service down'


@pytest.mark.parametrize('ok', [True, False], ids=['a success', 'a failure'])
def test_a_list_that_cannot_be_read_never_changes_what_the_page_says_of_the_order(client, caplog, ok):
    """Naming the replaced exits is a report. A list that cannot be read must
    not turn "approved & submitted" - an order that IS at the broker - into
    "approve error": the message is the one without the list, and the failure
    to read it is logged."""

    class Unreadable:
        def __str__(self):
            raise RuntimeError('this line cannot be put into words')

    for unreadable in (7, [STOP_GONE, Unreadable()]):
        caplog.clear()
        reply = _replied(ok, error=None if ok else 'PARTIAL: the opening remainder was refused',
                         replaced=unreadable)
        with caplog.at_level(logging.WARNING):
            _, location, _ = _approval(client, reply)
        assert _flash_sent(location) == ('#12 approved & submitted' if ok else
                                         '#12 approve failed: PARTIAL: the opening remainder was refused')
        assert any('#12' in record.getMessage() and 'replaced' in record.getMessage().lower()
                   for record in caplog.records if record.levelno >= logging.WARNING)


# --------------------------------------------------------------------------- what the approve button says it does

@pytest.mark.parametrize('mode, label, effect', [
    ('paper', 'PAPER ORDER: approve proposal #0', 'This places an order on the PAPER account.'),
    ('live', 'LIVE ORDER: approve proposal #0', 'This places a real order.'),
    (None, 'ORDER (trading mode NOT read): approve proposal #0', 'this may place a real order.'),
])
def test_the_approve_confirmation_names_the_mode_the_trader_service_reports(client, mode, label, effect):
    """Seen on the paper stack on 2026-12-21: the confirmation read 'LIVE ORDER ... This places a real
    order.' whatever the stack was. It follows the service's own statement now, and a mode that could
    not be read is worded as the one that costs money."""
    c, fake = client
    fake.trading_mode = lambda: mode
    body = c.get('/').text
    assert label in body and effect in body
    if mode == 'paper':
        assert 'LIVE ORDER' not in body and 'real order' not in body


def test_a_service_that_cannot_say_its_mode_does_not_cost_the_page(client):
    c, fake = client
    assert not hasattr(fake, 'trading_mode')
    r = c.get('/')
    assert r.status_code == 200 and 'ORDER (trading mode NOT read): approve proposal #0' in r.text


@pytest.mark.parametrize('status', [{'connected': False}, {'account_values': {'NetLiquidation': {
    'value': 10000, 'currency': 'CAD'}}}])
def test_partial_service_reply_and_flat_book(client, status):
    c, fake = client
    fake.status = lambda: status
    fake.portfolio_snapshot = lambda **kw: dict(position_count=0, total_value=0, daily_pnl=0)
    response = c.get('/')
    assert response.status_code == 200
    header = response.text.split('<header>')[1].split('</header>')[0]
    if 'account_values' in status:
        assert '10,000.00' in header
    else:
        assert 'Trader disconnected' in response.text
        assert '—' in header


def test_approver_reads_verified_contract_terms_and_actual_outcome(client):
    c, fake = client
    fake.proposals = lambda **kw: pd.DataFrame([
        dict(id=1, symbol='F', action='BUY', conf='60%', size='2 ct', order='LMT @0.01',
             contract='unverified words', status='PENDING'),
        dict(id=2, symbol='F', action='BUY', conf='100%', status='EXECUTED', outcome='cancelled_unfilled')])
    trusted = dict(symbol='F', sec_type='OPT', status='PENDING', contract='F 2026-12-31 12.5 C',
                   con_id=42, con_id_check='names F', order_type='LIMIT', limit_price=.01, tif='DAY',
                   stop_loss_price=.005, currency='USD', outside_rth=True)
    fake.proposal_detail = lambda pid: {'trusted': trusted}
    page = c.get('/').text
    prompt = page.split('data-confirm="')[1].split('"')[0]
    for text in ('F 2026-12-31 12.5 C', '@0.01', 'stop 0.005', 'DAY', 'outside regular hours', 'conId 42'):
        assert text in prompt and page.count(text) >= 2
    assert 'unverified words' not in page and 'CANCELLED UNFILLED' in page
    assert '60%' in page and '100%' in page
    trusted.update(contract=None, con_id_check='DIFFERS')
    page = c.get('/').text
    assert 'Cannot verify terms' in page and '/proposals/1/approve' not in page


def test_concurrent_refreshes_share_only_inflight_reads(client, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    import threading

    entered, release = threading.Event(), threading.Event()
    reads = []

    def load():
        reads.append(1)
        entered.set()
        assert release.wait(5)
        return object()
    monkeypatch.setattr(webapp, '_fetch_sections', load)
    with ThreadPoolExecutor(max_workers=3) as pool:
        first = pool.submit(webapp._read_sections)
        assert entered.wait(5)
        joined = threading.Event()
        original = webapp._refresh.result

        def wait():
            joined.set()
            return original()
        monkeypatch.setattr(webapp._refresh, 'result', wait)
        second = pool.submit(webapp._read_sections)
        assert joined.wait(5)
        webapp._invalidate_refresh()
        release.set()
        third = pool.submit(webapp._read_sections)
        assert first.result() is second.result()
        assert first.result() is not third.result()
        assert len(reads) == 2


@pytest.mark.parametrize('stated, said', [({'daily_pnl': -2345.67, 'max_daily_loss': 1000.0}, True), (None, False)])
def test_the_page_says_that_the_daily_loss_refuses_every_opening(client, monkeypatch, stated, said):
    """The page adds up the positions' figure; the check reads the account's. From the
    service's answer, through the SDK, to the page."""
    from test_sdk import _make_mmr_with_mock, _make_mock_rpc
    rpc = _make_mock_rpc()
    rpc.rpc.return_value.get_ib_account.return_value = 'U1234567'
    rpc.rpc.return_value.get_status.return_value = {'daily_loss_refuses_openings': stated} if stated else {}
    sdk = _make_mmr_with_mock(rpc)
    sdk._container.config.return_value = {}              # no database: this is about the service's answer
    status = sdk.status()
    assert status.get('daily_loss_refuses_openings') == stated
    monkeypatch.setattr(webapp, 'fetch_status', lambda: status)
    page = client[0].get('/').text
    assert ('Every new position is refused' in page) is said and ('-2,345.67' in page) is said


@pytest.mark.parametrize('status, said', [
    ({'connected': True, 'ib_upstream_connected': False, 'ib_upstream_down_s': 2510.0}, 'Cut off from IBKR for 42 minutes: prices, positions and results'),
    ({'connected': True, 'ib_upstream_connected': False}, 'Cut off from IBKR: prices, positions and results'),
    ({'connected': True, 'ib_upstream_connected': True}, None), ({'connected': False, 'ib_upstream_connected': False}, None), ({}, None)])
def test_a_page_of_old_figures_says_that_it_is_one(client, status, said):
    """2026-12-31: 40 minutes without IBKR, and the page had its figures and `No active risk warnings`."""
    c, fake = client
    fake.status = lambda: status
    text = ' '.join(re.sub(r'<[^>]+>', '', c.get('/').text).split())
    assert said in text if said else 'Cut off from IBKR' not in text


@pytest.mark.parametrize('sanitizer', [True, False], ids=['nh3', 'without nh3'])
@pytest.mark.parametrize('text', ['<img src="http://203.0.113.9/p.png">', '![chart](http://203.0.113.9/p.png)', '<IMG SRC=//203.0.113.9/p.png>'])
def test_a_proposal_cannot_make_the_operator_s_browser_fetch_an_image(client, monkeypatch, sanitizer, text):
    """The address is the proposer's, and the page fetched it as it opened (2026-12-23)."""
    from web import app as web
    if not sanitizer:
        monkeypatch.setattr(web, '_nh3', None)
    web._render_md_cached.cache_clear()
    try:
        shown = web._render_md(f'before {text} **after**')
        assert '<img' not in shown.lower() and 'before' in shown and '<strong>after</strong>' in shown
    finally:
        web._render_md_cached.cache_clear()


# ---------------------------------------------------------------------------
# IB's refusal comes a tenth of a second after the order: an order for the open,
# sent during the session, was flashed "approved & submitted" (2026-12-23).
# ---------------------------------------------------------------------------
def _at_ib(number, status, said=''):
    log = [TradeLogEntry(dt.datetime(2026, 12, 23, tzinfo=dt.timezone.utc), status, said)] if said else []
    return SimpleNamespace(order=SimpleNamespace(orderId=number, orderRef='global|mmr:x'), log=log,
                           orderStatus=SimpleNamespace(status=status, filled=0.0))


def test_an_approved_order_ib_refuses_at_once_is_flashed_with_its_reason(client):
    client[1]._latest_trades = lambda: [_at_ib(7, 'Cancelled', 'Order Canceled - reason:At the open order can not be executed.')]
    _, location, page = _approval(client, _replied(True, obj=[7]))
    assert _flash_sent(location) == ('#12 approved & submitted. IB refused order 7 (Cancelled, nothing filled): '
                                     'At the open order can not be executed.')
    assert _flash_shown(page) == html_lib.escape(_flash_sent(location))


@pytest.mark.parametrize('book', [
    lambda: [_at_ib(7, 'Submitted')],
    lambda: [_at_ib(8, 'Cancelled', 'another order')],
    lambda: (_ for _ in ()).throw(TimeoutError('no answer'))])
def test_an_order_that_stands_or_cannot_be_read_again_is_flashed_as_before(client, book):
    client[1]._latest_trades = book
    _, location, _ = _approval(client, _replied(True, obj=[7]))
    assert _flash_sent(location) == '#12 approved & submitted'
