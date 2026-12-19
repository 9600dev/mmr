"""MMR read-only web dashboard.

Renders per-currency cash, positions + P&L, strategy state, and trade
proposals. Everything is read-only except proposal approve / reject.

Runs *inside* the mmr container: it needs the proposals DuckDB (in the
``mmr_db_data`` named volume) plus the trader_service ZMQ RPC. Launched by
``scripts/start_services.sh`` as ``python3 -m web.app``. It binds ``WEB_HOST`` (default
``127.0.0.1``) on ``WEB_PORT`` (default 7424). In the container
``scripts/start_services.sh`` sets ``WEB_HOST=0.0.0.0`` so the compose port mapping
(``127.0.0.1:7424`` on the host) can reach it; on the host (hybrid mode) it
stays on loopback, because there is no authentication unless ``MMR_WEB_TOKEN``
is set and the page carries the account, the positions and the approve button.

Design notes:
- The MMR SDK's RPC client uses a *synchronous* ZMQ socket guarded by its own
  internal ``threading.Lock`` (``clientserver.RPCClient``), so a single shared
  connection is safe across FastAPI's threadpool.
- Route handlers are plain ``def`` (not ``async def``) so FastAPI runs them in
  its threadpool. The SDK internally calls ``asyncio.run()``, which would raise
  if invoked from inside an already-running event loop — the threadpool avoids
  that.
- Each dashboard section fetches independently and degrades to an error banner
  if trader_service is unreachable, so a service blip never blanks the page.
  Proposals are local DuckDB and keep working even when trader_service is down.
- Speed (2026-11-05: page was ~2s / 135KB on every 15s refresh): the risk
  section's correlation history (daily closes + universe conIds) is cached for
  ``MMR_WEB_RISK_HISTORY_TTL`` seconds (default 300, 0 = off) while exposure is
  still computed live; reasoning markdown is memoised; responses are gzipped;
  each section's cost is reported in the ``Server-Timing`` response header.
"""
from __future__ import annotations

import functools
import html as _html
import logging
import os
import re
import secrets
import threading
import time
from pathlib import Path
from typing import Any, Callable, Optional
from urllib.parse import quote

import markdown as _markdown
import pandas as pd
from fastapi import FastAPI, Form, HTTPException, Request
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import RedirectResponse
from fastapi.templating import Jinja2Templates

logger = logging.getLogger('web')

# Proposal reasoning is UNTRUSTED: it originates from an LLM (prompt-injectable)
# and from scraped news headlines (attacker-controlled). It is rendered into the
# always-present DOM, so an <img onerror> / <script> payload would execute on
# page load and could same-origin POST to the approve endpoint. We therefore
# sanitize before marking it safe. Two layers:
#   1. Prefer nh3 (Rust ammonia bindings) if installed — a real HTML sanitizer.
#   2. Fallback (no nh3 in the image yet): HTML-escape the source BEFORE markdown
#      so any raw tag becomes inert text, then strip non-http(s)/mailto link
#      schemes from generated anchors (kills javascript: URIs).
try:
    import nh3 as _nh3  # type: ignore
except Exception:  # pragma: no cover - nh3 optional
    _nh3 = None

_MD = _markdown.Markdown(extensions=[
    'fenced_code', 'tables', 'sane_lists', 'nl2br', 'pymdownx.magiclink',
])

_ALLOWED_URL_SCHEMES = ('http:', 'https:', 'mailto:')
_ANCHOR_RE = re.compile(r'<a\b[^>]*\bhref\s*=\s*(["\'])(.*?)\1', re.IGNORECASE | re.DOTALL)


def _neutralize_bad_hrefs(html: str) -> str:
    """Replace anchors whose href is not an allowed scheme with inert text."""
    def repl(m: re.Match) -> str:
        href = (m.group(2) or '').strip().lower()
        if href.startswith(_ALLOWED_URL_SCHEMES) or href.startswith(('/', '#')) or href.startswith('www.'):
            return m.group(0)
        # Drop the href entirely (leaves <a ...> with no navigation).
        return '<a '
    return _ANCHOR_RE.sub(repl, html)


# The shared Markdown instance is stateful (reset()/convert()) and route
# handlers run concurrently in FastAPI's threadpool, so conversions are
# serialised.
_MD_LOCK = threading.Lock()


def _render_md(text: Any) -> str:
    if not text:
        return ''
    return _render_md_cached(str(text))


# Rendering is a pure function of the text, and the page re-renders the same
# ~100 proposals' reasoning every 15s auto-refresh — memoise it. Bounded so a
# long-running process cannot grow without limit.
@functools.lru_cache(maxsize=1024)
def _render_md_cached(text: str) -> str:
    with _MD_LOCK:
        if _nh3 is not None:
            _MD.reset()
            raw = _MD.convert(text)
            html = _nh3.clean(
                raw,
                link_rel='noopener noreferrer nofollow',
            )
        else:
            # Escape first so raw HTML tags can never be emitted; markdown syntax
            # (*, _, [](), `) survives escaping untouched.
            _MD.reset()
            html = _MD.convert(_html.escape(text, quote=False))
            html = _neutralize_bad_hrefs(html)
    # Reasoning links point at external references — open them in a new tab.
    return html.replace('<a href=', '<a target="_blank" rel="noopener noreferrer" href=')


def _preview(text: Any, n: int = 90) -> str:
    """One-line, collapsed-whitespace snippet of the reasoning for the cell."""
    s = ' '.join(str(text or '').split())
    return (s[: n - 1] + '…') if len(s) > n else s

app = FastAPI(title='MMR Dashboard')
# The page is ~135KB of highly repetitive HTML (mostly proposal reasoning
# popups) re-fetched every 15s; gzip shrinks it several-fold losslessly.
app.add_middleware(GZipMiddleware, minimum_size=1000)
_TEMPLATES = Jinja2Templates(directory=str(Path(__file__).parent / 'templates'))

# CSRF: a per-process token embedded as a hidden field in every approve/reject
# form and verified on POST. This blocks the blind cross-origin / injected POST
# that could otherwise place a live order (the endpoints have no other auth).
# Even with reasoning now sanitized, defense-in-depth: a mutating endpoint that
# places real orders must not be triggerable by a forged request.
_CSRF_TOKEN = secrets.token_urlsafe(32)

# Optional shared-secret gate for the whole dashboard. When MMR_WEB_TOKEN is set,
# every request must present it (?token= or X-MMR-Token header). Unset ⇒ open,
# relying on the compose 127.0.0.1-only port mapping (documented default).
_ACCESS_TOKEN = os.environ.get('MMR_WEB_TOKEN', '').strip()


def _check_access(request: Request, form_token: str = '') -> str:
    """Enforce the MMR_WEB_TOKEN gate; return the token to carry forward.

    The token may arrive as the ``X-MMR-Token`` header, the ``?token=`` query
    parameter, or the hidden ``token`` field of the approve/reject forms (a
    plain HTML form can send neither a header nor, once posted, the page's
    query string). Returns '' when the dashboard is not token-gated, so nothing
    is added to a form or a redirect in the default configuration.
    """
    if not _ACCESS_TOKEN:
        return ''
    supplied = (request.headers.get('X-MMR-Token') or request.query_params.get('token')
                or form_token or '')
    # Compared as bytes: compare_digest raises on a non-ASCII str, which would
    # turn a garbage token into a 500 instead of a 401.
    if not secrets.compare_digest(supplied.encode('utf-8'), _ACCESS_TOKEN.encode('utf-8')):
        raise HTTPException(status_code=401, detail='unauthorized')
    return _ACCESS_TOKEN


def _dashboard_url(flash: str, token: str) -> str:
    """Where approve/reject send the browser back to, still signed in."""
    target = f'/?flash={quote(flash)}'
    if token:
        target += f'&token={quote(token, safe="")}'
    return target


def _check_csrf(token: str) -> None:
    if not secrets.compare_digest(token or '', _CSRF_TOKEN):
        raise HTTPException(status_code=403, detail='CSRF token mismatch')

# States that count as "live / enabled" (mirrors strategy_runtime semantics).
_ENABLED_STATES = {'RUNNING', 'WAITING_HISTORICAL_DATA', 'INSTALLED'}

# ---------------------------------------------------------------------------
# Shared SDK connection
# ---------------------------------------------------------------------------
_mmr_lock = threading.Lock()
_mmr: Optional[Any] = None


def _get_mmr():
    global _mmr
    if _mmr is None:
        from trader.sdk import MMR
        _mmr = MMR().connect()
    return _mmr


def _reset_mmr():
    global _mmr
    try:
        if _mmr is not None and hasattr(_mmr, 'close'):
            _mmr.close()
    except Exception:
        pass
    _mmr = None


def _call(fn: Callable[[Any], Any], *, retry: bool = True):
    """Run an SDK op under the shared lock, reconnecting once on drop."""
    with _mmr_lock:
        try:
            return fn(_get_mmr())
        except (ConnectionError, TimeoutError):
            if not retry:
                raise
            _reset_mmr()
            return fn(_get_mmr())


# ---------------------------------------------------------------------------
# Fetchers — each converts SDK output to plain JSON-friendly structures
# ---------------------------------------------------------------------------
def _records(df) -> list[dict]:
    """DataFrame -> list of clean dicts (NaN -> None, numpy scalars -> native)."""
    if df is None or not hasattr(df, 'to_dict') or getattr(df, 'empty', True):
        return []
    out = []
    for rec in df.to_dict('records'):
        clean: dict = {}
        for k, v in rec.items():
            if isinstance(v, float) and pd.isna(v):
                clean[k] = None
            elif hasattr(v, 'item') and not isinstance(v, (list, tuple)):
                try:
                    clean[k] = v.item()
                except Exception:
                    clean[k] = v
            else:
                clean[k] = v
        out.append(clean)
    return out


def fetch_cash() -> Optional[dict]:
    return _call(lambda m: m.account_cash())


def fetch_snapshot() -> Optional[dict]:
    return _call(lambda m: m.portfolio_snapshot())


def fetch_status() -> Optional[dict]:
    return _call(lambda m: m.status())


def _risk_history_ttl() -> float:
    raw = os.environ.get('MMR_WEB_RISK_HISTORY_TTL', '300')
    try:
        ttl = float(raw)
    except ValueError:
        raise ValueError(
            f'MMR_WEB_RISK_HISTORY_TTL must be a number of seconds, got {raw!r}') from None
    return ttl


# Correlation clustering in the risk report reads ~60 DAILY closes per
# position plus the universe symbol→conId map from DuckDB — ~1.6s per page
# load for 15 positions, re-read on every 15s refresh although daily bars
# change at most a few times a day. Cache just those inputs (default 5 min,
# MMR_WEB_RISK_HISTORY_TTL; 0 disables). Exposure, weights, cluster weights and
# warnings are still computed from live positions on every request.
def _make_risk_history_cache():
    from trader.trading.portfolio_risk import CorrelationHistoryCache
    return CorrelationHistoryCache(ttl_seconds=_risk_history_ttl())


_RISK_HISTORY_CACHE = _make_risk_history_cache()


def fetch_risk() -> Optional[dict]:
    return _call(lambda m: m.risk_report(history_cache=_RISK_HISTORY_CACHE))


def fetch_risk_limits() -> Optional[dict]:
    return _call(lambda m: m.get_risk_limits())


def fetch_positions() -> list[dict]:
    return _records(_call(lambda m: m.portfolio()))


def fetch_strategies() -> list[dict]:
    rows = _records(_call(lambda m: m.strategies()))
    for r in rows:
        state = str(r.get('state') or '').upper()
        r['enabled'] = state in _ENABLED_STATES
        if isinstance(r.get('conids'), (list, tuple)):
            r['conids'] = ', '.join(str(c) for c in r['conids'])
    return rows


def fetch_proposals() -> list[dict]:
    # No status filter -> every proposal, with a 'status' column.
    rows = _records(_call(lambda m: m.proposals(limit=100)))
    for r in rows:
        raw = r.get('reasoning') or ''
        r['reasoning_preview'] = _preview(raw)
        r['reasoning_html'] = _render_md(raw)
        r['has_reasoning'] = bool(str(raw).strip())
    return rows


# ---------------------------------------------------------------------------
# Routes
# ---------------------------------------------------------------------------
@app.get('/healthz')
def healthz():
    return {'ok': True}


@app.get('/')
def dashboard(request: Request, flash: str = ''):
    access_token = _check_access(request)
    sections: dict[str, Any] = {}
    errors: dict[str, str] = {}
    fetchers: dict[str, Callable[[], Any]] = {
        'cash': fetch_cash,
        'snapshot': fetch_snapshot,
        'status': fetch_status,
        'risk': fetch_risk,
        'risk_limits': fetch_risk_limits,
        'positions': fetch_positions,
        'strategies': fetch_strategies,
        'proposals': fetch_proposals,
    }
    timings: dict[str, float] = {}
    for key, fn in fetchers.items():
        t0 = time.perf_counter()
        try:
            sections[key] = fn()
        except Exception as exc:  # noqa: BLE001 - surface, don't crash the page
            logger.warning('dashboard section %s failed: %s', key, exc)
            sections[key] = None
            errors[key] = f'{type(exc).__name__}: {exc}'
        timings[key] = (time.perf_counter() - t0) * 1000.0

    strategies = sections.get('strategies') or []
    t0 = time.perf_counter()
    response = _TEMPLATES.TemplateResponse(request, 'dashboard.html', {
        'cash': sections.get('cash'),
        'snapshot': sections.get('snapshot'),
        'status': sections.get('status'),
        'risk': sections.get('risk'),
        'risk_limits': sections.get('risk_limits'),
        'positions': sections.get('positions') or [],
        'strategies': strategies,
        'enabled_count': sum(1 for s in strategies if s.get('enabled')),
        'proposals': sections.get('proposals') or [],
        'errors': errors,
        'flash': flash,
        'csrf_token': _CSRF_TOKEN,
        # Rendered into the approve/reject forms; non-empty only for a request
        # that has just presented it.
        'access_token': access_token,
    })
    timings['render'] = (time.perf_counter() - t0) * 1000.0
    # Per-section cost, visible in browser devtools / `curl -D-` — this is how
    # the 2.3s page was diagnosed; keep it observable.
    response.headers['Server-Timing'] = ', '.join(
        f'{k};dur={v:.1f}' for k, v in timings.items())
    logger.debug('dashboard timings (ms): %s', timings)
    return response


def _with_replaced(pid: int, message: str, result: Any) -> str:
    """``message``, followed by the working exits the approved order replaced.

    An approved close placed beside a protective stop CANCELS the stop (exits
    may never exceed the position). The trader names what it cancelled in the
    reply's ``warnings`` - on a success, and on a failure that still placed
    something (a position-crossing order whose closing part went out) - and
    `mmr approve` prints them as "... Replaced: <exit>; <exit>". This page said
    "#N approved & submitted" and nothing else: 100 shares with a stop for 100,
    SELL 40 approved here, the stop gone, 60 shares left with no stop.

    The same words as `mmr approve`. A reply that names nothing gives
    ``message`` back unchanged, to the byte. The lines are text: the template
    escapes the whole message, like every other text of the page.

    This is a report about an order that has already been dealt with, so it
    can never change what the page says of that order: a list that cannot be
    read is logged and ``message`` stands as it is.
    """
    try:
        replaced = [str(line) for line in (getattr(result, 'warnings', None) or [])]
    except Exception as exc:  # noqa: BLE001 - a report must not replace the order's own message
        logger.warning('approve #%s: the exits it replaced could not be read from the reply (%s: %s); '
                       'check the working orders', pid, type(exc).__name__, exc)
        return message
    if not replaced:
        return message
    return f"{message}{'' if message.endswith('.') else '.'} Replaced: {'; '.join(replaced)}"


@app.post('/proposals/{pid}/approve')
def approve(pid: int, request: Request, csrf_token: str = Form(''), token: str = Form('')):
    """Approve a proposal — this PLACES A LIVE ORDER via trader_service."""
    access_token = _check_access(request, token)
    _check_csrf(csrf_token)
    try:
        result = _call(lambda m: m.approve(pid), retry=False)
        # SuccessFail.success is a (static) constructor, not a flag: reading it
        # as one made `ok is False` never true, so a risk-gate refusal, an
        # expired proposal and an IB rejection all flashed "approved".
        if not result.is_success():
            msg = f'#{pid} approve failed: {getattr(result, "error", "unknown error")}'
        else:
            msg = f'#{pid} approved & submitted'
        msg = _with_replaced(pid, msg, result)
    except Exception as exc:  # noqa: BLE001
        logger.warning('approve #%s failed: %s', pid, exc)
        msg = f'#{pid} approve error: {type(exc).__name__}: {exc}'
    return RedirectResponse(url=_dashboard_url(msg, access_token), status_code=303)


@app.post('/proposals/{pid}/reject')
def reject(pid: int, request: Request, reason: str = Form(''), csrf_token: str = Form(''),
           token: str = Form('')):
    access_token = _check_access(request, token)
    _check_csrf(csrf_token)
    try:
        ok = _call(lambda m: m.reject(pid, reason), retry=False)
        msg = f'#{pid} rejected' if ok else f'#{pid} not rejected (not pending?)'
    except Exception as exc:  # noqa: BLE001
        logger.warning('reject #%s failed: %s', pid, exc)
        msg = f'#{pid} reject error: {type(exc).__name__}: {exc}'
    return RedirectResponse(url=_dashboard_url(msg, access_token), status_code=303)


def bind_host() -> str:
    """Interface to listen on: ``WEB_HOST``, default loopback.

    This was a hard-coded 0.0.0.0. That is right inside the container (compose
    publishes the port on the host's loopback only) and wrong on the host,
    where hybrid mode put an unauthenticated approve button on the LAN. The
    container path (scripts/start_services.sh) now asks for 0.0.0.0 explicitly.
    """
    return os.environ.get('WEB_HOST', '').strip() or '127.0.0.1'


def main():
    import uvicorn
    port = int(os.environ.get('WEB_PORT', '7424'))
    host = bind_host()
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s %(levelname)s %(name)s %(message)s',
    )
    logger.info('MMR dashboard starting on %s:%d', host, port)
    uvicorn.run(app, host=host, port=port, log_level='info')


if __name__ == '__main__':
    main()
