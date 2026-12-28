"""Found by using the REPL, second round of 2026-12-22: what a refusal says.

The first is more than words. IB's refusal of a quote is raised as
``Exception(IBAIORxError(...))``; the client's allowlist refuses that class, so it refused the
WHOLE reply and reported "outcome UNKNOWN" for a quote IB had refused within a second - and for
an order refused because of it, which the strategy executor then held as unresolved.
"""
from __future__ import annotations

import asyncio
import io
import json
import logging
import shlex
from types import SimpleNamespace

import pytest
from ib_async import Contract
from rich.console import Console

from agent_surface_harness import (AccountRpc, Holding, no_role_from_the_shell, nothing_leaves_the_process,  # noqa: F401 (fixtures)
                                   run_mmr, sdk_over)
from approve_pipeline_fakes import CATALOGUE, FX, RecordingRpc, make_sdk
from test_clientserver_rpc import _free_port
from test_ideas_score_every_name import Ib
from trader import cli_front as front, mmr_cli as cli
from trader.common.reactivex import args_as_carried, SuccessFail
from trader.listeners.ib_informational import refusal_in_words
from trader.listeners.ibreactive import IBAIORxError
from trader.messaging.clientserver import pack, RPCClient, RPCHandler, rpcmethod, RPCServer, unpack
from trader.objects import BarSize
from trader.sdk import MMR
from trader.simulation.backtester import Backtester
from trader.tools.idea_scanner import data_route, IBIdeaScanner
from trader.trading.order_structure import structural_rejection
from trader.trading.proposal import ExecutionSpec
from trader.trading.trading_runtime import Trader

TENCENT = Contract(conId=152791428, symbol='700', secType='STK', exchange='SEHK', primaryExchange='SEHK',
                   currency='HKD')
NOT_SUBSCRIBED = IBAIORxError(538, 354, 'Requested market data is not subscribed. Check API status', TENCENT)


@pytest.fixture
def screen(monkeypatch):
    out = io.StringIO()
    monkeypatch.setattr(cli, 'console', Console(file=out, width=250, no_color=True))
    monkeypatch.setattr(cli, '_json_mode', False)
    return out


# ── a refusal reaches the one who asked ──────────────────────────────────────

class _Service(RPCHandler):
    @rpcmethod
    async def get_snapshot(self):
        raise Exception(NOT_SUBSCRIBED)

    @rpcmethod
    async def place(self):
        return SuccessFail.never_sent(error='REJECTED: no quote', exception=Exception(NOT_SUBSCRIBED))


@pytest.mark.parametrize('method', ['get_snapshot', 'place'])
def test_a_quote_ib_refuses_is_answered_with_ibs_reason_and_not_unknown(method):
    async def ask():
        port = _free_port()
        server = RPCServer(_Service(), 'tcp://127.0.0.1', port)
        await server.serve()
        client = RPCClient(zmq_server_port=port, timeout=5)
        try:
            await client.connect()
            return await asyncio.to_thread(lambda: getattr(client.rpc(), method)())
        finally:
            client.close()
            await server.aclose()
    if method == 'place':
        reply = asyncio.run(ask())
        assert (reply.is_success(), reply.not_submitted, reply.error) == (False, True, 'REJECTED: no quote')
        assert '354' in str(reply.exception)
        return
    with pytest.raises(Exception) as refused:
        asyncio.run(ask())
    assert 'UNKNOWN' not in str(refused.value) and str(NOT_SUBSCRIBED) in str(refused.value)
    assert refusal_in_words(refused.value) == ('this IB account has no market data subscription for SEHK '
                                               '(IB error 354)')


@pytest.mark.parametrize('exception', [
    ValueError('plain'), ValueError('a', 2, None, 1.5), KeyError('k'), OSError(2, 'gone'), RuntimeError()])
def test_an_exception_of_plain_values_crosses_as_it_was(exception):
    assert args_as_carried(exception.args) == exception.args
    back = unpack(pack(SuccessFail.fail(exception=exception))).exception
    assert type(back) is type(exception) and back.args == exception.args


def test_what_an_exception_holds_beside_its_arguments_does_not_cost_the_reply():
    ex = RuntimeError('refused')
    ex.cause = NOT_SUBSCRIBED                               # type: ignore[attr-defined]
    assert unpack(pack(SuccessFail.fail(exception=ex))).exception.args == ('refused',)


def test_other_words_of_ib_keep_their_text_and_other_errors_are_not_ibs():
    assert refusal_in_words(Exception(IBAIORxError(3, 200, 'No security definition', None))) == (
        'IB refused the request (error 200): No security definition')
    assert refusal_in_words(Exception(IBAIORxError(3, 354, 'not subscribed', None))) == (
        'this IB account has no market data subscription for this instrument (IB error 354)')
    assert refusal_in_words(Exception(IBAIORxError(3, 354, 'not subscribed.Delayed market data is available.8306 TSEJ', None))) == (
        'this IB account has no market data subscription for this instrument (IB error 354); prices of 15 minutes ago it does have: --delayed')
    assert refusal_in_words(ValueError('errorCode: 354')) is None


# ── a listing that does not take SMART ───────────────────────────────────────

@pytest.mark.parametrize('routes, listing, asked_on', [
    ('SEHK', 'SEHK', 'SEHK'), ('SMART,ASX,ASXCEN', 'ASX', 'SMART'), ('smart, TSE', 'TSE', 'SMART'),
    ('', 'SEHK', 'SMART'), (None, 'SEHK', 'SMART'), ('SEHK', '', 'SMART')])
def test_a_quote_is_asked_on_a_route_the_listing_has(routes, listing, asked_on):
    assert data_route(routes, listing) == asked_on


class _HongKong(Ib):
    asked: list = []

    def resolve_contract(self, contract):
        return [{'conId': 5, 'symbol': contract.symbol, 'currency': 'HKD', 'primaryExchange': 'SEHK',
                 'validExchanges': 'SEHK'}]

    def get_snapshots_batch(self, contracts, delayed):
        self.asked = [(c.exchange, c.primaryExchange) for c in contracts]
        return []

    def get_snapshot(self, contract, delayed):
        raise Exception(NOT_SUBSCRIBED)


def test_ideas_ask_hong_kong_on_its_own_exchange_and_pass_on_why_there_is_no_price(monkeypatch):
    monkeypatch.setattr('trader.messaging.clientserver.consume', lambda answer: answer)
    ib = _HongKong()
    with pytest.raises(Exception, match='no market data subscription for SEHK'):
        IBIdeaScanner(ib).scan('momentum', 'STK.HK.SEHK', etp_mode='none', tickers=['700', '5'])
    assert ib.asked == [('SEHK', 'SEHK')] * 2


def test_a_scan_with_no_price_for_any_row_says_so(monkeypatch):
    monkeypatch.setattr('trader.sdk.consume', lambda answer: answer)
    monkeypatch.setattr('trader.messaging.clientserver.consume', lambda answer: answer)
    ib = _HongKong()
    monkeypatch.setattr(MMR, '_rpc', property(lambda self: ib), raising=False)
    df = MMR.__new__(MMR)._enrich_scan_rows([
        {'rank': 1, 'symbol': '700', 'secType': 'STK', 'exchange': 'SEHK', 'currency': 'HKD',
         'conId': 152791428, 'stockType': 'COMMON', 'validExchanges': 'SEHK'}])
    assert ib.asked == [('SEHK', 'SEHK')] and list(df['symbol']) == ['700']
    (said,) = df.attrs['warnings']
    assert 'no snapshot for 1 row(s): 700' in said and 'no market data subscription for SEHK' in said


# ── an order that is refused, or is not what it looks like ───────────────────

def test_one_refusal_is_printed_once_and_a_second_reason_still_is(screen):
    said = 'REJECTED: intent direct:1: too large'
    cli._print_trade_result(SuccessFail.fail(error=said, exception=Exception(said)), 'BUY', 'F')
    assert screen.getvalue().count('too large') == 1
    cli._print_trade_result(SuccessFail.fail(error='REJECTED', exception=Exception('the cause')), 'BUY', 'F')
    assert 'the cause' in screen.getvalue()


def test_a_size_that_is_none_is_said_as_a_number():
    from decimal import Decimal
    said = structural_rejection('BUY', Decimal('-1.0'), 'MKT', 0.0, 0.0)      # type: ignore[arg-type]
    assert said == 'the quantity has to be a positive number (got -1.0)'


# ── from trading on the paper account ────────────────────────────────────────

TRAIL_120 = 'cancelled working TRAIL SELL 120 S32 (order 89) — reducing orders may not exceed the position'


@pytest.mark.parametrize('replaced, sent, left', [
    ([TRAIL_120], 20, 100.0), ([TRAIL_120], 120, 0.0), ([TRAIL_120], 150, 0.0), ([TRAIL_120], None, 0.0), ([], 20, 0.0),
    (['cancelled working LMT SELL 130 S32 limit 5.1 (order 102) — reducing', 'cancelled working STP SELL 130 S32 stop 4.3 '
      '(order 103) — reducing'], 30, 100.0),                                     # a bracket's two legs cover the same shares
    (['cancelled working STP LMT BUY 40 F stop 9 limit 9.1 (order 7) — reducing'], 15, 25.0),
    (['a cancel was requested for working STP SELL 50 F (order 4) and its end has not been seen'], 10, 0.0)])
def test_a_part_exit_counts_the_shares_whose_stop_it_took(replaced, sent, left):
    assert cli.left_without_an_exit(replaced, sent) == left


def test_a_part_sale_that_cancels_the_stop_says_what_is_left_bare(screen, monkeypatch):
    monkeypatch.setattr(cli, '_order_status', lambda trade: ('Submitted', []))
    monkeypatch.setattr(cli, 'held_order_notes', lambda *a: [])
    def printed(sec_type):
        reply = SuccessFail.success(obj=SimpleNamespace(order=SimpleNamespace(orderId=91, totalQuantity=20.0),
                                                        contract=SimpleNamespace(secType=sec_type)))
        reply.warnings = [TRAIL_120]
        cli._print_trade_result(reply, 'SELL', 'S32')
        said, _ = ' '.join(screen.getvalue().split()), (screen.seek(0), screen.truncate())
        return said
    said = printed('STK')
    assert '100 S32 that had a working exit have none now' in said and 'mmr protect S32 --stop PRICE' in said
    assert 'none now' not in printed('OPT')                     # `protect` takes a ticker


@pytest.mark.parametrize('sold, kind, held, left', [(4, 'STK', 10.0, '`mmr protect F --stop PRICE`'), (10, 'STK', 10.0, None), (4, 'FUT', 10.0, '`mmr protect --conid 9599491 --stop PRICE`'),
                                                    (4, 'STK', -10.0, '`mmr protect F --stop PRICE --action BUY`')])
@pytest.mark.parametrize('as_json', [False, True])
def test_a_close_of_a_part_says_what_is_left_bare(sold, kind, held, left, as_json):
    """`approve` said it of the same sale, and the document said that `close` did (2026-12-28)."""
    reply = SuccessFail.success(obj=SimpleNamespace(order=SimpleNamespace(orderId=91, totalQuantity=float(sold)), log=[],
                                                    orderStatus=SimpleNamespace(status='Filled'), contract=SimpleNamespace(secType=kind)))
    reply.warnings = ['cancelled working TRAIL SELL 10 F (order 90) — reducing orders may not exceed the position']
    book = AccountRpc((Holding('F', 9599491, held, primary='NYSE', price=12.45),), place_order_simple=lambda **order: reply)
    result = run_mmr([*(['--json'] if as_json else []), 'close', 'F', '--quantity', str(sold), '--yes'], sdk_over(book))
    said = json.loads(result.stdout).get('notes', []) if as_json else [result.flat]
    assert result.returncode == 0 and any(f'6 F that had a working exit have none now: {left}' in line for line in said) is (left is not None)


def _spec(**stated):
    return ExecutionSpec(**{'order_type': 'LIMIT', 'limit_price': 12.2, 'tif': 'GTD', 'good_till_date': '20261229 23:59:59 US/Eastern', **stated})


@pytest.mark.parametrize('action, spec, places', [
    ('BUY', _spec(exit_type='STOP_LOSS', stop_loss_price=11.9), 'mmr protect F --stop 11.9` places'),
    ('SELL', _spec(exit_type='BRACKET', stop_loss_price=12.9, take_profit_price=11.0), 'mmr protect F --stop 12.9 --action BUY` places'),
    ('BUY', _spec(exit_type='TRAILING_STOP', trailing_stop_percent=2.0), 'mmr protect F --trail 2` places'),
    ('BUY', _spec(exit_type='TRAILING_STOP', trailing_stop_amount=0.5), 'mmr protect F --trail 2` places a stop that stays (its distance is a percentage)'),
    ('BUY', _spec(), None), ('BUY', _spec(exit_type='STOP_LOSS', stop_loss_price=11.9, tif='GTC', good_till_date=None), None)])
def test_the_exits_of_an_entry_with_a_last_day_are_said_to_end_with_it(action, spec, places):
    """The stop of a Ford entry good till 2026-12-29 read `GTD 20261229` at IBKR: a stop stays, said everything that is read (2026-12-28)."""
    said = cli._exits_end_too_note(action, 'F', spec)
    assert (said is None) if places is None else (said is not None and places in said and '2026-12-29' in said)


@pytest.mark.parametrize('daily_pnl, evaluable, said', [
    (-2345.67, True, True), (-1000.0, True, False), (-10.0, True, False), (-2345.67, False, False)])
def test_status_and_verify_say_that_the_daily_loss_refuses_every_opening(daily_pnl, evaluable, said):
    trader = Trader.__new__(Trader)
    trader.risk_gate = SimpleNamespace(limits=SimpleNamespace(max_daily_loss=1000.0))
    trader._read_account_daily_pnl = lambda: (daily_pnl, evaluable)               # type: ignore[method-assign]
    stated = trader._daily_loss_refusing_openings()
    line = cli.daily_loss_line({'daily_loss_refuses_openings': stated} if stated else {})
    assert (line is not None) is said
    if line:
        assert '-2,345.67' in line and 'Exits still go out' in line
    trader.risk_gate = None                                                       # a report: it never raises
    assert trader._daily_loss_refusing_openings() is None


@pytest.mark.parametrize('width', [80, 129, 250])
def test_the_reservations_are_a_table_that_can_be_read(screen, monkeypatch, width):
    # At 80 the three ids filled the table and every other column was empty.
    monkeypatch.setattr(cli, 'console', Console(file=screen, width=width, no_color=True))
    row = {'intent_id': 'direct:0123456789abcdef0123456789abcdef', 'client_id': 5, 'order_id': 77, 'account': 'DUM000001',
           'conid': 193494541, 'action': 'SELL', 'quantity': 100.0, 'reserved_at': '2026-12-23T02:34:40.169179+00:00',
           'observation': {'status': 'Submitted', 'filled': 25.0}, 'blocking': True, 'reserved_quantity': 75.0, 'note': None}
    mmr = SimpleNamespace(list_order_reservations=lambda account, settled: [row, {**row, 'observation': None, 'blocking': False}])
    cli._handle_reservations(mmr, SimpleNamespace(res_action=None))
    said = ' '.join(screen.getvalue().split())
    for cell in ('direct:0123456789abcdef0123456789abcdef', '77', 'SELL 100', 'Submitted, 25 filled', '75',
                 '2026-12-23 02:34:40', 'not reported', '1 reservation(s) currently hold reduction capacity'):
        assert cell in said, cell


@pytest.mark.parametrize('order, flags', [
    ({'quantity': 1}, ('--market', '--limit')), ({'market': True}, ('--quantity', '--amount'))])
def test_an_order_with_half_missing_names_the_flags(order, flags):
    with pytest.raises(ValueError) as refused:
        MMR.__new__(MMR)._place_order('F', 'BUY', **order)
    assert all(flag in str(refused.value) for flag in flags)


@pytest.fixture
def sdk(tmp_path):
    logging.disable(logging.CRITICAL)
    try:
        yield make_sdk(str(tmp_path / 'proposals.duckdb'), RecordingRpc(CATALOGUE, fx=dict(FX)))
    finally:
        logging.disable(logging.NOTSET)


@pytest.mark.parametrize('held, argv, beyond, words', [
    (11.0, ('SELL', '--quantity', '5000'), {'held': 11.0, 'opens': 4989.0}, 'would OPEN a short position of 4989'),
    (11.0, ('SELL', '--quantity', '11'), None, None),
    (11.0, ('BUY', '--quantity', '50'), None, None),
    (0.0, ('SELL', '--quantity', '5'), {'held': 0.0, 'opens': 5.0}, 'no AMD is held: this sale would OPEN a short'),
    (0.0, ('BUY', '--quantity', '5'), None, None),
    (-4.0, ('SELL', '--quantity', '5'), {'held': -4.0, 'opens': 5.0}, 'already short 4'),
    (-4.0, ('BUY', '--quantity', '5'), {'held': -4.0, 'opens': 1.0}, 'would OPEN a long position of 1'),
    (-4.0, ('BUY', '--quantity', '4'), None, None),
    (None, ('SELL', '--quantity', '5000'), None, None),
])
def test_a_proposal_that_trades_through_the_holding_says_what_it_opens(
        sdk, screen, monkeypatch, capsys, held, argv, beyond, words):
    monkeypatch.setattr(sdk, '_held_quantity', lambda con_id: held if con_id else None)
    cli._handle_propose(sdk, cli.build_parser().parse_args(['propose', 'AMD', *argv, '--market']))
    assert sdk.opens_beyond_holding(1) == beyond
    said = ' '.join(screen.getvalue().split())
    assert 'Proposal #1 created (PENDING)' in said               # a report: the proposal is made
    assert (words in said) if words else ('OPEN' not in said and 'short' not in said), said


# ── names, sizes and vendors ─────────────────────────────────────────────────

def test_a_bar_size_nobody_has_is_answered_with_those_there_are(capsys):
    with pytest.raises(ValueError, match="unknown bar size '7 min': one of 1 secs, .*1 month"):
        BarSize.parse_str('7 min')
    for argv in (['data', 'query', 'AAPL', '--bar-size', '7 min'], ['history', 'list', '--bar_size', '7 min'],
                 ['backtest', '-s', 'x.py', '--class', 'X', '--conids', '1', '--bar-size', '7 min']):
        with pytest.raises(SystemExit):
            cli.build_parser().parse_args(argv)
        assert "unknown bar size '7 min': one of 1 secs" in capsys.readouterr().err
    assert all(BarSize.parse_str(size) == BarSize(i) for i, size in enumerate(BarSize.bar_sizes()))


def test_a_class_the_file_does_not_define_is_answered_with_those_it_does(tmp_path):
    source = tmp_path / 'two.py'
    source.write_text('from trader.trading.strategy import Strategy\n'
                      'class First(Strategy):\n    pass\nclass Second(Strategy):\n    pass\n')
    load = Backtester.__new__(Backtester)._load_strategy_class
    with pytest.raises(AttributeError, match="defines no class 'Nope'. Its strategies: First, Second$"):
        load(str(source), 'Nope')
    assert load(str(source), 'First').__name__ == 'First'


@pytest.mark.parametrize('text, said', [
    ('{"code":404,"message":"**symbol** or **figi** parameter is missing or invalid.","status":"error"}',
     'does not know this symbol'),
    ('{"code":400,"message":"**symbol** not found: USD/ZZZ. Please specify it correctly","status":"error"}',
     'does not know this symbol'),
    ('{"code":429,"message":"You have run out of API credits for the current minute.","status":"error"}',
     'over the requests-per-minute limit'),
    ('{"code":403,"message":"Your plan does not include it","status":"error"}',
     'TwelveData: Your plan does not include it (code 403)'),
    ('a bare message', 'TwelveData: a bare message'),
])
def test_twelvedata_refusals_are_sentences(text, said):
    from twelvedata.exceptions import TwelveDataError
    words = cli._twelvedata_words(TwelveDataError(text))
    assert words is not None and said in words and '{' not in words
    assert cli._twelvedata_words(ValueError(text)) is None


@pytest.mark.parametrize('stamp, venue, day', [
    ('2026-12-23T00:59:00+00:00', 'US/Eastern', '2026-12-22'),             # 19:59 in New York
    ('2026-12-22T13:00:00+00:00', 'Australia/Sydney', '2026-12-23'),       # a Sydney daily bar
    ('2026-12-22T05:00:00+00:00', '', '2026-12-22'), (None, '', '—')])
def test_data_status_dates_a_bar_by_the_day_at_its_venue(stamp, venue, day):
    assert cli._session_date(stamp, venue) == day


# ── a search that was not answered is not "no news" ──────────────────────────

LIMITED = {'results': [], 'engine_failures': {'google_news': 'http_429'}, 'rate_limited': True}
NOTHING = {'results': [], 'engine_failures': {}, 'rate_limited': False}


@pytest.fixture
def news(monkeypatch, screen):
    answers = {}
    monkeypatch.setattr(cli, '_news_service_health_or_die', lambda: None)
    monkeypatch.setattr(cli, '_news_service_post', lambda path, payload, timeout=0: answers[path])
    monkeypatch.setattr(cli, '_exit_code', 0, raising=False)

    def ask(argv, handler, **bodies):
        answers.update({f'/v1/{name}': body for name, body in bodies.items()})
        handler(cli.build_parser().parse_args(argv))
        return ' '.join(screen.getvalue().split())
    return ask


def test_a_search_over_the_providers_limit_is_a_failure_and_an_empty_one_is_not(news):
    said = news(['news-search', 'BHP dividend'], cli._handle_news_search, search=NOTHING)
    assert 'No results.' in said and 'not answered' not in said
    said = news(['news-search', 'BHP dividend'], cli._handle_news_search, search=LIMITED)
    assert 'google_news: http_429' in said and 'over its request limit' in said and '--engine ddg' in said
    said = news(['news-enrich', 'BHP'], cli._handle_news_enrich, search=LIMITED)
    assert said.count('over its request limit') == 2 and 'no search results' not in said


def test_a_fetched_page_names_what_fetched_it(news):
    said = news(['news-fetch', 'https://example.com/a'], cli._handle_news_fetch,
                scrape={'ok': True, 'article': {'title': 'T', 'markdown': 'words', 'fetcher_source': 'httpx'}})
    assert 'via httpx' in said


@pytest.mark.parametrize('limited, said_, code', [
    ({'AAA', 'BBB'}, 'none of the 2 symbols could be searched', 1),
    ({'BBB'}, '1 of 2 symbols could not be searched (BBB)', 0)])
def test_a_news_hunt_says_which_symbols_it_could_not_search(monkeypatch, news, screen, limited, said_, code):
    from trader.container import Container
    from trader.data import universe
    monkeypatch.setattr(Container, 'instance', classmethod(lambda cls: SimpleNamespace(config=lambda: {})))
    members = SimpleNamespace(security_definitions=[SimpleNamespace(symbol=s) for s in ('AAA', 'BBB')])
    monkeypatch.setattr(universe, 'UniverseAccessor', lambda *a: SimpleNamespace(get=lambda name: members))
    monkeypatch.setattr(cli, '_news_service_post', lambda path, payload, timeout=0: (
        LIMITED if payload['query'].split()[0] in limited else
        {'results': [{'title': 'found', 'url': 'https://x', 'published_at': ''}]}))
    failed = []
    real = cli.print_status
    monkeypatch.setattr(cli, 'print_status', lambda m, success=True: (failed.append(m) if not success else None, real(m, success=success)))
    cli._handle_news_universe(cli.build_parser().parse_args(['news-universe', 'mine']))
    assert said_ in ' '.join(screen.getvalue().split()) and len(failed) == code
    assert ('found' in screen.getvalue()) is (code == 0)




# ── a line that names a file of this machine, with the stack in a container ──

@pytest.fixture
def checkout(tmp_path, monkeypatch):
    root = tmp_path / 'checkout'
    (root / 'strategies').mkdir(parents=True)
    (root / 'strategies' / 'orb.py').write_text('ORB = 1\n')
    monkeypatch.setattr(front, 'CHECKOUT', str(root))
    monkeypatch.setattr(cli, 'CHECKOUT', str(root))
    monkeypatch.chdir(root)
    return root


@pytest.mark.parametrize('line', ['strategies create x', '--json strat create x', 'strategies create --directory d x'])
def test_creating_a_strategy_is_not_handed_to_the_container(line):
    assert front.writes_in_the_checkout(line.split())
    assert cli._database_command('strategies', line.split()) is None


@pytest.mark.parametrize('line', ['strategies list', 'strategies deploy create', 'universe create x', 'strategies'])
def test_the_rest_of_the_family_still_is(line):
    assert not front.writes_in_the_checkout(line.split())
    assert cli._database_command(line.split()[0], line.split()) == line.split()[0]


def test_a_created_strategy_is_in_the_checkout_and_says_how_it_gets_to_the_stack(
        checkout, tmp_path, monkeypatch, screen):
    monkeypatch.setattr(cli, '_container_for_command', lambda cmd: ('docker', 'mmr-mmr-1'))
    monkeypatch.chdir(tmp_path)                                     # typed from somewhere else
    cli._handle_strategy_create(cli.build_parser().parse_args(['strategies', 'create', 'my_orb']))
    assert 'class MyOrb(Strategy)' in (checkout / 'strategies' / 'my_orb.py').read_text()
    assert './run.sh sync' in screen.getvalue()


@pytest.mark.parametrize('name', ['bad name', '1st', '../up', 'a-b', 'orb.py', '_', 'none', ''])
def test_a_name_python_cannot_take_creates_nothing(checkout, monkeypatch, screen, name):
    monkeypatch.setattr(cli, '_container_for_command', lambda cmd: None)
    cli._handle_strategy_create(cli.build_parser().parse_args(['strategies', 'create', name]))
    assert 'cannot name a strategy' in screen.getvalue()
    assert [f.name for f in (checkout / 'strategies').iterdir()] == ['orb.py']


@pytest.mark.parametrize('line', ['universe import mine {}', '--json sweep run {} --dry-run'])
def test_a_data_file_goes_into_the_container_and_is_named_there(checkout, tmp_path, monkeypatch, line):
    typed = tmp_path / 'my file.csv'
    typed.write_text('GLD\n')
    sent = {}

    def run(argv, stdin=None, **kwargs):
        sent.update(argv=argv, content=stdin.read())
        return SimpleNamespace(returncode=0, stderr='')
    monkeypatch.setattr('subprocess.run', run)
    argv = [str(typed) if token == '{}' else token for token in line.split()]
    options, handed = front.prepared_for('docker', 'box', argv)
    directory, file = sent['argv'][-2:]
    assert options == [] and sent['content'] == b'GLD\n' and file == 'my file.csv'
    assert handed == [f'{directory}/{file}' if token == str(typed) else token for token in argv]

    monkeypatch.setattr('subprocess.run', lambda *a, **k: SimpleNamespace(returncode=1, stderr='no space'))
    with pytest.raises(SystemExit):
        front.prepared_for('docker', 'box', argv)


@pytest.mark.parametrize('line', [
    'universe import mine /nowhere.csv', 'portfolio', 'data query orb.py', 'backtest -s strategies/none.py --class X',
    'universe add strategies/orb.py'])
def test_any_other_line_is_handed_over_as_it_was_typed(checkout, line):
    assert front.prepared_for('docker', 'box', line.split()) == ([], line.split())


@pytest.mark.parametrize('line, as_sent', [
    ('backtest -s strategies/orb.py --class Orb', 'backtest -s strategies/orb.py --class Orb'),
    ('bt --strategy={root}/strategies/orb.py', 'bt --strategy=strategies/orb.py'),
    ('strategies gauntlet {root}/strategies/orb.py --class Orb', 'strategies gauntlet strategies/orb.py --class Orb'),
    ('strategies deploy --conids 1 orb', 'strategies deploy --conids 1 orb')])
def test_a_strategy_whose_copy_in_the_container_differs_is_said_so(checkout, tmp_path, monkeypatch, line, as_sent):
    options, handed = front.prepared_for('docker', 'box', line.format(root=checkout).split())
    assert handed == as_sent.split()
    flag, stamp = options
    environ = dict([stamp.split('=', 1)])
    assert flag == '-e' and stamp.endswith(':strategies/orb.py')

    box = tmp_path / 'box'
    (box / 'strategies').mkdir(parents=True)
    monkeypatch.chdir(box)
    assert 'not in the container' in (front.note_on_the_typed_source(environ) or '')
    (box / 'strategies' / 'orb.py').write_text('ORB = 0\n')
    assert "the container's is the one used here" in (front.note_on_the_typed_source(environ) or '')
    (box / 'strategies' / 'orb.py').write_text('ORB = 1\n')
    assert front.note_on_the_typed_source(environ) is None and front.note_on_the_typed_source({}) is None


# ── a fill is dated when it was executed, not when it was heard of ───────────

def test_a_replayed_fill_counts_for_the_day_it_was_executed_on(tmp_path):
    from trader.data.event_store import EventStore, EventType, TradingEvent
    from trader.data.execution_journal import ExecutionJournal
    import datetime as dt
    import json
    path = str(tmp_path / 'events.duckdb')
    store = EventStore(path)
    heard = dt.datetime.now().replace(microsecond=0)
    traded = heard - dt.timedelta(days=2)

    def fill(number, action, price):
        store.append(TradingEvent(EventType.ORDER_FILLED, heard + dt.timedelta(milliseconds=number), 'orb', conid=1,
                                  symbol='F', action=action, quantity=10, price=price, order_id=number,
                                  metadata={'price_evaluable': True, 'execId': f'x{number}',
                                            'broker_identity': f'DUM000001:perm:{number}'}))

    fill(1, 'BUY', 10.0), fill(2, 'SELL', 11.0)
    before = store.realized_pnl_by_strategy()['strategies']['orb']           # no journal: as recorded
    assert (before['realized_today'], before['realized_total']) == (10.0, 10.0)
    journal = ExecutionJournal(path)
    with journal.transaction() as conn:
        for number, at in ((1, traded), (2, traded + dt.timedelta(minutes=5))):
            conn.execute('INSERT INTO broker_execution_receipts VALUES (?, ?)',
                         (f'DUM000001:x{number}', json.dumps({'time': at.astimezone(dt.timezone.utc).isoformat()})))
    after = store.realized_pnl_by_strategy()['strategies']['orb']
    assert (after['realized_today'], after['realized_total']) == (0.0, 10.0)
    fill(3, 'BUY', 12.0)                                                     # one the journal states no time for
    listed = store.list_fills()
    assert [e.id for e in listed] == [3, 2, 1]
    assert [e.timestamp for e in listed][1:] == [traded + dt.timedelta(minutes=5), traded]
    assert abs(listed[0].timestamp - heard) < dt.timedelta(seconds=1)


def test_a_journal_that_cannot_be_read_costs_no_report(tmp_path):
    from trader.data.event_store import EventStore
    path = tmp_path / 'events.duckdb'
    store = EventStore(str(path))
    (tmp_path / 'events.duckdb.execution.sqlite3').write_text('not a database')
    assert store._execution_times() == {}


# ── small untruths ───────────────────────────────────────────────────────────

def test_a_backtest_run_that_never_was_is_not_deleted(tmp_path):
    from trader.data.backtest_store import BacktestStore
    store = BacktestStore(str(tmp_path / 'runs.duckdb'))
    assert store.delete(9999) is False
    needed = [(name, kind) for name, kind, null, *_ in store.db.execute('DESCRIBE backtest_runs', fetch='all')
              if null == 'NO' and name != 'id']
    value = {'VARCHAR': "'x'", 'TIMESTAMP': 'now()'}
    store.db.execute(f"INSERT INTO backtest_runs (id, {', '.join(name for name, _ in needed)}) "
                     f"VALUES (7, {', '.join(value.get(kind, '1') for _, kind in needed)})")
    assert store.delete(7) is True and store.delete(7) is False


@pytest.mark.parametrize('jobs, concurrency, seconds', [(1, 11, 90), (11, 11, 90), (12, 11, 180), (4, 1, 360)])
def test_one_job_takes_a_jobs_time_however_many_could_run_beside_it(
        tmp_path, monkeypatch, capsys, jobs, concurrency, seconds):
    import json
    from trader.container import Container
    monkeypatch.setattr(Container, 'instance', classmethod(lambda cls: SimpleNamespace(
        config=lambda: {'duckdb_path': str(tmp_path / 'main.duckdb'), 'history_duckdb_path': str(tmp_path / 'h.duckdb'),
                        'universe_library': 'Universes'})))
    manifest = tmp_path / 'm.yaml'
    manifest.write_text('sweeps:\n  - name: t\n    strategy: strategies/ma_crossover.py\n    class: MaCrossover\n'
                        f'    conids: [1]\n    concurrency: {concurrency}\n    param_grid: {{X: {list(range(jobs))}}}\n')
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._handle_sweep_run(cli.build_parser().parse_args(['sweep', 'run', str(manifest), '--dry-run', '--skip-freshness']))
    plan = json.loads(capsys.readouterr().out)['data']
    assert (plan['total_jobs'], plan['est_wall_seconds']) == (jobs, seconds)


def test_a_batch_of_quotes_is_a_table_for_people_and_a_document_for_programs(monkeypatch, screen, capsys):
    import json
    rows = [{'symbol': 'GOOGL', 'last': 289.9, 'change_pct': -0.08, 'volume': 21951654, 'source': 'twelvedata'}]
    mmr = SimpleNamespace(snapshot_batch=lambda *a, **k: rows)
    args = cli.build_parser().parse_args(['snapshot-batch', 'GOOGL', '--source', 'twelvedata'])
    cli.dispatch(mmr, args)
    said = screen.getvalue() + capsys.readouterr().out
    assert '21,951,654' in said and '-0.08%' in said and '{' not in said
    args = cli.build_parser().parse_args(['--json', 'snapshot-batch', 'GOOGL', '--source', 'twelvedata'])
    cli.dispatch(mmr, args)
    assert json.loads(capsys.readouterr().out)['data'] == rows


def test_an_import_names_the_rows_that_name_no_instrument(tmp_path, monkeypatch, screen):
    from trader.container import Container
    monkeypatch.setattr(Container, 'instance', classmethod(lambda cls: SimpleNamespace(
        config=lambda: {'duckdb_path': str(tmp_path / 'main.duckdb'), 'universe_library': 'Universes'})))
    csv_file = tmp_path / 'x.csv'

    def imported(text):
        csv_file.write_text(text)
        cli._handle_universe(SimpleNamespace(), cli.build_parser().parse_args(['universe', 'import', 'u', str(csv_file)]))
        said, _ = ' '.join(screen.getvalue().split()), (screen.seek(0), screen.truncate())
        return said
    assert imported('symbol,conId\nAMD,4391\n') == 'Imported 1 symbols into u'
    said = imported('symbol,conid\nGLD,51529211\nAMD,4391\n')
    assert 'Imported 2 symbols' in said and '2 of them state no conId' in said and 'GLD, AMD' in said


@pytest.fixture
def sizing(tmp_path, monkeypatch):
    from trader.trading import position_sizing
    path = tmp_path / 'position_sizing.yaml'
    monkeypatch.setattr(position_sizing, '_default_path', lambda: path)
    position_sizing.PositionSizingConfig(base_position_pct=0.02).save()
    return position_sizing.PositionSizingConfig


@pytest.mark.parametrize('key, value', [
    ('base', '-5'), ('base', '0'), ('base', 'nan'), ('base', 'inf'), ('base', 'abc'), ('base_pct', '3'),
    ('base_pct', '-0.1'), ('base_pct', 'nan'), ('daily_loss_limit', '-1'), ('daily_loss_limit', 'nan')])
def test_a_size_no_order_should_have_is_not_saved(sizing, screen, key, value):
    before = sizing.load()
    cli._handle_session(SimpleNamespace(), SimpleNamespace(session_action='set', key=key, value=value))
    assert 'nothing was changed' in screen.getvalue() and sizing.load() == before


def test_a_fixed_base_that_the_percentage_overrides_says_so(sizing, screen):
    def typed(key, value):
        cli._handle_session(SimpleNamespace(), SimpleNamespace(session_action='set', key=key, value=value))
        said, _ = ' '.join(screen.getvalue().split()), (screen.seek(0), screen.truncate())
        return said
    assert '`session set base_pct 0`' in typed('base', '3000')
    assert 'nothing was changed' not in typed('base_pct', '0')
    assert typed('base', '2500') == 'Set base = 2500' and typed('daily_loss_limit', '0') == 'Set daily_loss_limit = 0'
    assert (sizing.load().base_position_usd, sizing.load().base_position_pct) == (2500.0, 0.0)


@pytest.mark.parametrize('line', [
    'data query F --days -5', 'data download F --days 0', 'history ib --symbol F --prev_days 0',
    'backtest -s x.py --class X --conids 1 --days 0'])
def test_a_window_of_no_days_is_a_usage_error(line, capsys):
    with pytest.raises(SystemExit):
        cli.build_parser().parse_args(line.split())
    assert 'is not a number of days (1 or more)' in capsys.readouterr().err


def test_ideas_name_a_ticker_that_was_asked_for_and_is_not_listed(screen):
    import pandas as pd
    df = pd.DataFrame([{'ticker': 'BHP', 'price': 58.0, 'change_pct': 0.6, 'volume': 900000, 'score': 1.0,
                        'signal': 'WATCH', 'currency': 'AUD'}])
    df.attrs.update(looked_at={'names': 3, 'removed': {'volume below 500,000': 1}},
                    incomplete=[{'ticker': 'XXX', 'reason': 'not scored: IB knows no such ticker there'}])
    args = cli.build_parser().parse_args(['ideas', 'momentum', '--location', 'STK.AU.ASX', '--tickers', 'BHP', 'csl', 'XXX'])
    cli._handle_ideas(SimpleNamespace(scan_ideas=lambda **k: df), args)
    said = ' '.join(screen.getvalue().split())
    assert 'Not in the list: csl.' in said and '1 volume below 500,000' in said


# ── Ctrl+C ───────────────────────────────────────────────────────────────────

@pytest.mark.parametrize('line, says_check', [
    ('ideas momentum', False), ('orders', False), ('buy F --market --quantity 1', True), ('close F --yes', True),
    ('approve 3', True), ('protect F --stop 5', True), ('options buy F -e 2027-01-15 -s 5 -r C -q 1 --market', True)])
def test_ctrl_c_ends_the_command_and_not_the_session(tmp_path, monkeypatch, line, says_check):
    from test_repl_mode_prompt import _run_repl, _Sdk
    ran = []

    def dispatched(mmr, args, tokens):
        ran.append(tokens)
        if len(ran) == 1:
            raise KeyboardInterrupt
        return True
    monkeypatch.setattr(cli, '_dispatch_repl', dispatched)
    out = ' '.join(_run_repl(_Sdk('paper'), f'{line}\rstatus\r\x04', tmp_path, monkeypatch).split())
    assert ran[-1] == ['status'] and len(ran) == 2              # the next command runs, in the same session
    assert out.count('Interrupted.') == 1 and ('check `mmr orders`' in out) is says_check


def test_leaning_on_ctrl_c_does_not_end_it_either(monkeypatch):
    calls = []

    def print_(words, style):
        calls.append(words)
        if len(calls) < 3:
            raise KeyboardInterrupt
    monkeypatch.setattr(cli, '_print_words', print_)
    cli._say_interrupted(cli._CAP_READ)
    assert calls == ['Interrupted.'] * 3


def test_a_command_that_ends_a_shell_s_process_does_not_end_the_session(tmp_path, monkeypatch):
    from test_repl_mode_prompt import _run_repl, _Sdk
    ran = []

    def dispatched(mmr, args, tokens):
        ran.append(tokens)
        raise SystemExit(1)                                     # `news-search` with the news service down
    monkeypatch.setattr(cli, '_dispatch_repl', dispatched)
    _run_repl(_Sdk('paper'), 'news-search x\rstatus\r\x04', tmp_path, monkeypatch)
    assert ran == [['news-search', 'x'], ['status']]


@pytest.mark.parametrize('argv, says_check', [(['ideas'], False), (['--json', 'buy', 'F', '--market'], True), ([], False)])
def test_ctrl_c_on_a_typed_command_is_a_line_and_status_130(monkeypatch, capsys, argv, says_check):
    def interrupted():
        raise KeyboardInterrupt
    ended = []
    monkeypatch.setenv('COLUMNS', '80')                        # main() sets it for the process
    monkeypatch.setattr(front, 'hand_over_if_plain', interrupted)
    monkeypatch.setattr(front.os, '_exit', ended.append)
    monkeypatch.setattr(front.sys, 'argv', ['mmr', *argv])
    front.main()
    err = capsys.readouterr().err
    assert ended == [130] and 'Interrupted.' in err and 'Traceback' not in err
    assert ('check `mmr orders`' in err) is says_check


def test_a_proposal_that_cannot_be_rejected_says_what_it_is(sdk, screen):
    from trader.trading.proposal import TradeProposal
    number = sdk._proposal_store().add(TradeProposal(symbol='AMD', action='BUY', quantity=1.0))
    reject = lambda: cli._handle_reject(sdk, cli.build_parser().parse_args(['reject', str(number)]))      # noqa: E731
    reject(), reject()
    assert f'Reject failed: proposal #{number} is REJECTED, not PENDING or APPROVED' in ' '.join(screen.getvalue().split())


@pytest.mark.parametrize('line', ['buy "" --market --quantity 1', 'sell " " --market --quantity 1', 'snapshot ""',
                                  'propose "" BUY --market', 'options buy "" -e 2027-01-15 -s 5 -r C -q 1 --market'])
def test_an_empty_ticker_is_refused_where_it_is_typed(line, capsys):
    with pytest.raises(SystemExit):
        cli.build_parser().parse_args(shlex.split(line))
    assert 'the ticker is empty' in capsys.readouterr().err


# ── a paste ──────────────────────────────────────────────────────────────────

@pytest.mark.parametrize('text, commands', [
    ('orders\nreservations\n', ['orders', 'reservations']),
    ('orders   # what is open', ['orders']), ('# only a remark', []), ('close #1', ['close #1']), ('  ', []),
    ('bt-sweep -s a.py \\\n   --days 30\norders', ['bt-sweep -s a.py    --days 30', 'orders']),
    ('propose F BUY --reasoning "one # 1\ntwo"\norders', ['propose F BUY --reasoning "one # 1\ntwo"', 'orders']),
    ('buy F --market  # first\n# then\n\nsell F --market', ['buy F --market', 'sell F --market']),
    ("news 'x\\' # y", ["news 'x\\'"]), ('news "a\\" # b"', ['news "a\\" # b"'])])
def test_a_paste_is_one_command_per_line(text, commands):
    """`orders` and `reservations` pasted together were one command that did not parse, and
    `universe add X AAPL` took the words of the line after it for tickers."""
    assert cli.lines_typed(text) == commands


def _pasted(monkeypatch, tmp_path, lines, does=lambda tokens: None):
    from test_repl_mode_prompt import _run_repl, _Sdk
    ran = []

    def dispatched(mmr, args, tokens):
        ran.append(' '.join(tokens))
        does(tokens)
        return True
    monkeypatch.setattr(cli, '_exit_code', 0)
    monkeypatch.setattr(cli, '_dispatch_repl', dispatched)
    out = _run_repl(_Sdk('paper'), '\x1b[200~' + '\n'.join(lines) + '\x1b[201~\rstatus\r\x04', tmp_path, monkeypatch)
    return ran, ' '.join(out.split())


def test_pasted_lines_run_in_their_order(monkeypatch, tmp_path):
    ran, out = _pasted(monkeypatch, tmp_path, ['orders  # first', '', 'mmr portfolio', 'trades'])
    assert ran == ['orders', 'portfolio', 'trades', 'status']
    assert '[paper] mmr> trades' in out and 'NOT run' not in out


def _fails(tokens):
    if tokens == ['portfolio']:
        cli.print_status('no', success=False)


def _in_the_container(tokens):
    if tokens == ['portfolio']:
        cli._container_status = 1


def _stopped(tokens):
    if tokens == ['portfolio']:
        raise KeyboardInterrupt


def _breaks(tokens):
    if tokens == ['portfolio']:
        raise RuntimeError('broken')


@pytest.mark.parametrize('does', [_fails, _in_the_container, _stopped, _breaks])
def test_the_lines_after_one_that_failed_are_not_run(monkeypatch, tmp_path, does):
    ran, out = _pasted(monkeypatch, tmp_path, ['orders', 'portfolio', 'buy F --market --quantity 1', 'trades'], does)
    assert ran == ['orders', 'portfolio', 'status']                      # and the next one typed is
    assert '2 pasted line(s) after it NOT run, from: buy F --market --quantity 1' in out


@pytest.mark.parametrize('lines, ran_first', [(['orders', 'nonsense', 'trades'], ['orders']), (['orders', "news 'x", 'trades'], [])])
def test_a_line_that_does_not_parse_stops_a_paste(monkeypatch, tmp_path, lines, ran_first):
    ran, out = _pasted(monkeypatch, tmp_path, lines)
    assert ran == [*ran_first, 'status']
    assert 'NOT run' in out or 'none of the pasted lines was run' in out


def test_a_paste_stops_when_the_service_changes_account(monkeypatch, tmp_path):
    from test_repl_mode_prompt import _run_repl, _Sdk
    sdk, ran = _Sdk('paper'), []

    def dispatched(mmr, args, tokens):
        ran.append(' '.join(tokens))
        monkeypatch.setattr(cli.ReplMode, 'current', lambda self: 'live')
        return True
    monkeypatch.setattr(cli, '_dispatch_repl', dispatched)
    out = _run_repl(sdk, '\x1b[200~orders\nbuy F --market --quantity 1\x1b[201~\r\x04', tmp_path, monkeypatch)
    assert ran == ['orders'] and 'The service is on another account now: 1 pasted line(s)' in ' '.join(out.split())


def test_a_failure_does_not_mark_the_commands_after_it(monkeypatch, tmp_path):
    """`--json` in the REPL answered `success: false` for ever after one failed command."""
    seen = []
    _pasted(monkeypatch, tmp_path, ['orders'], lambda tokens: (seen.append(cli._exit_code), cli._set_exit_code(1)))
    assert seen == [0, 0] and cli._exit_code == 1                        # what the session ends with is unchanged


@pytest.mark.parametrize('sec_type, said', [('CASH', True), ('STK', False)])
def test_a_currency_trade_says_what_it_does_to_the_day_s_loss(screen, monkeypatch, sec_type, said):
    """Before it is sent, and in the reply to it: the refusals come later, on other orders."""
    monkeypatch.setattr(cli, '_order_status', lambda trade: ('Filled', []))
    monkeypatch.setattr(cli, 'held_order_notes', lambda *a: [])
    cli._print_trade_result(SuccessFail.success(obj=SimpleNamespace(
        order=SimpleNamespace(orderId=91, totalQuantity=20.0), contract=SimpleNamespace(secType=sec_type))), 'BUY', 'EUR')
    reply, _ = ' '.join(screen.getvalue().split()), (screen.seek(0), screen.truncate())
    from test_cli_sectype_wiring import _recording_sdk
    cli._handle_propose(_recording_sdk(), cli.build_parser().parse_args(
        ['propose', 'EUR', 'BUY', '--market', '--quantity', '20', '--sectype', sec_type]))
    for text in (reply, ' '.join(screen.getvalue().split())):
        assert ("into the account's daily figure" in text) is said, text


# ── without the REPL ─────────────────────────────────────────────────────────

def _piped(monkeypatch, text, does=lambda tokens: None):
    ran = []

    def dispatched(mmr, args, tokens):
        ran.append(' '.join(tokens))
        does(tokens)
        return tokens != ['exit']
    monkeypatch.setattr(cli, '_exit_code', 0)
    monkeypatch.setattr(cli, '_interactive', False)
    monkeypatch.setattr(cli, '_dispatch_repl', dispatched)
    monkeypatch.setattr(cli.sys, 'stdin', io.StringIO(text))
    cli.repl(SimpleNamespace(trading_mode=lambda: 'paper'))
    return ran, cli._exit_code


def test_commands_from_a_file_are_run_without_a_prompt(monkeypatch, capsys):
    ran, status = _piped(monkeypatch, '# first\norders\r\n\nresolve NVDA \\\n  --currency USD  # why\nmmr trades')
    assert ran == ['orders', 'resolve NVDA --currency USD', 'trades'] and status == 0
    out, err = capsys.readouterr()
    assert out == '' and err == 'connected to: paper\n'


@pytest.mark.parametrize('does, line', [(_fails, 'portfolio'), (_in_the_container, 'portfolio'), (_breaks, 'portfolio'),
                                        (lambda tokens: None, 'nonsense'), (lambda tokens: None, "news 'x")])
def test_a_line_that_fails_holds_back_no_exit_after_it_and_is_the_status(monkeypatch, screen, does, line):
    ran, status = _piped(monkeypatch, f'{line}\nclose F --yes\n', does)
    assert ran[-1] == 'close F --yes' and status == 1


def test_ctrl_c_stops_a_file_of_commands(monkeypatch, screen):
    with pytest.raises(KeyboardInterrupt):
        _piped(monkeypatch, 'portfolio\nbuy F --market --quantity 1\n', _stopped)
    assert _piped(monkeypatch, 'orders\nexit\ntrades\n')[0] == ['orders', 'exit']


@pytest.mark.parametrize('text, said', [(None, 'configuration_file is not found'), ('a: [1\nb: 2\n', "expected ',' or ']'")])
@pytest.mark.parametrize('as_json', [False, True])
def test_a_configuration_that_cannot_be_used_is_a_sentence(monkeypatch, capsys, tmp_path, text, said, as_json):
    from trader.container import Container
    path = tmp_path / 'trader.yaml'
    if text:
        path.write_text(text)
    monkeypatch.setenv('TRADER_CONFIG', str(path))
    monkeypatch.setattr(cli, 'MMR', lambda: Container())
    with pytest.raises(SystemExit) as ended:
        cli._sdk_or_exit(as_json)
    out, err = capsys.readouterr()
    assert ended.value.code == 1 and said in (json.loads(out)['message'] if as_json else err)


@pytest.mark.parametrize('typed, wide', [(None, '220'), ('100', '100')])
def test_output_that_goes_to_a_file_is_not_cut_at_80_columns(monkeypatch, typed, wide):
    monkeypatch.setattr(front, 'hand_over_if_plain', lambda: None)
    monkeypatch.setattr(cli, 'main', lambda: None)
    monkeypatch.setattr(front.sys, 'stdout', io.StringIO())
    monkeypatch.setenv('COLUMNS', typed or '')
    if typed is None:
        monkeypatch.delenv('COLUMNS')
    front.main()
    assert front.os.environ['COLUMNS'] == wide


# ── a strategy that does not load ────────────────────────────────────────────

def test_a_strategy_that_cannot_run_live_says_so_where_it_is_deployed(tmp_path, monkeypatch, screen):
    """KeltnerBreakout has only the backtester's `on_bar`. Its deployment was "unconfirmed: runtime did
    not acknowledge a loaded generation" and a reload said "Strategies reloaded": why stood in the
    service's log alone (paper, 2026-12-22)."""
    import yaml
    from test_runtime_load_retry import _runtime, _write
    from trader.messaging.strategy_service_api import StrategyServiceApi
    _write(tmp_path, tmp_path / 'never')
    runtime = _runtime(tmp_path)

    async def reconciled():
        return None
    runtime._reconcile = reconciled
    reply = asyncio.run(StrategyServiceApi(runtime).reload_strategies())
    assert reply.is_success() and reply.obj == []
    sdk = SimpleNamespace(reload_strategies=lambda **k: reply)
    said = lambda: (' '.join(screen.getvalue().split()), screen.seek(0), screen.truncate())[0]     # noqa: E731
    assert cli._ack_strategy_config(sdk, 'flaky', present=True) is False
    assert 'the strategy did not load and is not running: RuntimeError: transient: dependency not ready' in said()
    reload = cli.build_parser().parse_args(['strategies', 'reload'])
    cli._handle_strategies(sdk, reload)
    assert 'Warning: strategy flaky did NOT load and is not running: RuntimeError: transient' in said()
    # Another strategy's failure does not make a deployment unconfirmed, and a removed entry is forgotten.
    assert cli._ack_strategy_config(sdk, 'other', present=False) is True
    (tmp_path / 'strategy_runtime.yaml').write_text(yaml.safe_dump({'strategies': []}))
    reply = asyncio.run(StrategyServiceApi(runtime).reload_strategies())
    cli._handle_strategies(sdk, reload)
    assert 'did NOT load' not in said()


# ── tables on a narrow terminal ──────────────────────────────────────────────

@pytest.mark.parametrize('width', [70, 80, 100, 120, 200])
def test_a_table_gives_up_its_texts_before_its_figures(monkeypatch, width):
    """`mmr risk` on a terminal of 80 printed each limit without its value."""
    import pandas as pd
    out = io.StringIO()
    monkeypatch.setattr(cli, 'console', Console(file=out, width=width, no_color=True))
    monkeypatch.setattr(cli, '_json_mode', False)      # a test before this one may have left it on
    cli.print_df(pd.DataFrame([
        dict(limit='max_daily_loss', value=3000.0, count=15, description='Max daily loss before new openings are blocked (account)'),
        dict(limit='max_leverage', value=1.0, count=7, description='x' * 400)]), title='Risk Limits')
    lines = out.getvalue().splitlines()
    assert max(map(len, lines)) <= width
    row = next(line for line in lines if 'max_daily_loss' in line)
    assert '3,000.00' in row and ' 15 ' in row
    said = ' '.join(' '.join(line.split('│')[4].split()) for line in lines if line.startswith('│'))
    assert 'Max daily loss before new openings are blocked (account)' in said        # wraps, and is whole
    assert len(lines) < 14                                                            # 400 letters are cut


def test_a_table_that_fits_or_cannot_be_helped_is_left_as_it_was(monkeypatch):
    from rich.table import Table
    for columns, width in ((['a', 'b'], 80), ([f'column_{i}' for i in range(30)], 80)):
        table = Table()
        for name in columns:
            table.add_column(name, no_wrap=True)
        table.add_row(*['1'] * len(columns))
        cli._give_figures_their_width(table, width)
        assert all(column.no_wrap and column.width is None and column.min_width is None for column in table.columns)


# ── an instrument a strategy trades has to stay known ────────────────────────

@pytest.mark.parametrize('currency, primary, universe', [
    ('USD', 'NASDAQ', 'downloads'), ('USD', 'ARCA', 'downloads'), ('AUD', 'ASX', 'asx'), ('HKD', 'SEHK', 'strategies'), ('GBP', 'LSE', 'strategies')])
def test_a_stock_is_registered_where_its_refresh_job_can_serve_it(currency, primary, universe):
    """One ASX stock in `downloads` failed the nightly US refresh, every night."""
    row = SimpleNamespace(currency=currency, primaryExchange=primary, exchange='SMART')
    assert cli.universe_an_instrument_is_registered_in(row) == universe


def test_verify_fails_for_a_strategy_that_runs_without_bars():
    """The trader empties `portfolio` at its start. A strategy whose instrument stood there alone was
    RUNNING and blind after a restart, and `verify` passed (paper, 2026-12-22)."""
    from trader.strategy.strategy_runtime import StrategyRuntime
    runtime = StrategyRuntime.__new__(StrategyRuntime)
    held = Contract(conId=71294096, symbol='PLS', secType='STK', exchange='ASX', currency='AUD')
    strategy = SimpleNamespace(name='rsi')
    runtime.strategy_implementations = [strategy]
    runtime._say_declared_conid(strategy, 71294096, [], reconciling=True)
    runtime._say_declared_conid(SimpleNamespace(name='retired'), 5437, [], reconciling=True)
    assert runtime._unanswered_conids() == {'rsi': ['71294096']}
    said = cli.blind_strategies_words({'unanswered_conids': runtime._unanswered_conids()})
    assert said.startswith('rsi: conId 71294096 - no row in the local catalogue') and 'NO bars' in said
    runtime._say_declared_conid(strategy, 71294096, [held], reconciling=True)            # registered again
    assert runtime._unanswered_conids() == {}
    assert cli.blind_strategies_words({'unanswered_conids': {}}) is None is cli.blind_strategies_words({}) is cli.blind_strategies_words(None)


@pytest.mark.parametrize('blocking, said', [('none', False), (None, False), ('opens until its fills are known', True)])
def test_a_working_stop_is_not_an_intent_to_resolve_by_hand(screen, blocking, said):
    """`strategies intents` counted two healthy protective stops as blocking and said how to resolve them."""
    row = dict(intent_id='auto-1', kind='PROTECTIVE', status='WORKING', strategy='g6', conid=1, blocking=blocking)
    cli._handle_strategy_intents(SimpleNamespace(list_execution_intents=lambda *a, **k: [row]),
                                 SimpleNamespace(strategy=None, conid=None, all=False))
    assert ('resolve-intent' in screen.getvalue()) is said


@pytest.mark.parametrize('rows, said', [
    ([dict(strategy='g6', conid=193494541, quantity=137.0, protective_order_id=328), dict(strategy='other', conid=1, quantity=5.0)], 'stop (order 328) stays'),
    ([dict(strategy='g6', conid=193494541, quantity=137.0, protective_order_id=None)], 'it has NO protective stop'),
    ([dict(strategy='other', conid=1, quantity=5.0)], False), ([dict(strategy='g6', conid=2, quantity=0.0)], False), (None, False)])
def test_switching_a_strategy_off_says_what_it_still_holds(screen, rows, said):
    def holdings():
        if rows is None:
            raise ConnectionError('strategy_service is down')
        return rows
    sdk = SimpleNamespace(disable_strategy=lambda name: SuccessFail.success(), strategy_holdings=holdings)
    cli._handle_strategies(sdk, cli.build_parser().parse_args(['strategies', 'disable', 'g6']))
    out = ' '.join(screen.getvalue().split())
    assert 'Disabled: g6' in out and ('It still holds 137 of conId 193494541: ' in out) is bool(said) and 'conId 1:' not in out
    assert not said or said in out


def test_a_strategy_service_that_is_down_is_not_one_without_strategies(screen, monkeypatch):
    from test_sdk import _make_mmr_with_mock, _make_mock_rpc
    rpc = _make_mock_rpc()
    monkeypatch.setattr(cli, '_handle_strategies_from_config', lambda: None)
    for reply, said in ((SuccessFail.fail(error='no answer on 42005'), 'strategy_service unreachable (no answer on 42005)'),
                        (SuccessFail.success(obj=[]), 'strategy_service returned no strategies')):
        rpc.rpc.return_value.get_strategies.return_value = reply
        cli._handle_strategies_list(_make_mmr_with_mock(rpc))
        assert said in ' '.join(screen.getvalue().split())
        screen.seek(0), screen.truncate()


@pytest.mark.parametrize('raised, kept', [
    (RuntimeError('dependency not ready'), 'RuntimeError: dependency not ready'), (RuntimeError(), 'RuntimeError: the error carried no message'),
    (RuntimeError('RuntimeError: UnsupportedStrategyAPI: no on_prices'), 'RuntimeError: UnsupportedStrategyAPI: no on_prices')])
def test_a_failed_load_names_the_kind_of_its_error_once(raised, kept):
    from trader.strategy.strategy_runtime import StrategyRuntime
    runtime = StrategyRuntime.__new__(StrategyRuntime)
    runtime._note_load_failure('x', 'X', None, raised)
    assert runtime._load_failures['x']['error'] == kept


# ── session and filter ───────────────────────────────────────────────────────

@pytest.fixture
def own_config(tmp_path, monkeypatch):
    from trader import container
    monkeypatch.setattr(container, 'MMR_CONFIG_DIR', tmp_path)
    return tmp_path


def test_session_reset_installs_what_a_first_run_installs(own_config, screen):
    """It wrote the class's own values: a fixed base of 5,000 where 2% of the account was in force."""
    from trader.container import shipped_config
    parse = cli.build_parser().parse_args
    cli._handle_session(None, parse(['session', 'set', 'base_pct', '0.05']))
    cli._handle_session(None, parse(['session', 'set', 'risk', 'aggressive']))
    live = own_config / 'position_sizing.yaml'
    assert 'aggressive' in live.read_text()
    cli._handle_session(None, parse(['session', 'reset']))
    assert live.read_text() == shipped_config('position_sizing.yaml').read_text()
    assert 'base 2.0% of net liquidation, risk moderate' in ' '.join(screen.getvalue().split())


def test_a_filter_takes_no_empty_name_and_shows_one_that_is_there(own_config, screen, capsys):
    """`filter allow ""` was "(none)" on the screen and refused every opening from then on."""
    from trader.trading.trading_filter import TradingFilter
    for action in ('allow', 'deny'):
        with pytest.raises(SystemExit):
            cli.build_parser().parse_args(['filter', action, ''])
        assert 'the ticker is empty' in capsys.readouterr().err
    TradingFilter(allowlist=['']).save()
    cli._handle_filter(MMR.__new__(MMR), cli.build_parser().parse_args(['filter']))
    assert '"" (an empty name)' in screen.getvalue()


@pytest.mark.parametrize('names, status, said', [
    (['TSLA'], 0, 'Removed from filters: TSLA'), (['tsla', 'NOPE'], 0, 'Removed from filters: TSLA (on neither list: NOPE)'),
    (['NOPE', 'NIX'], 1, 'NOPE, NIX: on neither list; nothing was changed')])
def test_a_name_on_neither_list_is_not_removed(own_config, screen, monkeypatch, names, status, said):
    from trader.trading.trading_filter import TradingFilter
    monkeypatch.setattr(cli, '_exit_code', 0)
    TradingFilter(denylist=['TSLA', 'F']).save()
    cli._handle_filter(MMR.__new__(MMR), cli.build_parser().parse_args(['filter', 'remove', *names]))
    assert said in ' '.join(screen.getvalue().split()) and cli._exit_code == status
    assert TradingFilter.load().denylist == (['F'] if status == 0 else ['TSLA', 'F'])


# ── sweeps ───────────────────────────────────────────────────────────────────

def test_a_sweep_s_leaderboard_says_how_the_runs_were_made_once(tmp_path, monkeypatch, screen):
    """`_commission`, `_execution_mode`, ... stood in every row: eight lines a run."""
    from test_cli_backtests_text import _Container, _record
    from trader import container
    from trader.data.backtest_store import BacktestStore, SweepRecord
    path = str(tmp_path / 'bt.duckdb')
    store = BacktestStore(path)
    number = store.create_sweep(SweepRecord(name='orb', manifest_yaml='', config_hash='x', n_runs_planned=2, concurrency=1))
    for minutes in (30, 45):
        run = _record('Orb')
        run.params, run.sweep_id = {'RANGE_MINUTES': minutes, '_execution_mode': 'live', '_commission': '0.005/share'}, number
        store.add(run)
    monkeypatch.setattr(container.Container, 'instance', classmethod(lambda cls: _Container(path)))
    monkeypatch.setattr(cli, '_format_conids_with_symbols', lambda conids: 'GOOGL')
    cli._handle_sweep_show(cli.build_parser().parse_args(['sweep', 'show', str(number)]))
    said = screen.getvalue()
    assert 'RANGE_MINUTES=30' in said and 'RANGE_MINUTES=45' in said
    assert said.count('live') == 1 and 'every run: commission=0.005/share, execution_mode=live' in ' '.join(said.split())


@pytest.mark.parametrize('error, why', [
    ('{"success": false, "message": "strategy module not found: strategies/nope.py"}\n', 'strategy module not found: strategies/nope.py'),
    ('Traceback (most recent call last):\n  File "x.py"\nValueError: bad\n', 'ValueError: bad'), ('', 'error'), (None, 'error')])
def test_a_failed_job_of_a_sweep_says_why_in_a_line(error, why):
    assert cli._why_a_job_failed({'status': 'error', 'error': error}) == why


@pytest.mark.parametrize('path, status', [('strategies/global.py', 0), ('strategies/nope.py', 1)])
def test_a_dry_run_names_a_strategy_file_that_is_not_there(tmp_path, monkeypatch, screen, path, status):
    import yaml
    from test_cli_backtests_text import _Container
    from trader import container
    monkeypatch.setattr(container.Container, 'instance', classmethod(lambda cls: _Container(str(tmp_path / 'x.duckdb'))))
    monkeypatch.setattr(cli, '_exit_code', 0)
    manifest = tmp_path / 'nightly.yaml'
    manifest.write_text(yaml.safe_dump({'sweeps': [{'name': 's', 'strategy': path, 'class': 'X', 'conids': [1],
                                                    'param_grid': {'A': [1, 2]}, 'days': 5, 'bar_size': '1 min'}]}))
    cli._handle_sweep_run(cli.build_parser().parse_args(['sweep', 'run', str(manifest), '--dry-run']))
    said = ' '.join(screen.getvalue().split())
    assert 'total jobs: 2' in said and ('strategy module not found: strategies/nope.py' in said) is bool(status)
    assert cli._exit_code == status

    # The same under --json: a script reads the status.
    monkeypatch.setattr(cli, '_exit_code', 0)
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._handle_sweep_run(cli.build_parser().parse_args(['sweep', 'run', str(manifest), '--dry-run']))
    assert cli._exit_code == status


# ── currency pairs ───────────────────────────────────────────────────────────

@pytest.mark.parametrize('line, says', [
    (['forex', 'quote', 'gbp', 'eur', '--source', 'ib'], 'ask for EURGBP'),
    (['forex', 'snapshot', 'GBPEUR', '--source', 'ib'], 'ask for EURGBP'),
    (['forex', 'quote', 'GBP', 'EUR', '--source', 'massive'], None)])
def test_a_pair_that_ib_lists_the_other_way_round_is_named(screen, line, says):
    def refused(*_args, **_kwargs):
        raise ValueError('Could not resolve symbol: GBPEUR')
    cli._handle_forex(SimpleNamespace(forex_quote=refused, forex_snapshot=refused), cli.build_parser().parse_args(line))
    said = ' '.join(screen.getvalue().split())
    assert 'Could not resolve symbol: GBPEUR' in said
    assert says in said if says else 'one way round' not in said


# ── what cannot be meant is refused where it is typed ────────────────────────

@pytest.mark.parametrize('line, says', [
    ('proposals --limit -1', '-1 is not a number of rows (1 or more)'), ('movers --num 0', '0 is not a number of rows'),
    ('news AAPL --limit 0', '0 is not a number of rows'), ('depth NVDA --rows -4', '-4 is not a number of rows'),
    ('ideas momentum --num many', 'many is not a number of rows'), ('data query GOOGL --days few', 'few is not a number of days'),
    ('forex convert USD CAD nan', 'nan is not an amount'), ('forex convert USD CAD lots', 'lots is not an amount'),
    ('data query ""', 'the ticker is empty')])
def test_a_count_or_an_amount_that_is_none_is_refused_in_words(capsys, line, says):
    import shlex
    with pytest.raises(SystemExit):
        cli.build_parser().parse_args(shlex.split(line))
    assert says in capsys.readouterr().err


@pytest.mark.parametrize('line', ['proposals --limit 5', 'movers -n 3', 'forex convert USD CAD -5', 'backtests --limit 0',
                                  'backtests --limit -1', 'sweep list --limit 0', 'data query 4391 --tail 3'])
def test_what_can_be_meant_is_taken(line):
    cli.build_parser().parse_args(line.split())   # 0 and -1 mean "all" for the lists that say so


def test_a_symbol_that_resolves_to_nothing_is_a_failure_without_json_too(monkeypatch, screen):
    monkeypatch.setattr(cli, '_exit_code', 0)
    args = cli.build_parser().parse_args(['resolve', 'NOSUCHX'])
    cli._dispatch(SimpleNamespace(resolve=lambda *a, **k: [], check_ib_upstream=lambda *a, **k: None), args)
    assert 'Could not resolve: NOSUCHX' in screen.getvalue() and cli._exit_code == 1


# ── a proposal that states a thing twice ─────────────────────────────────────

@pytest.mark.parametrize('said, notes', [
    ('--market --quantity 5', []), ('--limit 4 --quantity 5 --bracket 12 3', []),
    ('--market --limit 4 --quantity 5', ['this is a LIMIT order']),
    ('--quantity 5 --amount 500', ['the quantity is used, the amount is not']),
    ('--quantity 5 --trailing-stop-pct 2 --stop-loss 9', ['--trailing-stop-pct and --stop-loss are stated together: only --trailing-stop-pct is used']),
    ('--quantity 5 --market --limit 9 --bracket 12 8 --stop-loss 7', ['LIMIT', 'only --bracket is used'])])
def test_a_proposal_says_which_of_two_statements_it_was_made_with(said, notes):
    args = cli.build_parser().parse_args(['propose', 'F', 'BUY', *said.split()])
    found = cli._stated_and_not_used(args)
    assert len(found) == len(notes) and all(note in line for note, line in zip(notes, found))


@pytest.mark.parametrize('stated, width', [(None, '220'), ('', '220'), ('0', '220'), ('100', '100')])
def test_a_file_or_a_pipe_is_wide_unless_a_width_is_stated(monkeypatch, stated, width):
    from trader import cli_front
    monkeypatch.setattr(cli_front.sys, 'stdout', io.StringIO())
    monkeypatch.setattr(cli_front, 'hand_over_if_plain', lambda: None)
    monkeypatch.setattr(cli, 'main', lambda: cli_front.os.environ['COLUMNS'])
    monkeypatch.delenv('COLUMNS', raising=False)
    if stated is not None:
        monkeypatch.setenv('COLUMNS', stated)
    assert cli_front.main() == width


# ── shares quoted in hundredths of their currency ────────────────────────────
# Paper, 2026-12-23: VOD in London quoted, sent and filled at 126.45 (pence), held at 1.2644 (GBP).

def _in_london(magnifier=100, mark=1.2644, currency='GBP', sec_type='STK'):
    import pandas as pd
    listing = SimpleNamespace(symbol='VOD', currency=currency, secType=sec_type, priceMagnifier=magnifier)
    sent = []
    mmr = SimpleNamespace(last_resolved=listing, asked=[], sent=sent, _fx_rates=lambda: {'CAD': 1.0, 'USD': 1.4}, opening_rate=lambda _currency: {'rate': None},
                          portfolio=lambda: pd.DataFrame([{'symbol': 'VOD', 'conId': 7001, 'position': 3.0,
                                                           'mktPrice': mark, 'currency': currency, 'secType': sec_type}]))
    mmr._resolve_contract = lambda con_id: mmr.asked.append(con_id)
    mmr.place_protective_order = lambda **order: sent.append(order) or SuccessFail.success(obj=None)
    return mmr


def _protect(mmr, *words):
    cli._handle_protect(mmr, cli.build_parser().parse_args(['protect', 'VOD', *words]))


def test_a_stop_in_pence_is_judged_against_the_price_in_pence(screen):
    """`--stop 115` was refused as above 1.2644, and `--stop 1.15`, which cannot trigger, was protection."""
    mmr = _in_london()
    _protect(mmr, '--stop', '115')
    assert [order['aux_price'] for order in mmr.sent] == [115.0] and 'away from the market' not in screen.getvalue()
    _protect(mmr, '--stop', '130')
    assert len(mmr.sent) == 1 and 'at or above the market (126.44)' in ' '.join(screen.getvalue().split())
    _protect(mmr, '--stop', '1.15')          # placed as before, and said to be no protection
    assert len(mmr.sent) == 2 and '99% away from the market (126.44)' in ' '.join(screen.getvalue().split())


@pytest.mark.parametrize('currency, sec_type, words', [('USD', 'STK', ()), ('GBP', 'CASH', ()), ('GBP', 'STK', ('--force',))])
def test_no_other_holding_waits_for_a_question_about_its_unit(screen, currency, sec_type, words):
    mmr = _in_london(magnifier=1, mark=126.44, currency=currency, sec_type=sec_type)
    _protect(mmr, '--stop', '115', *words)
    assert mmr.asked == [] and len(mmr.sent) == 1


def test_a_unit_that_cannot_be_read_leaves_the_judgement_as_it_was(screen):
    mmr = _in_london()
    def broken(_con_id):
        raise ValueError('Could not resolve symbol: 7001')
    mmr._resolve_contract = broken
    _protect(mmr, '--stop', '1.15')
    assert len(mmr.sent) == 1


@pytest.mark.parametrize('stated, magnifier', [(100, 100), (1, 1), (0, 1), (None, 1), ('100', 100), ('x', 1), (float('nan'), 1),
                                               (float('inf'), 1), (-100, 1)])
def test_a_price_magnifier_is_read_as_a_number_or_as_one(stated, magnifier):
    from trader.sdk import price_magnifier
    assert price_magnifier(SimpleNamespace(priceMagnifier=stated, secType='STK', currency='GBP')) == magnifier
    assert price_magnifier(SimpleNamespace(priceMagnifier=stated, secType='STK', currency='USD')) == 1
    assert price_magnifier(None) == 1


@pytest.mark.parametrize('typed, magnifier, said', [('vod', 100, True), ('F', 100, False), ('VOD', 1, False)])
def test_an_order_in_pence_says_what_its_unit_does(screen, typed, magnifier, said):
    mmr = _in_london(magnifier=magnifier)
    cli._print_direct_order(mmr, SuccessFail.success(obj=None), 'BUY', typed)
    assert ('IB quotes and trades VOD in 1/100 of a GBP' in ' '.join(screen.getvalue().split())) is said


@pytest.mark.parametrize('said, notes', [
    ('--limit 3540 --quantity 100 --bracket 3640 3480', []), ('--market --quantity 300', []), ('--limit 3540.5 --quantity 100', []),
    ('--limit 3540 --quantity 50', ['7203 trades in lots of 100: IB refuses 50']), ('--market --quantity 150.5', ['7203 trades in lots of 100: IB refuses 150.5']),
    ('--limit 3540 --amount 2500', ['7203 trades in lots of 100, and an amount is turned into shares whatever the lot is: state a --quantity']),
    ('--limit 3333.33 --quantity 100 --bracket 3500 3200.05', ['the smallest price step of 7203 is 0.1: IB refuses 3333.33, 3200.05']),
    ('--limit 3540 --quantity 100 --stop-loss 3480.07', ['the smallest price step of 7203 is 0.1: IB refuses 3480.07']),
    ('--limit 3540 --quantity 100 --bracket 3640 3480 --stop-loss 3480.07', []), ('--market --quantity 100 --trailing-stop-pct 2 --stop-loss 3480.07', []),        # not in the proposal
    ('--limit 1.234 --quantity 50 --expiration 2027-01-15 --strike 3500 --right C', [])])                                                                             # an option has steps of its own
def test_a_proposal_says_what_ib_will_refuse_for_its_lot_or_its_step(said, notes):
    """Fifty shares in Tokyo and a limit between two steps were proposed without a word, and refused at the approval (388 and 110, paper, 2026-12-24)."""
    args = cli.build_parser().parse_args(['propose', '7203', 'BUY', *said.split()])
    toyota = SimpleNamespace(symbol='7203', currency='JPY', secType='STK', priceMagnifier=1, minSize=100.0, sizeIncrement=100.0, minTick=0.1)
    spec = cli._proposed_execution(args, 'LIMIT' if args.limit is not None else 'MARKET')
    assert cli._refused_by_its_lot_or_step(SimpleNamespace(last_resolved=toyota), args, spec) == notes
    for listing in (None, SimpleNamespace(symbol='7203'), SimpleNamespace(symbol='7203', sizeIncrement=1.0, minTick=0.0), SimpleNamespace(symbol='7203', sizeIncrement=float('nan'), minTick=None),
                    SimpleNamespace(symbol='OTHER', sizeIncrement=100.0, minTick=0.1)):
        assert cli._refused_by_its_lot_or_step(SimpleNamespace(last_resolved=listing), args, spec) == []


def test_a_price_in_pence_is_not_judged_by_a_step_in_pounds():
    args = cli.build_parser().parse_args(['propose', 'VOD', 'BUY', '--limit', '90.123', '--quantity', '1'])
    listing = SimpleNamespace(symbol='VOD', currency='GBP', secType='STK', priceMagnifier=100, sizeIncrement=1.0, minTick=0.01)
    assert cli._refused_by_its_lot_or_step(SimpleNamespace(last_resolved=listing), args, cli._proposed_execution(args, 'LIMIT')) == []


@pytest.mark.parametrize('currency, how', [('GBP', 'mmr buy GBPUSD'), ('CHF', 'mmr sell USDCHF'), ('JPY', 'mmr sell USDJPY'), ('HKD', 'mmr sell USDHKD')])
def test_the_advice_for_a_missing_rate_can_be_followed(monkeypatch, capsys, currency, how):
    """`buy JPY --sectype CASH` could not be resolved: IDEALPRO lists the yen behind the dollar. And the notes are in the document as well: it is what an LLM reads."""
    mmr, error = _in_london(magnifier=1, currency=currency), 'risk gate rejected: no price available to value the position'
    assert f'`{how} --sectype CASH --market --quantity 30`' in str(cli._no_rate_note(mmr, error))
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._print_direct_order(mmr, SuccessFail.fail(error=error), 'BUY', 'VOD')
    document = json.loads(capsys.readouterr().out)
    assert document['success'] is False and [how in note for note in document['notes']] == [True]
    cli._print_direct_order(mmr, SuccessFail.success(obj=None), 'BUY', 'VOD')
    assert 'notes' not in json.loads(capsys.readouterr().out)


def test_a_missing_dollar_is_advised_without_a_pair():
    mmr = _in_london(magnifier=1, currency='USD')
    mmr._fx_rates = lambda: {'CAD': 1.0}
    said = str(cli._no_rate_note(mmr, 'risk gate rejected: no price available to value the position'))
    assert 'buy a little USD first' in said and '`' not in said


@pytest.mark.parametrize('success, words', [(False, 'PARTIAL: reduction SUBMITTED; opening REJECTED: no price available to value the position'), (True, 'no price available to value the position')])
def test_the_receipt_of_an_exit_does_not_wait_for_the_advice(monkeypatch, capsys, success, words):
    """Five sold beside three held, in a currency without a rate: the exit was SENT, and its receipt waited for the rates, 30 seconds at most (the critic, 2026-12-24)."""
    mmr = _in_london(magnifier=1, currency='GBP')
    mmr._fx_rates = lambda: pytest.fail('the rates were asked for before the receipt') if not capsys.readouterr().out else {}
    reply = SuccessFail.success(obj=None) if success else SuccessFail.fail(error=words)
    reply.error = words
    if success:
        reply.execution_outcome = {'reduction': {'status': 'SUBMITTED', 'quantity': 3.0, 'order_ids': [1]}, 'opening': {'status': 'REJECTED', 'quantity': 2.0, 'error': words}}
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._print_direct_order(mmr, reply, 'SELL', 'VOD')
    assert json.loads(capsys.readouterr().out)
    monkeypatch.setattr(cli, '_json_mode', False)
    cli._print_direct_order(mmr, reply, 'SELL', 'VOD')


@pytest.mark.parametrize('error, currency, said', [
    ('risk gate rejected: no price available to value the position — refusing', 'GBP', True),
    ('risk gate rejected: no price available to value the position — refusing', 'USD', False),
    ('risk gate rejected: daily loss limit exceeded', 'GBP', False), (None, 'GBP', False)])
def test_a_missing_exchange_rate_is_named(screen, error, currency, said):
    mmr = _in_london(magnifier=1, currency=currency)
    cli._print_direct_order(mmr, SuccessFail.fail(error=error or 'x'), 'BUY', 'VOD')
    assert ('the account holds no GBP' in ' '.join(screen.getvalue().split())) is said
    mmr._fx_rates = lambda: 1 / 0                      # a note: it never fails the command
    assert cli._no_rate_note(mmr, error) is None


# ── trades ───────────────────────────────────────────────────────────────────

@pytest.mark.parametrize('order_ref, who', [
    ('global|mmr:direct:9c68a49c3f9547b6a703a5aa31abf963', 'global direct'), ('proposal|mmr:proposal:39', 'proposal 39'),
    ('|mmr:protective:3b8803bbfb80476cbd8e96f60171615b', 'protective'), ('orb_gld|mmr:auto-223fe06b0a5c4435', 'orb_gld'),
    ('global|mmr:simple:7622def9b3344291b15893560d656905', 'global'), ('orb_gld', 'orb_gld'), ('', '-'), (None, '-')])
def test_who_placed_an_order_is_said_without_the_hash(order_ref, who):
    assert cli._placed_by(order_ref) == who


def test_the_trades_are_one_line_an_order_with_the_trigger_of_a_stop(screen):
    import pandas as pd
    def row(number, kind, **fields):
        return {'conId': 7001, 'symbol': 'SAP', 'orderId': number, 'clientId': 5, 'permId': 449544190 + number,
                'orderRef': 'global|mmr:direct:9c68a49c3f9547b6a703a5aa31abf963', 'action': 'SELL', 'status': 'Submitted',
                'filled': 0.0, 'orderType': kind, 'lmtPrice': None, 'totalQuantity': 3.0, 'auxPrice': None, 'avgFillPrice': 0.0, **fields}
    frame = pd.DataFrame([row(1, 'MKT', lmtPrice=126.55, filled=3.0, avgFillPrice=126.45), row(2, 'STP', auxPrice=115.0, lmtPrice=0.0),
                          row(3, 'LMT', lmtPrice=0.00012), row(4, 'STP LMT', lmtPrice=114.0, auxPrice=115.0), row(5, 'TRAIL', trailingPercent=3.0),
                          row(6, 'TRAIL', auxPrice=1.5)])
    shown = cli._trades_on_the_screen(frame)
    assert list(shown['order']) == ['SELL 3 MKT', 'SELL 3 STP stop 115', 'SELL 3 LMT limit 0.00012',
                                    'SELL 3 STP LMT limit 114 stop 115', 'SELL 3 TRAIL 3%', 'SELL 3 TRAIL trail 1.5']
    assert list(shown['status']) == ['Submitted 3 at 126.45'] + ['Submitted'] * 5
    cli._dispatch(SimpleNamespace(trades=lambda with_prices: frame, check_ib_upstream=lambda: None), cli.build_parser().parse_args(['trades']))
    lines = [line for line in screen.getvalue().splitlines() if 'SAP' in line]
    assert len(lines) == 6 and '9c68a49c' not in screen.getvalue()


# ── a terminal of 80 columns ─────────────────────────────────────────────────

@pytest.mark.parametrize('width, table', [(80, False), (250, True)])
def test_a_table_without_room_prints_its_rows_with_nothing_cut(screen, monkeypatch, width, table):
    """`mmr positions` at 80 read "831...." and `mmr snapshot-batch` a price of "13..."."""
    import pandas as pd
    monkeypatch.setattr(cli, 'console', Console(file=screen, width=width, no_color=True))
    rows = [{'#': at, 'account': f'DUM00000{at}', 'conId': 700000000 + at, 'symbol': f'NAME{at}', 'secType': 'STK',
             'position': 40.0 + at, 'avgCost': 12.34, 'currency': 'USD', 'total': 493.6 + at, 'volume': 4940000 + at} for at in (1, 2)]
    cli.print_df(pd.DataFrame(rows), title='Positions')
    said = screen.getvalue()
    assert ('┃' in said) is table and '…' not in said and 'Positions' in said
    assert all(len(line) <= width for line in said.splitlines())
    for figure in ('700000001', '700000002', 'NAME2', '42.00', '12.34', '495.60', '4,940,002', 'DUM000002'):
        assert figure in said, figure


def test_the_intents_of_the_executor_can_be_read(screen, monkeypatch):
    monkeypatch.setattr(cli, 'console', Console(file=screen, width=100, no_color=True))
    row = {'intent_id': 'auto-d05a66acb2c0488d940e7357a9d2ddcf', 'kind': 'CLOSE', 'status': 'FILLED', 'strategy': 'orb', 'conid': 7001,
           'created': '2026-12-23T04:06:00.746328+00:00', 'order_ids': [239, 240], 'proposal_id': 13, 'quantity': 137.0,
           'cumulative_filled': 37.0, 'reason': 'time exit: max_hold_bars=2', 'error': None, 'blocking': 'none'}
    waiting = {**row, 'intent_id': 'auto-0000000000000000000000000000ffff', 'status': 'UNKNOWN', 'order_ids': [], 'proposal_id': None,
               'cumulative_filled': None, 'reason': None, 'blocking': 'opens'}
    cli._handle_strategy_intents(SimpleNamespace(list_execution_intents=lambda *_a, **_k: [row, waiting]),
                                 SimpleNamespace(strategy=None, conid=None, all=True))
    said = ' '.join(screen.getvalue().split())
    for words in ('auto-d05a66acb2c0488d940e7357a9d2ddcf CLOSE FILLED', 'orb, conId 7001: 37 of 137 filled, order 239, 240, proposal 13',
                  '2026-12-23 04:06:00 UTC', 'time exit: max_hold_bars=2', '0 of 137 filled, no order', 'blocks: opens', 'resolve-intent'):
        assert words in said, words


def test_the_frame_the_executor_reads_has_no_price_unless_it_is_asked_for(monkeypatch):
    """A price in it becomes the cost of a holding (`_row_price`): only `mmr trades` asks."""
    from ib_async import MarketOrder, OrderStatus, Stock, Trade
    trade = Trade(contract=Stock(symbol='F'), order=MarketOrder('BUY', 3, orderId=7, tif='DAY'),
                  orderStatus=OrderStatus(orderId=7, status='Filled', filled=3, avgFillPrice=12.5))
    sdk = MMR.__new__(MMR)
    monkeypatch.setattr(sdk, '_latest_trades', lambda: [trade], raising=False)
    assert not {'auxPrice', 'avgFillPrice'} & set(sdk.trades().columns)
    assert list(sdk.trades(with_prices=True)['avgFillPrice']) == [12.5]


def test_the_cli_run_as_a_module_is_wide_in_a_pipe_too():
    """The skill's helper runs `python -m trader.mmr_cli`: an agent read a total of "831....".
    The width is stated before the hand-over and before the console is made."""
    import ast
    module = ast.parse(open(cli.__file__).read())
    block = next(node for node in module.body if isinstance(node, ast.If))
    asked = [node.value.func.id for node in block.body if isinstance(node, ast.Expr) and isinstance(node.value, ast.Call)]
    made = next(node.lineno for node in module.body if isinstance(node, ast.Assign) and getattr(node.targets[0], 'id', '') == 'console')
    assert asked == ['_wide_unless_stated', '_hand_over_if_plain'] and block.lineno < made


def test_the_agent_s_conversion_leaves_the_source_to_the_command_line(monkeypatch):
    """It named Massive, whose forex is not in every plan, and was refused."""
    import asyncio
    from agent_surface_harness import load_helpers
    module, _ = load_helpers()
    sent = []

    async def run_cli(*argv, **_):
        sent.append(argv)
        return ''
    monkeypatch.setattr(module, '_run_cli', run_cli)
    asyncio.run(module.MMRHelpers.forex_convert('USD', 'CAD', 10.0))
    asyncio.run(module.MMRHelpers.forex_convert('USD', 'CAD', 10.0, source='massive'))
    assert sent == [('forex', 'convert', 'USD', 'CAD', '10.0'), ('forex', 'convert', 'USD', 'CAD', '10.0', '--source', 'massive')]


# ── strategy_runtime.yaml keeps its comments ─────────────────────────────────

_FILE = '''# mine
env: X=1
strategies:
  - name: global            # the no-op
    module: strategies/global.py
    bar_size: '1 min'

  # ---- why orb is here ----
  - name: orb
    description: >-
      two lines
      of text
    conids: [51529211]      # GLD
    params:
      RANGE_MINUTES: 45

  # the end
'''


def _change(text, how):
    import yaml
    config = yaml.safe_load(text)
    how(config['strategies'])
    return cli._strategy_file_with_its_comments(text, config), config


def test_a_deployment_keeps_the_comments_and_undeploying_it_gives_the_file_back():
    import yaml
    entry = {'name': 'new', 'module': 'strategies/x.py', 'class_name': 'X', 'conids': [1, 2], 'bar_size': '1 min', 'params': {'A': 1.5}}
    deployed, config = _change(_FILE, lambda entries: entries.append(entry))
    assert yaml.safe_load(deployed) == config
    assert all(line in deployed for line in _FILE.splitlines(keepends=True))
    assert deployed.index('RANGE_MINUTES: 45') < deployed.index('name: new') < deployed.index('# the end')
    undeployed, _ = _change(deployed, lambda entries: entries.pop())
    assert undeployed == _FILE


def test_a_changed_entry_is_rewritten_and_the_others_are_not_touched():
    import yaml
    text, config = _change(_FILE, lambda entries: entries[1].update(auto_execute=True))
    assert yaml.safe_load(text) == config
    assert '# the no-op' in text and '# ---- why orb is here ----' in text and '# the end' in text and '# GLD' not in text
    first, _ = _change(_FILE, lambda entries: entries.pop(0))
    assert '# the no-op' not in first and '# ---- why orb is here ----' in first and '# GLD' in first


@pytest.mark.parametrize('text, how', [
    ('strategies: [{name: a}]\n', lambda entries: entries.append({'name': 'b'})),                # not a block list
    ('strategies: []\n', lambda entries: entries.append({'name': 'b'})),
    (_FILE, lambda entries: entries.reverse()),                                                  # an order it cannot keep
    (_FILE, lambda entries: entries.clear()),
    ('strategies:\n- name: a\n  text: |\n    x\n    # not a comment\n', lambda entries: entries.append({'name': 'b'}))])
def test_what_cannot_be_kept_is_left_to_the_whole_rewrite(tmp_path, text, how):
    import yaml
    said, config = _change(text, how)
    assert said is None or yaml.safe_load(said) == config
    path = tmp_path / 'strategy_runtime.yaml'
    path.write_text(text)
    cli._write_strategy_config(path, config)
    assert yaml.safe_load(path.read_text()) == config


def test_the_shipped_file_and_a_real_write_keep_every_comment(tmp_path):
    import pathlib
    import yaml
    shipped = (pathlib.Path(cli.__file__).parent.parent / 'config_defaults' / 'strategy_runtime.yaml').read_text()
    path = tmp_path / 'strategy_runtime.yaml'
    path.write_text(shipped)
    config = yaml.safe_load(shipped)
    config['strategies'].append({'name': 'new', 'module': 'strategies/x.py', 'class_name': 'X', 'conids': [1]})
    cli._write_strategy_config(path, config)
    comments = [line for line in shipped.splitlines() if line.lstrip().startswith('#')]
    assert comments and all(line in path.read_text().splitlines() for line in comments)
    assert yaml.safe_load(path.read_text()) == config


def test_the_confidence_table_says_once_how_the_runs_were_made(tmp_path, monkeypatch, screen):
    from test_cli_backtests_text import _Container, _record
    from trader import container
    from trader.data.backtest_store import BacktestStore
    path = str(tmp_path / 'bt.duckdb')
    store = BacktestStore(path)
    for minutes in (30, 45):
        run = _record('Orb')
        run.params = {'RANGE_MINUTES': minutes, '_execution_mode': 'live', '_commission': '0.005/share'}
        store.add(run)
    monkeypatch.setattr(container.Container, 'instance', classmethod(lambda cls: _Container(path)))
    monkeypatch.setattr(cli, '_exit_code', 0)
    cli._handle_backtests(cli.build_parser().parse_args(['backtests', 'confidence', '1', '2', '99']))
    said = ' '.join(screen.getvalue().split())
    assert 'RANGE_MINUTES=30' in said and 'RANGE_MINUTES=45' in said and 'not found' in said and cli._exit_code == 1
    assert said.count('0.005/share') == 1 and 'every run: commission=0.005/share, execution_mode=live' in said


# ── an order that goes through zero ──────────────────────────────────────────

def _through_zero(opening='SUBMITTED'):
    from ib_async import LimitOrder, OrderStatus, Stock, Trade
    result = SuccessFail.success(obj=Trade(contract=Stock(symbol='F'), order=LimitOrder('SELL', 2, 12.4, orderId=646, tif='DAY'),
                                           orderStatus=OrderStatus(orderId=646, status='Filled')))
    result.execution_outcome = {'reduction': {'status': 'SUBMITTED', 'quantity': 2.0, 'order_ids': [646]},
                                'opening': {'status': opening, 'quantity': 3.0, 'order_ids': [648]}}
    return result


def test_an_order_through_zero_names_both_of_its_orders(screen):
    """2 held, `sell F --quantity 5`: "quantity 2", and nothing of the short of 3 (paper, 2026-12-23)."""
    cli._print_trade_result(_through_zero(), 'SELL', 'F')
    said = ' '.join(screen.getvalue().split())
    assert '646, 648' in said and '2 closed what was held (order 646) and 3 opened a short position (order 648)' in said
    assert '│ quantity │ 5' in said
    assert 'opened a long position' in cli._crossed_zero(_through_zero(), 'BUY')['note']


def test_a_program_is_told_the_whole_quantity_and_both_orders(monkeypatch, capsys):
    import json
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._print_trade_result(_through_zero(), 'SELL', 'F')
    data = json.loads(capsys.readouterr().out)
    assert (data['success'], data['quantity'], data['reduction_order_ids'], data['opening_order_ids']) == (True, 5.0, [646], [648])
    assert 'opened a short position' in data['notes'][0]


@pytest.mark.parametrize('outcome', [None, {}, {'reduction': {}}, 'x', {'reduction': {'quantity': 'x'}, 'opening': {'status': 'SUBMITTED'}}])
def test_an_outcome_that_cannot_be_read_never_fails_the_report_of_an_order(outcome):
    result = _through_zero()
    result.execution_outcome = outcome
    assert cli._crossed_zero(result, 'SELL') is None and cli._crossed_zero(_through_zero('REJECTED'), 'SELL') is None


@pytest.mark.parametrize('words, entry, note', [
    (['--auto-execute', '--trade-amount', '300'], {'auto_execute': True, 'trade_amount': 300.0}, False),
    (['--trade-amount', '300'], {'trade_amount': 300.0}, True), (['--auto-execute'], {'auto_execute': True}, False)])
def test_a_deployment_can_state_the_amount_of_each_opening(tmp_path, monkeypatch, screen, words, entry, note):
    import yaml
    path = tmp_path / 'strategy_runtime.yaml'
    monkeypatch.setattr(cli, '_strategy_config_path', lambda: path)
    monkeypatch.setattr(cli, '_gauntlet_pass_refusal', lambda *_a: None)
    args = cli.build_parser().parse_args(['strategies', 'deploy', 'tour', '--module', 'strategies/g6_validation.py', '--class', 'G6Validation', *words])
    cli._handle_strategy_deploy(args)
    (written,) = yaml.safe_load(path.read_text())['strategies']
    assert {key: value for key, value in written.items() if key in ('auto_execute', 'trade_amount')} == entry
    assert ('of no effect without --auto-execute' in ' '.join(screen.getvalue().split())) is note


@pytest.mark.parametrize('amount', ['0', '-5', 'nan', 'lots'])
def test_an_amount_that_is_none_is_refused_where_it_is_typed(amount, capsys):
    with pytest.raises(SystemExit):
        cli.build_parser().parse_args(['strategies', 'deploy', 'tour', '--trade-amount', amount])
    assert '--trade-amount' in capsys.readouterr().err


@pytest.mark.parametrize('width, table', [(80, False), (100, False), (110, True), (200, True)])
def test_a_table_built_by_hand_keeps_its_figures_or_becomes_text(screen, monkeypatch, width, table):
    """`mmr backtests` on a terminal of 80 drew every figure of a run as "+..."."""
    from rich.table import Table
    from rich.text import Text
    monkeypatch.setattr(cli, 'console', Console(file=screen, width=width, no_color=True))
    drawn = Table(title='Runs')
    for name, justify in (('id', 'right'), ('class', 'left'), ('params', 'left'), ('return', 'right'), ('sharpe', 'right')):
        drawn.add_column(name, justify=justify, no_wrap=name == 'class')
    drawn.add_row('22', 'OpeningRangeBreakoutAndSomeMoreOfIt', 'RANGE_MINUTES_OF_THE_MORNING=45, VOLUME_MULT=1.3, ' * 2, Text('+0.17%'), '+3.4912345')
    cli.console.print(cli._fitted(drawn))
    said = screen.getvalue()
    assert ('┃' in said) is table and '…' not in said and all(len(line) <= width for line in said.splitlines())
    for word in ('OpeningRangeBreakoutAndSomeMoreOfIt', 'RANGE_MINUTES_OF_THE_MORNING=45,', '+0.17%', '+3.4912345'):
        assert word in said, word


# ── writing a strategy, from `create` to `deploy` ────────────────────────────

@pytest.mark.parametrize('fills, held', [
    ([(1, 'BUY', 30), (1, 'SELL', 30), (1, 'BUY', 29), (1, 'BUY', 26), (2, 'BUY', 5), (2, 'SELL', 5)], {1: 55}),
    ([(3, 'SELL', 7)], {3: -7}),
    ([], {})])
def test_what_a_backtest_still_held_at_its_end_is_stated(fills, held):
    """A return of -3.77% stood beside a win rate of 100%, and nothing said that 77 shares were left."""
    trades = [SimpleNamespace(conid=conid, action=action, quantity=quantity) for conid, action, quantity in fills]
    assert cli._bt_still_held(SimpleNamespace(trades=trades)) == held


@pytest.mark.parametrize('stage, speaks_of_a_pass', [('record-only', True), ('fail', False)])
def test_a_gauntlet_that_failed_does_not_speak_of_its_pass(stage, speaks_of_a_pass):
    from trader.data.gauntlet_store import assess_statistical_edge
    gate = {'min_psr': 0.7} if stage == 'fail' else {}
    found = assess_statistical_edge({'s4_psr': {'psr': 0.0005, 'status': stage, **gate}})
    assert found['edge_credible'] is False
    assert any('PASS' in line for line in found['warnings']) is speaks_of_a_pass


@pytest.mark.parametrize('words', ['smi_crossover', 'smi_crossover.py', 'strategies/smi_crossover.py',
                                   '--strategy strategies/smi_crossover.py'])
def test_one_strategy_is_inspected_by_its_name_or_its_file(words, capsys, monkeypatch):
    monkeypatch.setattr(cli, '_json_mode', True)
    cli._handle_strategies_inspect(cli.build_parser().parse_args(['strategies', 'inspect', *shlex.split(words)]))
    (row,) = json.loads(capsys.readouterr().out)['data']
    assert row['file'] == 'strategies/smi_crossover.py'


# ── an option is not its underlying ──────────────────────────────────────────

def _option_proposal(**fields):
    from trader.trading.proposal import ExecutionSpec, TradeProposal
    return TradeProposal(**{'symbol': 'F', 'action': 'BUY', 'quantity': 1.0, 'sec_type': 'OPT', 'reasoning': 'x',
                            'execution': ExecutionSpec(order_type='LIMIT', limit_price=0.1),
                            'metadata': {'option': {'expiration': '2027-01-15', 'strike': 12.5, 'right': 'C'}}, **fields})


@pytest.mark.parametrize('fields, line', [
    ({}, 'BUY F 2027-01-15 12.5 C 1 contract LIMIT @0.1'), ({'quantity': 3.0}, 'BUY F 2027-01-15 12.5 C 3 contracts'),
    ({'metadata': {}}, 'BUY F option (contract not stated) 1 contract'), ({'sec_type': 'STK'}, 'BUY F 1 share LIMIT'),
    ({'sec_type': 'STK', 'quantity': 5.0}, 'BUY F 5 shares'), ({'sec_type': 'CASH', 'symbol': 'EUR', 'quantity': 100.0}, 'BUY EUR 100 units')])
def test_a_proposal_for_an_option_is_listed_as_its_contract(tmp_path, screen, fields, line):
    """`BUY F  1 shares  LIMIT @0.1` was a call on 100 of them."""
    from trader.data.proposal_store import ProposalStore
    store = ProposalStore(str(tmp_path / 'p.duckdb'))
    store.add(_option_proposal(**fields))
    sdk = SimpleNamespace(_proposal_store=lambda: store, _proposal_ttl=lambda: None, _proposal_fill_outcomes=lambda props: {})
    cli._handle_proposals(sdk, cli.build_parser().parse_args(['proposals']))
    assert line in ' '.join(screen.getvalue().split())


def test_an_order_for_an_option_is_in_the_trades_as_its_contract():
    import pandas as pd
    row = {'orderId': 784, 'symbol': 'F', 'action': 'BUY', 'totalQuantity': 1.0, 'orderType': 'LMT', 'lmtPrice': 0.56, 'filled': 1.0,
           'avgFillPrice': 0.53, 'status': 'Filled', 'orderRef': 'global|x', 'contract': 'F 2027-01-15 12.5 C'}
    shown = cli._trades_on_the_screen(pd.DataFrame([row, {**row, 'contract': None}, {**row, 'contract': float('nan')}]))
    assert list(shown['symbol']) == ['F 2027-01-15 12.5 C', 'F', 'F']


@pytest.mark.parametrize('listed, said', [
    ([('F     270115C00012500', 'OPT', 957261160, 1.0)], '. Held on F: F 270115C00012500 - `close --conid 957261160` closes it'),
    ([('F     270115C00012500', 'OPT', 957261160, 0.0)], ''), ([('FCX   270115C00040000', 'OPT', 7, 1.0)], '')])
def test_close_names_what_is_held_on_the_name_instead(screen, monkeypatch, listed, said):
    import pandas as pd
    monkeypatch.setattr(cli, '_exit_code', 0)
    frame = pd.DataFrame([{'symbol': name, 'secType': kind, 'conId': number, 'position': size} for name, kind, number, size in listed])
    cli._dispatch(SimpleNamespace(portfolio=lambda: frame, positions=lambda: frame, check_ib_upstream=lambda: None),
                  cli.build_parser().parse_args(['close', 'F', '--yes']))
    text = ' '.join(screen.getvalue().split())
    assert 'F: no open position — nothing to close' in text and text.endswith(said or ')') and cli._exit_code == 1


@pytest.mark.parametrize('size, hint', [(-10.0, True), (10.0, False)])
def test_a_sell_that_is_to_protect_a_short_is_told_which_side_does(screen, monkeypatch, size, hint):
    import pandas as pd
    monkeypatch.setattr(cli, '_exit_code', 0)
    row = {'symbol': 'F', 'secType': 'STK', 'conId': 9599491, 'position': size, 'mktPrice': 12.66, 'currency': 'USD', 'account': 'x'}
    sdk = SimpleNamespace(portfolio=lambda: pd.DataFrame([row]), positions=lambda: pd.DataFrame([row]), check_ib_upstream=lambda: None)
    monkeypatch.setattr(cli, '_quote_units_per_currency', lambda *a: 1.0)
    cli._dispatch(sdk, cli.build_parser().parse_args(['protect', 'F', '--stop', '13.2']))
    text = ' '.join(screen.getvalue().split())
    assert 'refused' in text and 'Nothing was placed or cancelled' in text and cli._exit_code == 1
    assert ('F is held SHORT and a SELL does not protect a short: add --action BUY' in text) is hint
