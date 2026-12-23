"""Found by using the REPL, second round of 2026-12-22: what a refusal says.

The first is more than words. IB's refusal of a quote is raised as
``Exception(IBAIORxError(...))``; the client's allowlist refuses that class, so it refused the
WHOLE reply and reported "outcome UNKNOWN" for a quote IB had refused within a second - and for
an order refused because of it, which the strategy executor then held as unresolved.
"""
from __future__ import annotations

import asyncio
import io
import logging
from types import SimpleNamespace

import pytest
from ib_async import Contract
from rich.console import Console

from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture)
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
    cli._print_trade_result(SuccessFail.fail(error='REJECTED: too large', exception=Exception('too large')), 'BUY', 'F')
    assert screen.getvalue().count('too large') == 1
    cli._print_trade_result(SuccessFail.fail(error='REJECTED', exception=Exception('the cause')), 'BUY', 'F')
    assert 'the cause' in screen.getvalue()


def test_a_size_that_is_none_is_said_as_a_number():
    from decimal import Decimal
    said = structural_rejection('BUY', Decimal('-1.0'), 'MKT', 0.0, 0.0)      # type: ignore[arg-type]
    assert said == 'the quantity has to be a positive number (got -1.0)'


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
    with pytest.raises(ValueError, match="defines no class 'Nope'. Its strategies: First, Second$"):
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
