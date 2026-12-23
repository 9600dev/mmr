"""What a backtest charges for an order.

Every run was charged 0.005 a share with no minimum, in every currency. On the
ASX the broker takes 6.00 AUD for an order of 1,900, where the model took 0.29:
a strategy could read as worth deploying on fees nobody will be charged.
"""

import argparse
import asyncio
import dataclasses
import datetime as dt
import json
from types import SimpleNamespace

import numpy as np
import pandas as pd
import pytest

from trader import mmr_cli as cli
from trader.data.backtest_store import BacktestStore
from trader.data.data_access import SecurityDefinition
from trader.data.duckdb_store import DuckDBDataStore
from trader.data.universe import UniverseAccessor
from trader.objects import Action, BarSize
from trader.simulation.backtester import BacktestConfig, Backtester
from trader.simulation.commission import IBKR_FIXED_STOCK, CommissionRule, parse_commission
from trader.trading.strategy import Strategy

US, ASX, LONDON, UNKNOWN, PAIR = 4391, 4036812, 7001, 9999, 12087792

FLIP = '''
from trader.objects import Action
from trader.trading.strategy import Signal, Strategy


class Flip(Strategy):
    HOLD = 2

    def on_bar(self, prices, state, index):
        if index == 1:
            return Signal(source_name='flip', action=Action.BUY, probability=0.9, risk=0.1)
        if index == 1 + self.HOLD:
            return Signal(source_name='flip', action=Action.SELL, probability=0.9, risk=0.1)
        return None
'''


def _definition(symbol, conid, exchange, currency, sec_type='STK'):
    fields = {f.name: '' if f.type in (str, 'str') else 0
              for f in dataclasses.fields(SecurityDefinition)}
    fields.update(symbol=symbol, conId=conid, exchange=exchange, primaryExchange=exchange,
                  currency=currency, secType=sec_type)
    return SecurityDefinition(**fields)


class TestTheRule:
    def test_the_australian_order_the_paper_account_was_charged_for(self):
        rule = IBKR_FIXED_STOCK['AUD']
        assert rule.charge(59, 32.0) == 6.0                         # 0.08% would be 1.51
        assert rule.charge(400, 50.0) == pytest.approx(16.0)        # the price list's own example

    def test_a_us_order_costs_at_least_a_dollar_and_never_more_than_one_percent(self):
        rule = IBKR_FIXED_STOCK['USD']
        assert rule.charge(59, 32.0) == 1.0
        assert rule.charge(1_000, 32.0) == pytest.approx(5.0)
        assert rule.charge(1, 50.0) == pytest.approx(0.5)           # below the minimum: the maximum

    def test_without_a_rule_a_run_is_charged_what_it_always_was(self):
        config = BacktestConfig()
        for quantity, price in ((59, 32.0), (7, 1234.5), (333.3, 0.07)):
            assert config.commission_rule(US).charge(quantity, price) == quantity * 0.005

    def test_the_minimum_can_be_set_without_a_rule(self):
        assert BacktestConfig(commission_min_per_order=6.0).commission_rule(1).charge(59, 32.0) == 6.0

    @pytest.mark.parametrize('text, rule', [
        ('0.005', CommissionRule(per_share=0.005)),
        ('0.005:1:1%', CommissionRule(per_share=0.005, minimum=1.0, max_pct=0.01)),
        ('0.08%:6', CommissionRule(pct=0.0008, minimum=6.0)),
        ('0', CommissionRule()),
    ])
    def test_the_flag_states_a_rule(self, text, rule):
        parsed = parse_commission(text)
        for field in ('per_share', 'pct', 'minimum', 'max_pct'):
            assert getattr(parsed, field) == pytest.approx(getattr(rule, field))

    @pytest.mark.parametrize('text', ['', 'cheap', '-1', 'nan', 'inf', '0.005:x', '0.005:1%',
                                      '0.005:1:1', '0.005:1:1%:2'])
    def test_a_flag_that_is_no_rule_is_refused(self, text):
        with pytest.raises(ValueError, match='RATE'):
            parse_commission(text)


@pytest.fixture
def stack(tmp_path, monkeypatch):
    history, main = str(tmp_path / 'history.duckdb'), str(tmp_path / 'main.duckdb')
    index = pd.bdate_range(end=dt.datetime.now().date(), periods=30, tz='America/New_York')
    close = 100.0 + np.arange(len(index), dtype=float)
    bars = pd.DataFrame({'open': close - 0.5, 'high': close + 1.0, 'low': close - 1.0,
                         'close': close, 'volume': 1e6, 'average': close, 'bar_count': 100},
                        index=index.tz_convert('UTC')).rename_axis('date')
    for conid in (US, ASX, LONDON, UNKNOWN, PAIR):
        DuckDBDataStore(history).write(str(conid), bars)
    accessor = UniverseAccessor(main, 'Universes')
    for definition in (_definition('AMD', US, 'NASDAQ', 'USD'), _definition('BHP', ASX, 'ASX', 'AUD'),
                       _definition('VOD', LONDON, 'LSE', 'GBP'),
                       _definition('EUR', PAIR, 'IDEALPRO', 'USD', 'CASH')):
        accessor.insert('test', definition)
    strategy = tmp_path / 'flip.py'
    strategy.write_text(FLIP)

    from trader.container import Container
    monkeypatch.setattr(Container, 'instance', classmethod(lambda cls: SimpleNamespace(
        config=lambda: {'duckdb_path': main, 'history_duckdb_path': history,
                        'universe_library': 'Universes'})))
    monkeypatch.setattr(cli, '_json_mode', True)
    said = []
    monkeypatch.setattr(cli.console, 'print', lambda *a, **k: said.append(' '.join(map(str, a))))
    return SimpleNamespace(main=main, strategy=str(strategy), said=said, accessor=accessor)


def _reply(capsys):
    """The one JSON document (the service log shares the captured stream)."""
    return json.loads([line for line in capsys.readouterr().out.splitlines()
                       if line.startswith('{')][-1])


def _command(stack, capsys, *argv):
    args = cli.build_parser().parse_args(
        [argv[0], '-s', stack.strategy, '--class', 'Flip', '--bar-size', '1 day', *argv[1:]])
    {'backtest': cli._handle_backtest, 'bt-sweep': cli._handle_backtest_sweep,
     'walk-forward': cli._handle_walk_forward}[argv[0]](args)
    return _reply(capsys)


def _charged(stack, run_id):
    record = BacktestStore(stack.main).get(run_id)
    return [t['commission'] for t in json.loads(record.trades_json)], record


class TestTheCommandLine:
    @pytest.mark.parametrize('conid, per_order, stamp', [
        (US, 1.0, '0.005/share min 1/order max 1% of value (IBKR fixed, USD)'),
        (ASX, 6.0, '0.08% of value min 6/order (IBKR fixed, AUD)'),
    ])
    def test_a_run_is_charged_the_brokers_price_for_its_currency(
            self, stack, capsys, conid, per_order, stamp):
        reply = _command(stack, capsys, 'backtest', '--conids', str(conid), '--days', '60',
                         '--live-semantics')
        summary = reply['data']['summary']
        charged, record = _charged(stack, summary['run_id'])
        assert charged == [per_order, per_order]
        assert record.params['_commission'] == summary['commission'] == stamp
        assert not stack.said

    def test_each_instrument_of_one_run_pays_its_own(self, stack, capsys):
        reply = _command(stack, capsys, 'backtest', '--conids', str(US), str(ASX), '--days', '60',
                         '--live-semantics')
        record = BacktestStore(stack.main).get(reply['data']['summary']['run_id'])
        by_conid = {t['conid']: t['commission'] for t in json.loads(record.trades_json)}
        assert by_conid == {US: 1.0, ASX: 6.0}
        assert 'USD' in record.params['_commission'] and 'AUD' in record.params['_commission']
        assert record.commission_per_share is None      # they pay different rates

    @pytest.mark.parametrize('conid, why', [
        (UNKNOWN, 'in no universe'), (LONDON, 'no price listed for STK in GBP'),
        (PAIR, 'no price listed for CASH in USD')])
    def test_an_instrument_with_no_listed_price_says_what_it_was_charged(
            self, stack, capsys, conid, why):
        reply = _command(stack, capsys, 'backtest', '--conids', str(conid), '--days', '60',
                         '--live-semantics')
        charged, record = _charged(stack, reply['data']['summary']['run_id'])
        assert charged == [pytest.approx(0.005 * 19)] * 2      # 2,000 of a stock at 101
        assert record.params['_commission'] == f'0.005/share min 0/order (default, {why})'
        assert len(stack.said) == 1 and why in stack.said[0] and str(conid) in stack.said[0]

    def test_a_catalogue_that_cannot_be_read_is_said(self, stack, monkeypatch):
        def broken(self, **kwargs):
            raise OSError('locked')

        monkeypatch.setattr(UniverseAccessor, 'get_all', broken)
        rule = cli._commission_rules_for([ASX], stack.accessor)[ASX]
        assert (rule.per_share, rule.minimum) == (0.005, 0.0)
        assert 'could not be read (OSError)' in rule.source and 'OSError' in stack.said[0]

    def test_the_flag_wins(self, stack, capsys):
        reply = _command(stack, capsys, 'backtest', '--conids', str(ASX), '--days', '60',
                         '--live-semantics', '--commission', '0.005')
        charged, record = _charged(stack, reply['data']['summary']['run_id'])
        assert charged == [pytest.approx(0.005 * 19)] * 2
        assert record.params['_commission'] == '0.005/share min 0/order (--commission)'

    def test_a_flag_that_is_no_rule_runs_nothing(self, stack, capsys):
        for command in (('backtest',), ('bt-sweep', '--grid', '{"HOLD": [2]}')):
            reply = _command(stack, capsys, *command, '--conids', str(ASX), '--commission', 'cheap')
            assert reply['success'] is False and 'RATE' in reply['message']
        assert BacktestStore(stack.main).list(limit=5) == []

    def test_a_sweep_is_charged_and_stamped_the_same(self, stack, capsys):
        _command(stack, capsys, 'bt-sweep', '--conids', str(ASX), '--days', '60',
                 '--grid', '{"HOLD": [2, 3]}', '--live-semantics')
        rows = BacktestStore(stack.main).list(limit=5)
        assert len(rows) == 2
        for row in rows:
            assert {t['commission'] for t in json.loads(row.trades_json)} == {6.0}
            assert row.params['_commission'].endswith('(IBKR fixed, AUD)')

    def test_a_walk_forward_says_what_it_charged(self, stack, capsys):
        reply = _command(stack, capsys, 'walk-forward', '--conids', str(ASX), '--days', '40',
                         '--train-days', '14', '--test-days', '10', '--grid', '{"HOLD": [2]}')
        assert reply['data']['execution']['_commission'] == \
            '0.08% of value min 6/order (IBKR fixed, AUD)'

    def test_the_detail_view_tells_an_old_run_from_a_new_one(self, stack, capsys):
        reply = _command(stack, capsys, 'backtest', '--conids', str(ASX), '--days', '60')
        store = BacktestStore(stack.main)
        new = store.get(reply['data']['summary']['run_id'])
        old = store.add(dataclasses.replace(new, id=None, params={}, commission_per_share=0.005))

        def shown(run_id):
            cli._handle_backtests(cli.build_parser().parse_args(['backtests', 'show', str(run_id)]))
            return _reply(capsys)['data']['commission']

        assert shown(new.id) == '0.08% of value min 6/order (IBKR fixed, AUD)'
        assert shown(old).startswith('0.005/share, no minimum per order')


class TestASweepManifest:
    BASE = {'name': 'n', 'strategy': 's.py', 'class': 'Flip', 'conids': [ASX]}

    def _jobs(self, **extra):
        spec, = cli._sweep_manifest_validate({'sweeps': [{**self.BASE, **extra}]})
        return cli._expand_sweep_jobs(spec, None)

    def _child_argv(self, monkeypatch, jobs):
        launched = []

        async def spawn(*argv, **kwargs):
            launched.append(list(argv))
            raise RuntimeError('not launched')

        monkeypatch.setattr(asyncio, 'create_subprocess_exec', spawn)
        with pytest.raises(RuntimeError, match='not launched'):
            asyncio.run(cli._execute_jobs_parallel(
                jobs, concurrency=1, sweep_id=1, cancel_flag={'flag': False}))
        return launched[0]

    def test_the_rule_reaches_the_child(self, monkeypatch):
        argv = self._child_argv(monkeypatch, self._jobs(commission=0.005))
        assert argv[argv.index('--commission') + 1] == '0.005'

    def test_without_one_the_child_uses_the_price_list(self, monkeypatch):
        assert '--commission' not in self._child_argv(monkeypatch, self._jobs())

    def test_a_rule_that_cannot_be_read_refuses_the_manifest(self):
        with pytest.raises(ValueError, match=r'sweeps\[0\]\.commission'):
            self._jobs(commission='cheap')


def test_a_panel_book_pays_the_minimum_and_never_borrows_for_it():
    """The buys are scaled to the cash there is; a scaled-down order still
    pays its whole minimum."""
    index = pd.date_range('2024-01-01', periods=4, freq='D', tz='UTC')
    frames = {}
    for conid in (1, 2, 3):
        price = np.array([10.0, 30.0, 30.0, 30.0])          # decided at 10, filled at 30
        frames[conid] = pd.DataFrame({'open': price, 'high': price, 'low': price, 'close': price,
                                      'volume': 1e6}, index=index)

    class Equal(Strategy):
        def precompute_panel(self, panel):
            return None

        def on_panel(self, panel, state, index):
            return {1: 0.33, 2: 0.33, 3: 0.33} if index == 0 else None

    storage = SimpleNamespace(get_tickdata=lambda bar_size: SimpleNamespace(
        read=lambda conid, date_range=None: frames[int(conid)]))
    strategy = Equal()
    config = BacktestConfig(start_date=index[0], end_date=index[-1], bar_size=BarSize.Days1,
                            initial_capital=1_000.0, slippage_bps=0.0,
                            commission_rules={c: IBKR_FIXED_STOCK['AUD'] for c in (1, 2, 3)})
    result = Backtester(storage, config).run_panel(strategy, [1, 2, 3])
    assert [t.commission for t in result.trades] == [6.0, 6.0, 6.0]
    assert all(t.action == Action.BUY for t in result.trades)
    assert sum(t.quantity * t.price + t.commission for t in result.trades) <= 1_000.0
    assert result.diagnostics['panel_min_cash'] >= 0.0


@pytest.mark.parametrize('flags, listed', [((), True), (('--summary-only',), False)])
def test_summary_only_leaves_the_trades_out_on_the_screen_too(stack, monkeypatch, flags, listed):
    """It did so under `--json` alone: on the screen 143 trades followed, in a pager."""
    monkeypatch.setattr(cli, '_json_mode', False)
    drawn = []
    monkeypatch.setattr(cli, 'print_df', lambda df, title=None, notes=None: drawn.append(title))
    monkeypatch.setattr(cli, 'print_dict', lambda d, title=None: drawn.append(title))
    cli._handle_backtest(cli.build_parser().parse_args(
        ['backtest', '-s', stack.strategy, '--class', 'Flip', '--bar-size', '1 day', '--conids', str(US), '--days', '60', *flags]))
    assert drawn[0] == 'Backtest: Flip' and ('Trades' in drawn) is listed
    assert any('trades, not listed (--summary-only)' in line for line in stack.said) is not listed
