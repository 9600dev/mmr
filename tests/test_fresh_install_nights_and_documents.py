"""The nightly jobs of a fresh install succeed, and the commands in the documents are ones the CLI takes.

Found 2026-12-22 on a machine that had just been set up: the ASX refresh failed for a universe
nobody had made, the audit for a table nothing needed yet, `ideas --universe` was refused on the
host of a Docker install, and a listing with a rejected proposal exited 1.
"""
import argparse
import contextlib
import io
import json
import re
import shlex
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from trader import cli_front
from trader import mmr_cli as cli

ROOT = Path(__file__).resolve().parents[1]


# ── refresh jobs ─────────────────────────────────────────────────────────────

@pytest.fixture
def refresh(monkeypatch, capsys):
    def run(jobs, *argv, members=()):
        monkeypatch.setattr(cli, '_load_data_refresh_yaml', lambda: {'jobs': jobs})
        monkeypatch.setattr('trader.container.Container.instance', classmethod(lambda cls: SimpleNamespace(config=lambda: {})))
        monkeypatch.setattr('trader.data.universe.UniverseAccessor', lambda *a, **k: SimpleNamespace(
            get=lambda name: SimpleNamespace(security_definitions=list(members))))
        monkeypatch.setattr(cli, '_json_mode', '--json' in argv)
        monkeypatch.setattr(cli.sys, 'argv', ['mmr', 'data', 'refresh'])
        status = 0
        try:
            cli._handle_data_refresh(cli.build_parser().parse_args(['data', 'refresh', *jobs]))
        except SystemExit as ended:
            status = ended.code
        return status, capsys.readouterr().out
    return run


ASX = {'universe': 'asx', 'source': 'ib', 'bar_size': '1 day', 'days': 5}


def test_an_optional_job_without_its_universe_is_skipped_and_says_how_to_use_it(refresh):
    status, out = refresh({'asx_daily': {**ASX, 'optional': True}})
    said = ' '.join(out.split())
    assert status == 0 and 'skipped' in said and 'mmr universe add asx' in said and '1 skipped' in said


@pytest.mark.parametrize('optional', [None, False, 'yes', 1])          # only a YAML true makes a job optional
def test_every_other_job_without_its_universe_still_fails(refresh, optional):
    status, out = refresh({'asx_daily': ASX if optional is None else {**ASX, 'optional': optional}})
    assert status == 1 and 'is empty or missing' in out


def test_a_failed_job_fails_the_batch_whatever_was_skipped(refresh):
    status, out = refresh({'a': {**ASX, 'optional': True}, 'b': ASX}, '--json')
    document = json.loads(out)
    assert status == 1 and (document['success'], document['failed'], document['skipped'], document['ok']) == (False, 1, 1, 0)


def test_every_job_the_template_schedules_is_optional():
    jobs = yaml.safe_load((ROOT / 'config_defaults/data_refresh.yaml').read_text())['jobs']
    assert len(jobs) == 5 and all(job['optional'] is True for job in jobs.values())


# ── what reads the database ──────────────────────────────────────────────────

@pytest.mark.parametrize('argv, reads', [
    (['ideas', 'momentum', '--universe', 'x'], True), (['ideas', '-u', 'x'], True), (['ideas', '-ux'], True),
    (['ideas', '--universe=x'], True), (['ideas', '--univ', 'x'], True), (['watch', '-u', 'x'], True),
    (['stream', '--universe', 'x'], True), (['news-universe', 'x'], True),
    (['ideas', 'momentum'], False), (['ideas', '--tickers', 'A'], False), (['watch'], False),
    (['snapshot', '-u'], False), (['orders'], False), ([], False),
    # A proposal is a row of the database; what an order was charged is asked of the trader (2026-12-27).
    (['fees', '--proposal', '118'], True), (['--json', 'fees', '--prop=118'], True), (['fees', '10916', '11023'], False), (['fees'], False)])
def test_a_line_that_names_a_universe_is_the_databases(argv, reads):
    command = next((word for word in argv if not word.startswith('-')), None)
    assert cli_front.reads_a_universe(command, argv) is reads
    assert (cli._database_command(command, argv) in cli_front.DB_BACKED_COMMANDS) is reads


def test_every_command_with_a_universe_option_is_known_to_the_front_door():
    """A command added later that reads a universe is refused on the host until it is listed."""
    commands = next(a for a in cli.build_parser()._actions if isinstance(a, argparse._SubParsersAction)).choices
    with_option = {name for name, parser in commands.items() if any('--universe' in a.option_strings for a in parser._actions)}
    assert with_option - cli_front.DB_BACKED_COMMANDS == set(cli_front.UNIVERSE_READERS) & set(commands)


# ── colour is not failure ────────────────────────────────────────────────────

def test_a_listing_with_a_rejected_proposal_is_no_failure(monkeypatch, capsys):
    from trader.trading.proposal import ExecutionSpec, TradeProposal
    monkeypatch.setattr(cli, '_exit_code', 0)
    monkeypatch.setattr(cli, '_json_mode', False)
    rejected = TradeProposal(id=7, symbol='AAPL', action='BUY', quantity=1.0, status='REJECTED', execution=ExecutionSpec())
    mmr = SimpleNamespace(_proposal_ttl=lambda: None, _proposal_fill_outcomes=lambda props: {}, _proposal_store=lambda: SimpleNamespace(
        expire_stale=lambda ttl: None, query=lambda *a, **k: [rejected]))
    cli.dispatch(mmr, cli.build_parser().parse_args(['proposals', '--all']))
    assert 'REJECTED' in capsys.readouterr().out and cli._exit_code == 0


def test_an_article_with_a_negative_view_is_no_failure(monkeypatch, capsys):
    monkeypatch.setattr(cli, '_exit_code', 0)
    article = {'title': 'T', 'tickers': ['AAPL'], 'insights': [{'ticker': 'AAPL', 'sentiment': 'negative', 'reasoning': 'costs'}]}
    mmr = SimpleNamespace(news_detail=lambda **_: [article], is_vendor_ticker=lambda ticker: True)
    cli.dispatch(mmr, cli.build_parser().parse_args(['news', 'AAPL', '--detail']))
    out = capsys.readouterr().out
    assert 'AAPL: negative' in out and '— costs' in out and cli._exit_code == 0


# ── the documents ────────────────────────────────────────────────────────────

def _commands(path):
    """(line, command) of every whole command in the fenced blocks of a document."""
    names = set(next(a for a in cli.build_parser()._actions if isinstance(a, argparse._SubParsersAction)).choices)
    fenced, pending = False, ''
    for number, line in enumerate((ROOT / path).read_text().splitlines(), 1):
        if line.strip().startswith('```'):
            fenced, pending = not fenced, ''
            continue
        if not fenced:
            continue
        text = pending + re.sub(r'(^|\s+)#.*$', '', line).strip()
        if text.endswith('\\'):
            pending = text[:-1] + ' '
            continue
        pending = ''
        text = re.sub(r'^uv run ', '', text)
        if re.search(r'[|<>{}\[\]…→]|\.\.\.|\b(NAME|SYMBOL|ID|INTENT|CLIENT_ID|ORDER_ID|X|N)\b|&&',
                     re.sub(r"'[^']*'|\"[^\"]*\"", '', text)):
            continue                                                    # a pattern or a diagram, not a command
        try:
            words = shlex.split(text)
        except ValueError:                                              # a quotation over several lines
            continue
        if words[:1] == ['mmr']:
            words = words[1:]
        if next((w for w in words if w != '--json'), None) in names:
            yield number, words


@pytest.mark.parametrize('path, at_least', [('README.md', 100), ('CLAUDE.md', 150)])
def test_every_command_in_a_code_block_is_one_the_parser_takes(path, at_least):
    parser, refused, commands = cli.build_parser(), [], list(_commands(path))
    assert len(commands) >= at_least, len(commands)
    for number, words in commands:
        said = io.StringIO()
        try:
            with contextlib.redirect_stderr(said), contextlib.redirect_stdout(said):
                parser.parse_args(words)
        except SystemExit as ended:
            if ended.code:
                refused.append(f'{path}:{number}: {shlex.join(words)}: {said.getvalue().strip().splitlines()[-1]}')
    assert refused == []
