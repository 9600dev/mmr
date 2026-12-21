"""``mmr propose --group NAME`` for a group nobody created says so.

Found on the paper stack on 2026-12-21: ``mmr propose CBA BUY --market
--confidence 0.7 --group asx_play`` answered with ``"group": "asx_play"`` and
not a word more, and ``mmr group show asx_play`` then answered ``Group
"asx_play" not found``. ``MMR.propose`` registers the symbol only in a group
that EXISTS; for one that does not it writes a warning into the proposal's
metadata (the untrusted block of ``proposals show``) and into the command
line's log, and the command that made the proposal printed neither. The
operator believed the position was under a budget that nothing tracks.

The proposal is still made, as before: a group is a budget report, not a
condition of a trade. What changes is that the command says it - a line for
people, a ``group_warning`` key in the ``--json`` document (present only
then).
"""
from __future__ import annotations

import json
import logging

import pytest

from approve_pipeline_fakes import AMD, CATALOGUE, FX, RecordingRpc, make_sdk
from trader import mmr_cli
from trader.data.position_groups import PositionGroupStore

ARGV = ['propose', 'AMD', 'BUY', '--market', '--quantity', '10']


@pytest.fixture
def sdk(tmp_path):
    """Logging is off for the test: under pytest a log record reaches standard
    output, and the command line keeps what it logs in ``cli.log``. What is
    read below is what the COMMAND printed."""
    logging.disable(logging.CRITICAL)
    try:
        yield make_sdk(str(tmp_path / 'proposals.duckdb'), RecordingRpc(CATALOGUE, fx=dict(FX)))
    finally:
        logging.disable(logging.NOTSET)


def _propose(sdk, monkeypatch, capsys, json_mode: bool, *extra: str) -> str:
    monkeypatch.setattr(mmr_cli, '_json_mode', json_mode)
    mmr_cli._handle_propose(sdk, mmr_cli.build_parser().parse_args(ARGV + list(extra)))
    return capsys.readouterr().out


def test_for_people_a_group_that_does_not_exist_is_said_with_the_command_that_creates_it(sdk, monkeypatch, capsys):
    said = ' '.join(_propose(sdk, monkeypatch, capsys, False, '--group', 'asx_play').split())

    assert 'Proposal #1 created (PENDING)' in said          # the proposal is made, as before
    assert "group 'asx_play' does not exist" in said
    assert 'budget tracking NOT applied' in said
    assert 'mmr group create asx_play' in said


def test_the_json_document_carries_it_as_group_warning(sdk, monkeypatch, capsys):
    document = json.loads(_propose(sdk, monkeypatch, capsys, True, '--group', 'asx_play'))

    data = document['data']
    assert data['proposal_id'] == 1 and data['group'] == 'asx_play'
    assert "group 'asx_play' does not exist" in data['group_warning']
    assert 'mmr group create asx_play' in data['group_warning']


@pytest.mark.parametrize('json_mode', [False, True], ids=['for people', '--json'])
def test_a_group_that_exists_is_joined_and_nothing_is_said(sdk, monkeypatch, capsys, tmp_path, json_mode):
    PositionGroupStore(str(tmp_path / 'proposals.duckdb')).create_group('asx_play', max_allocation_pct=0.2)

    out = _propose(sdk, monkeypatch, capsys, json_mode, '--group', 'asx_play')

    assert 'does not exist' not in out
    if json_mode:
        assert 'group_warning' not in json.loads(out)['data']
    assert AMD.symbol in sdk._group_store().get_members('asx_play')


@pytest.mark.parametrize('json_mode', [False, True], ids=['for people', '--json'])
def test_a_proposal_with_no_group_says_what_it_said(sdk, monkeypatch, capsys, json_mode):
    out = _propose(sdk, monkeypatch, capsys, json_mode)

    assert 'does not exist' not in out and 'group_warning' not in out


def test_a_group_name_is_printed_as_text_not_as_console_markup(sdk, monkeypatch, capsys):
    """The name is the caller's text: one that looks like markup is shown as
    it was typed and does not end the command."""
    said = _propose(sdk, monkeypatch, capsys, False, '--group', '[bold]x[/bold]')

    assert '[bold]x[/bold]' in ' '.join(said.split())
