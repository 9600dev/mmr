"""A snapshot holds the sleeves' targets files and the configuration beside the databases.

A snapshot was the databases and nothing else. The volume also holds the paper sleeves'
targets files - the sleeve's candidate, capital and params are read from the newest one, and
without them the nightly sleeve job says "nothing to do" - and the strategy roster, the filters
and trader.yaml are on the same machine and in no other copy (2026-12-22).

What is held here: both go into every snapshot and into a section of its manifest of their own;
no key goes with them; a file that cannot be copied is said and does not cost the databases; a
restore writes a targets file only where there is none and never writes the configuration; a
snapshot from before this restores as it did.
"""
import json
import os
import stat
import subprocess
import sys
from pathlib import Path

import duckdb
import pytest

from trader.data import db_backup
from trader.data.db_backup import MANIFEST, RESTORE_MARKER, files_not_copied, restore_snapshot, run_backup

KEY = 'pk_not_a_real_key_123456'
TRADER_YAML = f"""# the deployment's file
trading_mode: paper          # paper or live
ib_paper_account: DUM000001
approver_key: ''
massive_api_key: {KEY}   # from the vendor
#sec_api_key: "{KEY}"
"twelvedata_api_key": '{KEY}'
risk_limits:
  max_open_orders: 15
"""
PYCRON_YAML = f"""jobs:
  - name: refresh
    arguments: -m x --api-key {KEY} --days 3
    env: SEC_API_KEY={KEY} MODE=nightly
    proxy: http://user:{KEY}@proxy.local/path
"""
ROSTER = 'strategies:\n  - name: orb\n    conids: [4391]\n    params: {RANGE_MINUTES: 15}\n'


@pytest.fixture
def world(tmp_path):
    data, config, backups = tmp_path / 'data', tmp_path / 'config', tmp_path / 'backups'
    (data / 'targets' / 'paper_x').mkdir(parents=True)
    config.mkdir()
    with duckdb.connect(str(data / 'mmr.duckdb')) as con:
        con.execute('CREATE TABLE t AS SELECT 1 AS a')
    (data / 'targets' / 'paper_x' / '2026-12-01.json').write_text('{"capital": 1000}')
    (config / 'trader.yaml').write_text(TRADER_YAML)
    (config / 'pycron.yaml').write_text(PYCRON_YAML)
    (config / 'strategy_runtime.yaml').write_text(ROSTER)
    (config / 'secrets.env').write_text(f'X_API_KEY={KEY}\n')
    (config / 'trader.yaml.bak_1').write_text(TRADER_YAML)
    return data, config, backups


def everything_in(directory):
    return {path.relative_to(directory).as_posix(): path.read_bytes() for path in directory.rglob('*') if path.is_file()}


def test_the_targets_and_the_configuration_are_in_the_snapshot_and_in_a_section_of_their_own(world):
    data, config, backups = world
    summary = run_backup(data, backups, config_dir=config)
    snapshot = Path(summary['dir'])
    assert summary['complete'] and summary['latest_updated'] and files_not_copied(summary) is None
    held = everything_in(snapshot)
    assert set(held) == {MANIFEST, 'mmr.duckdb', 'targets/paper_x/2026-12-01.json', 'config/trader.yaml',
                         'config/pycron.yaml', 'config/strategy_runtime.yaml'}
    assert held['targets/paper_x/2026-12-01.json'] == b'{"capital": 1000}'
    assert held['config/strategy_runtime.yaml'].decode() == ROSTER, 'a file with no key is copied byte for byte'
    manifest = json.loads(held[MANIFEST])
    assert [item['db'] for item in manifest['databases']] == ['mmr.duckdb'], 'what a restore compares is as it was'
    files = {item['path']: item for item in manifest['files']}
    assert set(files) == set(held) - {MANIFEST, 'mmr.duckdb'} and all(item['ok'] for item in files.values())
    assert stat.S_IMODE((snapshot / 'config' / 'trader.yaml').stat().st_mode) == 0o600


def test_no_key_is_in_the_snapshot(world):
    import yaml
    data, config, backups = world
    summary = run_backup(data, backups, config_dir=config)
    snapshot = Path(summary['dir'])
    assert not [name for name, content in everything_in(snapshot).items() if KEY.encode() in content]
    kept = yaml.safe_load((snapshot / 'config' / 'trader.yaml').read_text())
    assert kept == {'trading_mode': 'paper', 'ib_paper_account': 'DUM000001', 'approver_key': '', 'massive_api_key': '',
                    'twelvedata_api_key': '', 'risk_limits': {'max_open_orders': 15}}
    job = yaml.safe_load((snapshot / 'config' / 'pycron.yaml').read_text())['jobs'][0]
    assert job['arguments'].startswith('-m x --api-key ') and job['arguments'].endswith(' --days 3')
    assert job['env'].endswith(' MODE=nightly') and job['proxy'].endswith('@proxy.local/path')
    blanked = {item['path']: item.get('blanked') for item in summary['files']}
    assert blanked['config/trader.yaml'] == ['massive_api_key', 'sec_api_key', 'twelvedata_api_key']
    assert blanked['config/strategy_runtime.yaml'] == []


@pytest.mark.parametrize('text', [f'vendor: {{api_key: {KEY}}}\n', f'api_key: |\n  {KEY}\n', f'api_key:\n  {KEY}\n',
                                  f'api_key: &k {KEY}\nother: {KEY}\n', f'a: [\nkey: {KEY}\n'],
                         ids=['flow mapping', 'block', 'next line', 'said twice', 'not YAML'])
def test_a_file_whose_key_cannot_be_taken_out_is_withheld_and_said(world, text, caplog):
    data, config, backups = world
    (config / 'trader.yaml').write_text(text)
    summary = run_backup(data, backups, config_dir=config)
    assert not [name for name, content in everything_in(backups).items() if KEY.encode() in content]
    record = next(item for item in summary['files'] if item['path'] == 'config/trader.yaml')
    assert record['ok'] is False and not (Path(summary['dir']) / 'config' / 'trader.yaml').exists()
    assert summary['complete'] and summary['latest_updated'], 'the databases are a recovery point all the same'
    said = files_not_copied(summary)
    assert 'config/trader.yaml' in said and KEY not in said and KEY not in caplog.text


def test_a_file_that_cannot_be_read_is_said_and_the_others_are_kept(world, caplog):
    data, config, backups = world
    (config / 'pycron.yaml').write_bytes(b'\xff\xfe\x00bad')
    summary = run_backup(data, backups, config_dir=config)
    assert 'config/pycron.yaml' in files_not_copied(summary) and 'config/pycron.yaml' in caplog.text
    assert {item['path'] for item in summary['files'] if item['ok']} == {
        'targets/paper_x/2026-12-01.json', 'config/trader.yaml', 'config/strategy_runtime.yaml'}


def test_a_restore_brings_the_targets_back_and_leaves_the_configuration_to_the_operator(world, tmp_path):
    data, config, backups = world
    snapshot = Path(run_backup(data, backups, config_dir=config)['dir'])
    before = everything_in(config)
    result = restore_snapshot(snapshot, tmp_path / 'volume')
    held = everything_in(tmp_path / 'volume')
    assert set(held) == {'mmr.duckdb', RESTORE_MARKER, 'targets/paper_x/2026-12-01.json'}
    assert held['targets/paper_x/2026-12-01.json'] == b'{"capital": 1000}'
    assert everything_in(config) == before
    assert result['files']['restored'] == ['targets/paper_x/2026-12-01.json']
    assert result['files']['left_to_the_operator'] == {
        'directory': str(snapshot.resolve() / 'config'), 'files': ['pycron.yaml', 'strategy_runtime.yaml', 'trader.yaml'],
        'keys_to_fill_in': ['SEC_API_KEY', 'api-key', 'massive_api_key', 'sec_api_key', 'twelvedata_api_key']}
    assert json.loads(held[RESTORE_MARKER]) == {key: value for key, value in result.items() if key != 'files'}


def test_a_restore_replaces_no_targets_file_that_is_there(world, tmp_path):
    data, config, backups = world
    snapshot = run_backup(data, backups)['dir']
    here = tmp_path / 'volume' / 'targets' / 'paper_x' / '2026-12-01.json'
    here.parent.mkdir(parents=True)
    here.write_text('mine')
    result = restore_snapshot(snapshot, tmp_path / 'volume')
    assert here.read_text() == 'mine' and result['files']['already_there'] == ['targets/paper_x/2026-12-01.json']


def test_a_damaged_targets_file_does_not_cost_the_databases_and_is_said(world, tmp_path, caplog):
    data, config, backups = world
    snapshot = Path(run_backup(data, backups)['dir'])
    (snapshot / 'targets' / 'paper_x' / '2026-12-01.json').write_text('torn')
    result = restore_snapshot(snapshot, tmp_path / 'volume')
    assert set(everything_in(tmp_path / 'volume')) == {'mmr.duckdb', RESTORE_MARKER}
    assert 'checksum' in result['files']['not_restored']['targets/paper_x/2026-12-01.json']
    assert 'targets/paper_x/2026-12-01.json' in caplog.text


@pytest.mark.parametrize('path', ['../outside.json', '/outside.json', 'targets/../../outside.json', 'mmr.duckdb', 'other/x.json'])
def test_a_manifest_cannot_name_a_place_of_its_own(world, tmp_path, path):
    data, config, backups = world
    snapshot = Path(run_backup(data, backups)['dir'])
    manifest = json.loads((snapshot / MANIFEST).read_text())
    manifest['files'][0]['path'] = path
    (snapshot / MANIFEST).write_text(json.dumps(manifest))
    result = restore_snapshot(snapshot, tmp_path / 'volume')
    assert set(everything_in(tmp_path / 'volume')) == {'mmr.duckdb', RESTORE_MARKER}
    assert list(result['files']['not_restored']) == [path] and not (tmp_path / 'outside.json').exists()


def test_a_snapshot_from_before_this_restores_as_it_did(world, tmp_path):
    data, config, backups = world
    snapshot = Path(run_backup(data, backups)['dir'])
    manifest = json.loads((snapshot / MANIFEST).read_text())
    del manifest['files']
    (snapshot / MANIFEST).write_text(json.dumps(manifest))
    result = restore_snapshot(snapshot, tmp_path / 'volume')
    assert 'files' not in result
    assert json.loads((tmp_path / 'volume' / RESTORE_MARKER).read_text()) == result


def test_the_offline_tool_keeps_them_too(world):
    data, config, backups = world
    command = [sys.executable, db_backup.__file__, 'backup', str(data), str(backups), '--config-dir', str(config)]
    done = subprocess.run(command, capture_output=True, text=True)
    assert done.returncode == 0, done.stderr
    assert len(json.loads(done.stdout)['files']) == 4
    (config / 'trader.yaml').write_text(f'a: {{api_key: {KEY}}}\n')
    done = subprocess.run(command, capture_output=True, text=True)
    assert done.returncode == 1 and 'config/trader.yaml' in done.stderr and KEY not in done.stdout + done.stderr


def test_the_command_hands_over_the_configuration_directory_in_force(world, monkeypatch, capsys):
    from argparse import Namespace

    from trader import container, mmr_cli
    data, config, backups = world
    monkeypatch.setattr(container, 'MMR_CONFIG_DIR', config)
    monkeypatch.setattr(container.Container, 'instance',
                        staticmethod(lambda: type('C', (), {'config': lambda self: {'duckdb_path': str(data / 'mmr.duckdb')}})()))
    monkeypatch.setattr(mmr_cli, '_json_mode', False)
    codes = []
    monkeypatch.setattr(mmr_cli, '_set_exit_code', codes.append)
    mmr_cli._handle_data_backup(Namespace(keep=7, name=None))
    [snapshot] = [path for path in backups.iterdir() if path.is_dir() and not path.is_symlink()]
    assert (snapshot / 'config' / 'strategy_runtime.yaml').read_text() == ROSTER and codes == []
    (config / 'trader.yaml').write_text(f'a: {{api_key: {KEY}}}\n')
    mmr_cli._handle_data_backup(Namespace(keep=7, name=None))
    assert 1 in codes
    assert not [name for name, content in everything_in(backups).items() if KEY.encode() in content]
    assert os.path.basename(os.readlink(backups / 'latest')) != snapshot.name, 'the databases became the recovery point'
