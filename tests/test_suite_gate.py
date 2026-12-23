"""scripts/suite_gate.py: code that has not passed the whole suite is not deployed.

Each test has a repository of its own, with a small suite of its own: the
gate's `run` starts real pytest processes on it. The deploy half executes
docker.sh with a `docker` and an `rsync` that only write down what they were
asked, so "refused" is read off what was started and not off the wording.
"""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest

ROOT = Path(__file__).resolve().parents[1]


class Clone:
    def __init__(self, path: Path):
        self.path = path
        self.env = {key: value for key, value in os.environ.items()
                    if not key.startswith('GIT_') and key != 'MMR_DEPLOY_UNTESTED'}
        self.env.update(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_SYSTEM=os.devnull, HOME=str(path.parent / 'home'),
                        GIT_AUTHOR_NAME='t', GIT_AUTHOR_EMAIL='t@example.invalid',
                        GIT_COMMITTER_NAME='t', GIT_COMMITTER_EMAIL='t@example.invalid')
        (path / 'scripts').mkdir(parents=True)
        (path.parent / 'home').mkdir()
        shutil.copyfile(ROOT / 'scripts/suite_gate.py', path / 'scripts/suite_gate.py')
        self.write('.gitignore', 'scratch/\n__pycache__/\n')
        self.write('trader/core.py', 'ANSWER = 1\n')
        self.write('tests/test_one.py', 'def test_one():\n    assert True\n')
        self.write('tests/test_two.py', 'def test_two():\n    assert True\n')
        self.write('docs/manual.md', 'words\n')
        self.git('init', '-q')
        self.commit()

    def git(self, *args):
        return subprocess.run(['git', *args], cwd=self.path, env=self.env, check=True, capture_output=True, text=True).stdout

    def commit(self):
        self.git('add', '-A')
        self.git('commit', '-q', '--allow-empty', '-m', 'c')

    def write(self, name, text):
        file = self.path / name
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(text)

    def gate(self, *args):
        return subprocess.run([sys.executable, 'scripts/suite_gate.py', *args], cwd=self.path, env=self.env,
                              capture_output=True, text=True, timeout=120)

    @property
    def records(self) -> Path:
        return self.path / '.git/mmr-suite-passes.json'


@pytest.fixture
def clone(tmp_path):
    return Clone(tmp_path / 'clone')


def test_a_clone_with_no_recorded_run_is_not_judged(clone):
    assert clone.gate('check').returncode == 3


def test_a_whole_green_run_is_recorded_and_then_the_code_passes(clone):
    ran = clone.gate('run', '--shards', '2')
    assert ran.returncode == 0 and 'GREEN' in ran.stdout, ran.stdout + ran.stderr
    (entry,) = json.loads(clone.records.read_text()).values()
    assert entry['files'] == 2 and entry['passed_only_alone'] == []
    assert clone.gate('check').returncode == 0


def test_a_run_under_coverage_measures_every_process_and_is_a_pass_as_well(clone):
    """`coverage_gate.py run` is the same whole run, traced: one run answers both gates. A test that only
    fails because it is traced is run again alone without it."""
    shutil.copyfile(ROOT / 'scripts/coverage_gate.py', clone.path / 'scripts/coverage_gate.py')
    clone.write('.gitignore', 'scratch/\n__pycache__/\n.coverage_gate/\n')
    clone.write('trader/core.py', 'def one():\n    return 1\n\n\ndef two():\n    return 2\n')
    clone.write('tests/test_one.py', 'from trader.core import one\n\n\ndef test_one():\n    assert one() == 1\n')
    clone.write('tests/test_two.py', 'import sys\nfrom trader.core import two\n\n\ndef test_two():\n'
                                     "    assert two() == 2\n    assert 'coverage' not in sys.modules\n")
    ran = subprocess.run([sys.executable, 'scripts/coverage_gate.py', 'run', '--shards', '2'], cwd=clone.path,
                         env=clone.env, capture_output=True, text=True, timeout=120)
    assert ran.returncode == 0 and 'passed only alone: tests/test_two.py' in ran.stdout, ran.stdout + ran.stderr
    assert clone.gate('check').returncode == 0
    measured = clone.path / '.coverage_gate'
    meta = json.loads((measured / 'run.json').read_text())
    assert meta['full_suite'] is True and meta['suite_exit'] == meta['report_exit'] == 0
    data = json.loads((measured / 'coverage.json').read_text())
    assert data['meta']['branch_coverage'] is True
    assert data['files']['trader/core.py']['missing_lines'] == []      # each process ran half of it


@pytest.fixture
def passed(clone):
    """A clone whose code is on record. (Written, not run: `run` has its own tests.)"""
    clone.records.write_text(json.dumps({clone.gate('digest').stdout.strip(): {'at': '2026-12-22', 'commit': 'c'}}))
    assert clone.gate('check').returncode == 0
    return clone


def test_an_edit_that_was_never_committed_is_other_code(passed):
    """A deploy copies the working tree, so the commit's name is not what is compared."""
    passed.write('trader/core.py', 'ANSWER = 2\n')
    assert passed.gate('check').returncode == 1
    passed.write('trader/core.py', 'ANSWER = 1\n')
    assert passed.gate('check').returncode == 0


def test_the_refusal_names_the_files_that_are_not_as_they_were(clone):
    """One new strategy file refused every deploy, and the answer did not say which file it was."""
    commit = clone.git('rev-parse', 'HEAD').strip()
    clone.records.write_text(json.dumps({clone.gate('digest').stdout.strip(): {'at': '2026-12-22', 'commit': commit}}))
    clone.write('web/mine.py', 'x\n')
    clone.write('trader/core.py', 'ANSWER = 2\n')
    clone.write('docs/manual.md', 'other words\n')
    clone.write('strategies/mine.py', 'x\n')
    asked = clone.gate('check')
    assert asked.returncode == 1
    (line,) = [line for line in asked.stderr.splitlines() if 'Not as they were' in line]
    assert line.endswith(': trader/core.py, web/mine.py')


def test_a_strategy_needs_no_new_run_and_is_named(clone):
    """The owner's decision of 2026-12-23. The gauntlet stops a deploy, and not a strategy that is already
    armed: the service loads its new source and warns. So the copy goes on and says which files it is about."""
    clone.write('strategies/old.py', 'x = 1\n')
    clone.git('add', '-A')
    clone.git('commit', '-qm', 'a strategy')
    commit = clone.git('rev-parse', 'HEAD').strip()
    clone.records.write_text(json.dumps({clone.gate('digest').stdout.strip(): {'at': '2026-12-22', 'commit': commit}}))
    assert 'Not judged' not in clone.gate('check').stdout
    clone.write('strategies/old.py', 'x = 2\n')
    clone.write('strategies/new.py', 'x = 3\n')
    asked = clone.gate('check')
    assert asked.returncode == 0 and 'Not judged by the suite: strategies/new.py, strategies/old.py.' in asked.stdout
    assert 'ALREADY trading' in asked.stdout and 'gauntlet' in asked.stdout


def test_a_pass_of_a_commit_this_clone_does_not_have_is_still_an_answer(clone):
    clone.records.write_text(json.dumps({'another digest': {'at': '2026-12-22', 'commit': 'f' * 40}}))
    asked = clone.gate('check')
    assert asked.returncode == 1 and 'NOT passed' in asked.stderr and 'Not as they were' not in asked.stderr


@pytest.mark.parametrize('name', ['trader/new.py', 'scripts/new.sh', 'config_defaults/x.yaml', 'docker-compose.yml',
                                  'requirements.txt', 'web/app.py',
                                  'scripts/data_quality_baseline.json'])
def test_a_new_file_that_ships_is_other_code_before_it_is_added(passed, name):
    passed.write(name, 'x\n')
    assert passed.gate('check').returncode == 1


def test_a_file_moved_is_other_code_though_its_content_is_the_same(passed):
    (passed.path / 'trader/core.py').rename(passed.path / 'trader/kernel.py')
    assert passed.gate('check').returncode == 1


@pytest.mark.parametrize('name', ['docs/new.md', 'README.md', 'tests/test_three.py', 'scratch/notes.py',
                                  'scripts/coverage_baseline.json', 'scripts/mutation_baseline.json',
                                  'scripts/ty_baseline.json', 'scripts/execution_reach_baseline.json'])
def test_documents_tests_and_the_gates_own_records_need_no_new_run(passed, name):
    passed.write(name, 'x = 1\n')
    passed.commit()
    assert passed.gate('check').returncode == 0


def test_a_red_run_records_nothing(clone):
    clone.write('tests/test_two.py', 'def test_two():\n    assert False\n')
    ran = clone.gate('run', '--shards', '2')
    assert ran.returncode == 1 and 'RED' in ran.stdout and 'tests/test_two.py' in ran.stdout
    assert not clone.records.exists()


def test_a_file_that_passes_only_alone_passes_and_is_named(clone):
    """It fails in the first process that runs it and not in the second, as a test that is
    disturbed by its neighbours does."""
    clone.write('tests/test_two.py', 'from pathlib import Path\n\ndef test_two():\n'
                                     '    seen = Path("scratch/seen")\n    before = seen.exists()\n'
                                     '    seen.parent.mkdir(exist_ok=True)\n    seen.touch()\n    assert before\n')
    ran = clone.gate('run', '--shards', '2')
    assert ran.returncode == 0, ran.stdout + ran.stderr
    (entry,) = json.loads(clone.records.read_text()).values()
    assert entry['passed_only_alone'] == ['tests/test_two.py']


def test_a_process_that_dies_without_a_word_is_not_a_pass(clone):
    """Status 0 and no summary line: nothing says that any test ran."""
    clone.write('tests/test_two.py', 'import os\n\ndef test_two():\n    os._exit(0)\n')
    ran = clone.gate('run', '--shards', '2')
    assert ran.returncode == 1 and not clone.records.exists()


def test_code_that_changes_during_the_run_is_not_recorded(clone):
    clone.write('tests/test_two.py', 'from pathlib import Path\n\ndef test_two():\n'
                                     '    Path("trader/core.py").write_text("ANSWER = 3\\n")\n')
    ran = clone.gate('run', '--shards', '1')
    assert ran.returncode == 1 and 'NOT RECORDED' in ran.stdout and not clone.records.exists()


def test_a_damaged_record_is_not_a_pass(passed):
    passed.records.write_text('{"half')
    assert passed.gate('check').returncode == 1


# --- docker.sh --------------------------------------------------------------

@pytest.fixture
def deploy(clone):
    shutil.copyfile(ROOT / 'docker.sh', clone.path / 'docker.sh')
    clone.write('docker-compose.yml', 'services: {}\n')
    clone.commit()
    stubs = clone.path.parent / 'bin'
    stubs.mkdir()
    called = clone.path.parent / 'called'
    for name in ('docker', 'rsync'):
        (stubs / name).write_text(f'#!/bin/bash\necho "{name} $*" >> "{called}"\n'
                                  'case "$*" in *"ps -aqf"*) echo abc123;; esac\nexit 0\n')
        (stubs / name).chmod(0o755)

    def run(action, **env):
        called.unlink(missing_ok=True)
        done = subprocess.run(['/bin/bash', 'docker.sh', action], cwd=clone.path, capture_output=True, text=True, timeout=60,
                              env={**clone.env, 'PATH': f'{stubs}:{clone.env["PATH"]}', 'MMR_CONTAINER_RUNTIME': 'docker', **env})
        asked = called.read_text().splitlines() if called.exists() else []
        return done, [line for line in asked if line.startswith('rsync') or ' build ' in f'{line} ']
    return clone, run


DOORS = ['-b', '-s', '-a']


@pytest.mark.parametrize('door', DOORS + ['-g'])
def test_untested_code_goes_through_no_door(deploy, door):
    clone, run = deploy
    clone.records.write_text('{"another digest": {}}')
    done, moved = run(door)
    assert done.returncode == 1 and moved == [], done.stdout + done.stderr
    assert 'nothing was built, copied or stopped' in done.stdout


@pytest.mark.parametrize('door', DOORS)
def test_tested_code_goes_through(deploy, door):
    clone, run = deploy
    clone.records.write_text(json.dumps({clone.gate('digest').stdout.strip(): {'at': '2026-12-22', 'commit': 'c'}}))
    done, moved = run(door)
    assert done.returncode == 0 and len(moved) == 1, done.stdout + done.stderr


@pytest.mark.parametrize('door', DOORS)
def test_the_override_goes_through_and_says_so(deploy, door):
    clone, run = deploy
    clone.records.write_text('{"another digest": {}}')
    done, moved = run(door, MMR_DEPLOY_UNTESTED='1')
    assert done.returncode == 0 and len(moved) == 1 and 'MMR_DEPLOY_UNTESTED=1' in done.stdout


def test_a_first_build_in_a_new_clone_is_not_refused(deploy):
    _, run = deploy
    done, moved = run('-b')
    assert done.returncode == 0 and len(moved) == 1 and 'going on' in done.stdout
