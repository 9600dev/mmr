"""Nothing tracked still tells a reader to run the launcher under its old name.

The services' launcher was a script at the repository root until 2026-12-20. It looked like
the thing to run first and was not; it is scripts/start_services.sh now, behind ./run.sh, and
nothing is left at the root under the old name. A message, a comment or a document that still
gave the old command would send its reader to a file that is not there.

WHAT IS STATED

    1. No tracked file gives the old command (dot, slash, the old name).
    2. The old name itself is written in three places only, each a sentence that says what
       the launcher WAS: CLAUDE.md where the build commands are, the README where the
       launcher is introduced, and the launcher's own header.
    3. The old script is not at the root; the launcher and the front door are where the
       documents say, and executable.
    4. The launcher's run-directory file names kept their prefix (they are read by a running
       stack across an upgrade): only the script moved.

NOT LOOKED AT, on purpose: tests/invariants/ (the specification is the owner's; its docstrings
name the old file) and the dated records (docs/AUDIT_*, docs/REMEDIATION_*,
docs/ARCHITECTURE_REVIEW_*, docs/RESEARCH_LOG.md), which say what was so on their date.
"""
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
OLD_NAME = 'start_mmr' + '.sh'                      # written in two halves: this file is tracked too
OLD_COMMAND = './' + OLD_NAME
# The old name as a word: `start_mmr.shutdown` (the launcher's shutdown flag) is not it.
OLD_NAME_AS_A_WORD = re.compile(re.escape(OLD_NAME) + r'(?![A-Za-z0-9_])')
THE_SPECIFICATION = 'tests/invariants/'
DATED_RECORDS = ('docs/AUDIT_', 'docs/REMEDIATION_', 'docs/ARCHITECTURE_REVIEW_', 'docs/RESEARCH_LOG.md')
#: file -> how many lines may name the old script, each saying when it stopped being that.
SAYS_WHAT_IT_WAS = {'CLAUDE.md': 1, 'README.md': 1, 'scripts/start_services.sh': 1}
UNTIL = 'until 2026-12-20'


def tracked_files():
    if shutil.which('git') is None or not (ROOT / '.git').exists():
        pytest.skip('not a git checkout: the tracked files cannot be listed')
    listed = subprocess.run(['git', 'ls-files', '-z'], cwd=ROOT, capture_output=True, check=True).stdout
    names = [name for name in listed.decode().split('\0') if name]
    assert len(names) > 500, 'git listed implausibly few files'
    return [name for name in names
            if not name.startswith(THE_SPECIFICATION) and not name.startswith(DATED_RECORDS)]


def lines_naming_the_old_script():
    """(file, line number, line) of every line, of every file looked at, that names it."""
    found = []
    for name in tracked_files():
        path = ROOT / name
        if not path.is_file():                      # removed in the working tree, not yet committed
            continue
        data = path.read_bytes()
        if OLD_NAME.encode() not in data:
            continue
        for number, line in enumerate(data.decode('utf-8', errors='replace').splitlines(), start=1):
            if OLD_NAME_AS_A_WORD.search(line):
                found.append((name, number, line))
    return found


def test_no_tracked_file_gives_the_old_command():
    gives_it = [f'{name}:{number}' for name, number, line in lines_naming_the_old_script() if OLD_COMMAND in line]
    assert gives_it == [], f'these still tell a reader to run {OLD_COMMAND}: {gives_it}'


def test_the_old_name_is_written_only_where_it_says_what_the_launcher_was():
    found = lines_naming_the_old_script()
    per_file = {}
    for name, number, line in found:
        per_file.setdefault(name, []).append((number, line))
    assert {name: len(lines) for name, lines in per_file.items()} == SAYS_WHAT_IT_WAS, {
        name: [number for number, _ in lines] for name, lines in per_file.items()}
    text = {name: (ROOT / name).read_text() for name in SAYS_WHAT_IT_WAS}
    for name, lines in per_file.items():
        for number, line in lines:
            # the sentence may run over the line in a script's comment block: read on a little
            here = text[name].split('\n')[number - 1:number + 2]
            sentence = ' '.join(part.lstrip('#').strip() for part in here)
            assert UNTIL in sentence, f'{name}:{number} names the old script without saying when it stopped being that'


def test_the_script_moved_and_nothing_is_left_at_the_root():
    assert not (ROOT / OLD_NAME).exists()
    for script in ('run.sh', 'scripts/start_services.sh', 'docker.sh'):
        assert (ROOT / script).is_file() and os.access(ROOT / script, os.X_OK), script
    entrypoint = (ROOT / 'scripts' / 'docker-entrypoint.sh').read_text()
    assert entrypoint.rstrip().endswith('exec /home/trader/mmr/scripts/start_services.sh')


def test_the_run_directory_keeps_its_file_names():
    launcher = (ROOT / 'scripts' / 'start_services.sh').read_text()
    assert 'SHUTDOWN_FLAG="$RUN_DIR/start_mmr.shutdown"' in launcher
    assert 'RUN_DIR="$HOME/.local/share/mmr/run"' in launcher
    assert 'echo "$child" > "$RUN_DIR/$name.pid"' in launcher and '"$RUN_DIR/$name.breaker"' in launcher
