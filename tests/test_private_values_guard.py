"""The guard that refuses the operator's private values in a commit, a commit
message and a push (scripts/private_values_guard.py; decision 130, BUG-442).

Everything here runs in a scratch repository with a scratch list of MADE-UP
values and a local file remote. No test reads the operator's own list: every
command is started with MMR_PRIVATE_VALUES_FILE and HOME pointing into the
test's temporary directory.
"""

from __future__ import annotations

import os
from pathlib import Path
import shutil
import subprocess
import sys

import pytest
import yaml


ROOT = Path(__file__).resolve().parents[1]

# Made-up values of the shapes the real ones have (the repository's agreed
# placeholders). They are the scratch list; nothing here is a real account.
LIVE, MASTER, PAPER = "U11111111", "U22222222", "DUM000001"
SCRATCH_LIST = (
    "# made-up values for the hook tests\n"      # list line 1
    f"{LIVE}\n"                                   # list line 2
    f"master account\t{MASTER}\n"                 # list line 3
    "\n"
    f"paper account\t{PAPER}\n"                   # list line 5
)
VALUES = (LIVE, MASTER, PAPER)
GUARD_HOOK_IDS = ("env-credentials-guard", "private-values-guard", "private-values-message")


class Repo:
    def __init__(self, path: Path, remote: Path, env: dict[str, str], values_file: Path):
        self.path, self.remote, self.env, self.values_file = path, remote, env, values_file

    def run(self, *args: str, input: str | None = None, check: bool = True,
            env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
        result = subprocess.run(
            args, cwd=self.path, env=env or self.env, input=input,
            capture_output=True, text=True, timeout=120, check=False,
        )
        if check:
            assert result.returncode == 0, result.stdout + result.stderr
        return result

    def git(self, *args: str, **kwargs) -> subprocess.CompletedProcess[str]:
        return self.run("git", *args, **kwargs)

    def write(self, name: str, contents: str | bytes) -> Path:
        path = self.path / name
        path.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(contents, bytes):
            path.write_bytes(contents)
        else:
            path.write_text(contents)
        return path

    def add(self, name: str, contents: str | bytes) -> None:
        self.write(name, contents)
        self.git("add", "--", name)

    def commit(self, message: str = "a clean change", *, check: bool = True):
        return self.git("commit", "--quiet", "-m", message, check=check)

    def head(self) -> str:
        return self.git("rev-parse", "HEAD").stdout.strip()

    def install(self) -> None:
        self.run(sys.executable, "scripts/install_git_hooks.py")

    def guard(self, mode: str, *args: str, input: str | None = None,
              env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
        return self.run(sys.executable, "scripts/private_values_guard.py", mode, *args,
                        input=input, check=False, env=env)

    def push_line(self, ref: str = "refs/heads/main") -> str:
        oid = self.git("rev-parse", ref).stdout.strip()
        return f"{ref} {oid} {ref} {'0' * len(oid)}\n"

    def remote_ref(self, ref: str) -> str | None:
        result = self.git("--git-dir", str(self.remote), "rev-parse", "--verify", ref, check=False)
        return result.stdout.strip() if result.returncode == 0 else None

    def without_list(self) -> dict[str, str]:
        """The same environment on a machine that has no list at all."""
        env = dict(self.env)
        del env["MMR_PRIVATE_VALUES_FILE"]   # HOME is the scratch home: no default list either
        return env


def _real_hooks() -> list[dict]:
    config = yaml.safe_load((ROOT / ".pre-commit-config.yaml").read_text())
    hooks = [hook for group in config["repos"] if group["repo"] == "local" for hook in group["hooks"]]
    return [hook for hook in hooks if hook["id"] in GUARD_HOOK_IDS]


@pytest.fixture
def repo(tmp_path: Path) -> Repo:
    home = tmp_path / "home"
    home.mkdir()
    values_file = tmp_path / "private" / "values.txt"
    values_file.parent.mkdir()
    values_file.write_text(SCRATCH_LIST)
    env = {
        key: value for key, value in os.environ.items()
        if not key.startswith(("GIT_", "PRE_COMMIT_")) and key != "SKIP"
    }
    env.update({
        "HOME": str(home),
        "MMR_PRIVATE_VALUES_FILE": str(values_file),
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_ALLOW_PROTOCOL": "file",
        "PRE_COMMIT_HOME": str(tmp_path / "hook-cache"),
        "PATH": str(Path(sys.executable).parent) + os.pathsep + env.get("PATH", ""),
    })
    path, remote = tmp_path / "work", tmp_path / "remote.git"
    path.mkdir()
    fixture = Repo(path, remote, env, values_file)
    fixture.git("init", "--quiet", "--initial-branch=main")
    fixture.git("config", "user.name", "Hook Test")
    fixture.git("config", "user.email", "hook-test@example.invalid")
    fixture.git("config", "commit.gpgsign", "false")
    fixture.git("config", "tag.gpgsign", "false")
    fixture.git("init", "--bare", "--quiet", "--initial-branch=main", str(remote))
    fixture.git("remote", "add", "origin", str(remote))
    for name in ("env_guard.py", "install_git_hooks.py", "private_values_guard.py"):
        destination = path / "scripts" / name
        destination.parent.mkdir(exist_ok=True)
        shutil.copyfile(ROOT / "scripts" / name, destination)
    # The repository's own entries for the three guards, at their own stages.
    fixture.write(".pre-commit-config.yaml",
                  yaml.safe_dump({"repos": [{"repo": "local", "hooks": _real_hooks()}]}))
    fixture.write("README.md", "Synthetic repository for local hook tests.\n")
    fixture.git("add", ".")
    fixture.commit("initial safe fixture")
    return fixture


def said(result: subprocess.CompletedProcess[str]) -> str:
    return result.stdout + result.stderr


def assert_refused(result: subprocess.CompletedProcess[str], *named: str) -> None:
    assert result.returncode != 0, said(result)
    assert "Blocked: a value on the local private list" in said(result)
    for text in named:
        assert text in said(result)
    assert_no_value_printed(result)


def assert_no_value_printed(result: subprocess.CompletedProcess[str]) -> None:
    for value in VALUES:
        assert value.lower() not in said(result).lower()


def assert_not_armed(result: subprocess.CompletedProcess[str]) -> None:
    assert result.returncode == 0, said(result)
    assert "NOT ARMED" in said(result)
    assert "Nothing was checked" in said(result)


# --------------------------------------------------------------------------
# the repository's wiring
# --------------------------------------------------------------------------

def test_the_repository_runs_the_guard_at_commit_and_at_commit_message_time():
    hooks = {hook["id"]: hook for hook in _real_hooks()}
    staged, message = hooks["private-values-guard"], hooks["private-values-message"]
    assert staged["entry"] == "python3 scripts/private_values_guard.py staged"
    assert staged["stages"] == ["pre-commit"]
    assert staged["always_run"] is True and staged["pass_filenames"] is False
    assert message["entry"] == "python3 scripts/private_values_guard.py message"
    assert message["stages"] == ["commit-msg"]
    assert message["always_run"] is True
    # "not armed" has to be SEEN: pre-commit hides what a passing hook prints
    # unless the hook is verbose.
    assert staged["verbose"] is True and message["verbose"] is True
    config = yaml.safe_load((ROOT / ".pre-commit-config.yaml").read_text())
    assert "commit-msg" in config["default_install_hook_types"]


def test_the_suite_never_points_the_guard_at_the_operators_own_list():
    configured = os.environ["MMR_PRIVATE_VALUES_FILE"]
    assert not os.path.exists(configured)
    assert Path(configured).parent != Path("~/.config/mmr-private").expanduser()


# --------------------------------------------------------------------------
# a staged change
# --------------------------------------------------------------------------

@pytest.mark.parametrize("value, list_line", [(LIVE, 2), (MASTER, 3), (PAPER, 5)])
def test_a_staged_line_holding_a_listed_value_is_refused_and_the_value_is_not_printed(
        repo, value, list_line):
    repo.add("tests/test_fixture.py", f"first = 1\nACCOUNT = '{value}'\n")
    assert_refused(repo.guard("staged"), "tests/test_fixture.py:2", f"(list line {list_line})",
                   "the staged change")


def test_the_same_staged_change_without_the_value_passes_silently(repo):
    repo.add("tests/test_fixture.py", "first = 1\nACCOUNT = 'U00000000'\n")
    result = repo.guard("staged")
    assert result.returncode == 0 and said(result) == ""


def test_a_value_is_found_whatever_its_case_and_inside_a_file_git_calls_binary(repo):
    repo.add("notes.txt", f"account {PAPER.lower()} was used\n")
    assert_refused(repo.guard("staged"), "notes.txt:1", "(list line 5)")
    repo.git("rm", "--quiet", "--cached", "notes.txt")
    repo.add("blob.bin", b"\x00\x01\x02" + LIVE.encode() + b"\x00\xff\n")
    assert_refused(repo.guard("staged"), "blob.bin", "(list line 2)")


def test_a_path_that_holds_a_listed_value_is_refused(repo):
    repo.add(f"exports/{LIVE}/statement.csv", "date,amount\n")
    assert_refused(repo.guard("staged"), "(in the path)", "(list line 2)")


def test_the_commit_that_takes_a_value_out_is_not_refused_for_the_line_it_removes(repo):
    """Only ADDED lines count - otherwise the replacement commit could never be
    made. Lines that already hold a value and are left alone do not count either."""
    repo.values_file.write_text("")                      # the tree as it was before the guard
    repo.add("tests/test_old.py", f"A = '{LIVE}'\nB = '{MASTER}'\nC = 3\n")
    repo.commit("an old fixture")
    repo.values_file.write_text(SCRATCH_LIST)
    repo.add("tests/test_old.py", f"A = 'U00000000'\nB = '{MASTER}'\nC = 4\n")
    result = repo.guard("staged")
    assert result.returncode == 0, said(result)
    # ... and a line that is rewritten WITH the value still in it is an added line.
    repo.add("tests/test_old.py", f"A = 'U00000000'\nB = '{MASTER}'  # the master account\nC = 4\n")
    assert_refused(repo.guard("staged"), "tests/test_old.py:2", "(list line 3)")


def test_the_installed_commit_hook_refuses_the_commit_and_keeps_the_work(repo):
    repo.install()
    before = repo.head()
    repo.add("tests/test_fixture.py", f"ACCOUNT = '{PAPER}'\n")
    assert_refused(repo.commit("add a fixture", check=False), "tests/test_fixture.py:1")
    assert repo.head() == before
    assert (repo.path / "tests/test_fixture.py").read_text() == f"ACCOUNT = '{PAPER}'\n"
    repo.add("tests/test_fixture.py", "ACCOUNT = 'DU0000000'\n")
    repo.commit("add a fixture")
    assert repo.head() != before


# --------------------------------------------------------------------------
# a commit message
# --------------------------------------------------------------------------

def test_a_commit_message_holding_a_listed_value_is_refused(repo):
    message = repo.write("MESSAGE", f"fix the account check\n\nSeen on {LIVE} this morning.\n")
    assert_refused(repo.guard("message", str(message)), "the commit message", "(list line 2)")
    message.write_text("fix the account check\n\nSeen on the live sub-account this morning.\n")
    result = repo.guard("message", str(message))
    assert result.returncode == 0 and said(result) == ""


def test_the_installed_message_hook_refuses_the_commit_and_passes_the_same_without_the_value(repo):
    repo.install()
    before = repo.head()
    repo.add("notes.txt", "a clean file\n")
    assert_refused(repo.commit(f"tested against {MASTER}", check=False), "the commit message")
    assert repo.head() == before
    repo.commit("tested against the master account")
    assert repo.head() != before


def test_the_diff_git_appends_to_a_verbose_commit_is_not_part_of_the_message(repo):
    """`git commit -v` shows the diff below a scissors line and cuts it off again.
    The replacement commit's REMOVED lines are there."""
    scissors = "# ------------------------ >8 ------------------------\n"
    below = f"diff --git a/t.py b/t.py\n-A = '{LIVE}'\n+A = 'U00000000'\n"
    message = repo.write("MESSAGE", "replace the fixture numbers\n" + scissors + below)
    assert repo.guard("message", str(message)).returncode == 0
    message.write_text(f"replace {LIVE}\n" + scissors + below)
    assert_refused(repo.guard("message", str(message)), "the commit message")


# --------------------------------------------------------------------------
# a push
# --------------------------------------------------------------------------

def _commit_before_the_guard(repo: Repo, name: str, contents: str, message: str) -> str:
    """A commit made while the list was empty: history from before the guard."""
    repo.values_file.write_text("")
    repo.add(name, contents)
    repo.commit(message)
    repo.values_file.write_text(SCRATCH_LIST)
    return repo.head()


def test_a_push_of_clean_history_goes_through_the_installed_hook(repo):
    repo.install()
    repo.add("notes.txt", "a clean file\n")
    repo.commit()
    pushed = repo.git("push", "origin", "main")
    assert "NOT ARMED" not in said(pushed) and "Blocked" not in said(pushed)
    assert repo.remote_ref("refs/heads/main") == repo.head()


def test_a_pushed_ref_whose_history_holds_a_value_in_a_file_is_refused_even_after_it_was_removed(repo):
    added = _commit_before_the_guard(repo, "tests/test_old.py", f"A = '{LIVE}'\n", "an old fixture")
    repo.add("tests/test_old.py", "A = 'U00000000'\n")
    repo.commit("replace the fixture number")
    assert LIVE not in repo.git("grep", "-c", LIVE, check=False).stdout     # gone at the tip
    assert_refused(repo.guard("pre-push", "origin", str(repo.remote), input=repo.push_line()),
                   f"commit {added[:12]}: tests/test_old.py:1", "(list line 2)",
                   "Removing it at the branch tip is not enough")
    repo.install()
    assert_refused(repo.git("push", "origin", "main", check=False), f"commit {added[:12]}")
    assert repo.remote_ref("refs/heads/main") is None


def test_a_pushed_ref_whose_history_holds_a_value_in_a_commit_message_is_refused(repo):
    named = _commit_before_the_guard(repo, "notes.txt", "a clean file\n", f"checked on {PAPER}")
    repo.add("notes.txt", "a clean file, changed\n")
    repo.commit("a later clean commit")
    assert_refused(repo.guard("pre-push", "origin", str(repo.remote), input=repo.push_line()),
                   f"commit {named[:12]}: its message or author fields", "(list line 5)")
    repo.install()
    assert_refused(repo.git("push", "origin", "main", check=False))
    assert repo.remote_ref("refs/heads/main") is None


def test_every_pushed_ref_is_read_when_the_first_is_clean(repo):
    clean = repo.head()
    _commit_before_the_guard(repo, "tests/test_old.py", f"A = '{MASTER}'\n", "an old fixture")
    repo.git("branch", "a-clean", clean)
    repo.git("branch", "z-holds-a-value", "main")
    repo.git("reset", "--quiet", "--hard", clean)
    updates = repo.push_line("refs/heads/a-clean") + repo.push_line("refs/heads/z-holds-a-value")
    assert_refused(repo.guard("pre-push", "origin", str(repo.remote), input=updates), "(list line 3)")
    assert repo.guard("pre-push", "origin", str(repo.remote),
                      input=repo.push_line("refs/heads/a-clean")).returncode == 0
    repo.install()
    assert_refused(repo.git("push", "origin", "a-clean:a-clean", "z-holds-a-value:z-holds-a-value",
                            check=False))
    assert repo.remote_ref("refs/heads/a-clean") is None
    assert repo.remote_ref("refs/heads/z-holds-a-value") is None


def test_an_annotated_tags_own_message_is_read(repo):
    repo.git("tag", "--annotate", "release", "--message", f"released from {LIVE}")
    assert_refused(repo.guard("pre-push", "origin", str(repo.remote),
                              input=repo.push_line("refs/tags/release")),
                   "tag object", "(list line 2)")


def test_deleting_a_remote_ref_sends_nothing_and_is_allowed(repo):
    oid = repo.head()
    line = f"(delete) {'0' * len(oid)} refs/heads/old {oid}\n"
    assert repo.guard("pre-push", "origin", str(repo.remote), input=line).returncode == 0


@pytest.mark.parametrize("update", [
    "not a ref update\n",
    "refs/heads/main invalid refs/heads/main " + "0" * 40 + "\n",
    "refs/heads/main " + "f" * 40 + " refs/heads/main " + "0" * 40 + "\n",
])
def test_a_push_that_cannot_be_read_is_refused(repo, update):
    result = repo.guard("pre-push", "origin", str(repo.remote), input=update)
    assert result.returncode != 0
    assert "Private-values guard failed" in said(result)


# --------------------------------------------------------------------------
# no list, and a list that cannot be used
# --------------------------------------------------------------------------

def test_with_no_local_list_every_check_says_that_it_is_not_armed_and_refuses_nothing(repo):
    env = repo.without_list()
    repo.add("tests/test_fixture.py", f"ACCOUNT = '{LIVE}'\n")
    assert_not_armed(repo.guard("staged", env=env))
    assert "~/.config/mmr-private/account_numbers.txt" in said(repo.guard("staged", env=env))
    message = repo.write("MESSAGE", f"seen on {LIVE}\n")
    assert_not_armed(repo.guard("message", str(message), env=env))
    assert_not_armed(repo.guard("pre-push", "origin", str(repo.remote),
                                input=repo.push_line(), env=env))
    # A named list that is not there is the same statement, with its name.
    env["MMR_PRIVATE_VALUES_FILE"] = str(repo.path.parent / "nowhere.txt")
    assert_not_armed(repo.guard("staged", env=env))
    assert "nowhere.txt" in said(repo.guard("staged", env=env))


def test_with_no_local_list_the_installed_hooks_say_so_and_the_commit_and_push_go_through(repo):
    repo.install()
    env = repo.without_list()
    repo.add("tests/test_fixture.py", f"ACCOUNT = '{LIVE}'\n")
    committed = repo.git("commit", "-m", f"seen on {LIVE}", env=env)
    assert said(committed).count("NOT ARMED") == 2          # the staged change, the message
    pushed = repo.git("push", "origin", "main", env=env)
    assert "NOT ARMED" in said(pushed)
    assert repo.remote_ref("refs/heads/main") == repo.head()


def test_a_list_with_no_entry_is_not_armed_and_says_so(repo):
    repo.values_file.write_text("# nothing yet\n\n")
    repo.add("tests/test_fixture.py", f"ACCOUNT = '{LIVE}'\n")
    result = repo.guard("staged")
    assert_not_armed(result)
    assert "holds no value" in said(result)


@pytest.mark.parametrize("mode", ["staged", "message", "pre-push"])
def test_a_list_that_cannot_be_used_refuses_instead_of_checking_nothing(repo, mode):
    message = repo.write("MESSAGE", "a clean message\n")
    arguments = {"staged": (), "message": (str(message),), "pre-push": ("origin", str(repo.remote))}[mode]
    stdin = repo.push_line() if mode == "pre-push" else None

    repo.values_file.write_text(f"{LIVE}\nlabel\t1234\n")           # too short to search for
    short = repo.guard(mode, *arguments, input=stdin)
    assert short.returncode != 0
    assert "line 2 of the local list" in said(short) and "shorter than 6" in said(short)
    assert "1234" not in said(short).replace("line 2", "")

    repo.values_file.unlink()
    repo.values_file.mkdir()                                         # there, and not readable
    unreadable = repo.guard(mode, *arguments, input=stdin)
    assert unreadable.returncode != 0
    assert "could not be read" in said(unreadable)
    assert "NOT ARMED" not in said(unreadable)


# --------------------------------------------------------------------------
# the push hook reaches the guard through the dotenv guard
# --------------------------------------------------------------------------

def test_a_checkout_without_the_guard_script_says_not_armed_at_push_time(repo):
    """git runs one pre-push hook and it names scripts/env_guard.py; a checkout
    from before the guard existed has no second script to hand the push to."""
    _commit_before_the_guard(repo, "tests/test_old.py", f"A = '{LIVE}'\n", "an old fixture")
    (repo.path / "scripts/private_values_guard.py").unlink()
    result = repo.run(sys.executable, "scripts/env_guard.py", "pre-push", "origin", str(repo.remote),
                      input=repo.push_line(), check=False)
    assert result.returncode == 0, said(result)
    assert "NOT ARMED" in said(result) and "private_values_guard.py is not in this checkout" in said(result)


def test_a_push_the_dotenv_guard_refuses_is_still_refused_for_its_own_reason(repo):
    repo.write(".env", "SYNTHETIC=1\n")
    repo.git("add", "--force", "--", ".env")
    repo.commit("a dotenv path")
    result = repo.run(sys.executable, "scripts/env_guard.py", "pre-push", "origin", str(repo.remote),
                      input=repo.push_line(), check=False)
    assert result.returncode != 0
    assert ".env credentials must not be committed or pushed" in said(result)
