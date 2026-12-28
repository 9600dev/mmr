import asyncio
import concurrent.futures
import json
import os
import math
import re
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple, Union


def _three_directories_up(helper_file: str) -> Path:
    """Three directories up from a helper file: what the root was, wherever the
    file lay, until 2026-12-13. `.parent` cannot raise - the top of the
    filesystem is its own parent - where `.parents[3]` does for a file with
    fewer than four directories above it (/opt/mmr_helpers.py,
    ~/mmr_helpers.py). This runs while the module is imported: if it raised,
    no helper would exist at all."""
    return Path(helper_file).resolve().parent.parent.parent


def _repository_root(helper_file: str) -> str:
    """Where the repository is, for a helper file at ``helper_file``: the
    project `uv run` is pointed at and, in container mode, the prefix that is
    rewritten to the container's checkout.

    This file is <repo>/skills/mmr-skill/scripts/mmr_helpers.py, so the repository
    is FOUR directories up. From the day the skills moved under skills/ until
    2026-12-13 the root was three up, <repo>/skills: `uv run --project` still
    found pyproject.toml by walking up, but container-mode path translation was
    wrong.

    Four up is taken only where `uv`, pointed at three up, already ran four
    up's project:

    * four up IS the repository: it holds the project file and the CLI every
      helper starts; and
    * three up is not a project by itself: it holds no pyproject.toml. Where it
      does, `uv` used THAT file and went no further (measured with uv 0.13.14,
      whatever the file contains), so pointing it at four up would run another
      environment.

    Everywhere else the root is what it was, three up - and with it the command
    a copy of this file starts. Each part was found by asking such a copy to
    close a position:

    * nothing here may raise (see _three_directories_up). `os.path.isfile`
      answers False where `Path.is_file()` raises (a directory that may not be
      searched).
    * for a copy two directories below a checkout's root - where this file was
      before the move, <repo>/mmr-skill/scripts/ - four up is the directory
      ABOVE the checkout: `uv` finds no project there and, with no environment
      active, no `trader`. Three up is the checkout.
    * the directory above a checkout can be a checkout too (a second checkout
      kept directly inside the first). For that copy three up is the INNER one,
      and so is the root: the outer one may have no environment at all, and is
      another tree in any case.
    """
    three_up = _three_directories_up(helper_file)
    four_up = three_up.parent
    if (not os.path.isfile(three_up / "pyproject.toml")
            and os.path.isfile(four_up / "pyproject.toml")
            and os.path.isfile(four_up / "trader" / "mmr_cli.py")):
        return str(four_up)
    return str(three_up)


_MMR_ROOT = _repository_root(__file__)
# uv run --project handles dep resolution without a local .venv.
_UV_PREFIX = ["uv", "run", "--project", _MMR_ROOT]
# The directory every command is started in (on the host: the child's working
# directory; in container mode only the docker client's - the command itself
# runs under `-w`). It is three directories up from this file, <repo>/skills,
# as it has been since the skills moved - NOT the repository root, although
# that is where it belongs: on the host `strategies create` writes
# <repo>/skills/strategies/<name>.py, and a relative argument is read against
# skills/. Moving it is the host half of BUG-102 and is the owner's to decide,
# because everything the child reads against its working directory moves with
# it - and that includes a relative path in the session's ENVIRONMENT. Measured
# through the real stack (2026-12-14, 100 held, a stop working): with a
# TRADER_CONFIG written against this directory (../<dir>/trader.yaml)
# `cancel-all` and `close` work from here; started in the repository root they
# end in "configuration_file is not found", nothing cancelled and nothing sent.
# For a path written against the repository root it is the other way round.
# Until that is decided an exit is started where it always was.
_STARTED_IN = str(_three_directories_up(__file__))

# ---------------------------------------------------------------------------
# Host vs container routing (2026-09-14).
#
# trader.yaml has ONE duckdb_path, but docker-compose overlays the data dir
# with the `mmr_db_data` named volume, so the same path string is a DIFFERENT
# FILE on the host than inside the container. `docker.sh up()` drops a
# `.db_in_container_volume` marker next to the host-side stub, and
# DuckDBConnection refuses to open a DB beside that marker
# (ShadowedDatabaseError) — which is what every DuckDB-backed helper here
# (propose / proposals / approve, backtest*, sweep*, universe*, group*, data*,
# strategy_deploy) returned when run from the host, while the RPC-backed ones
# (status, portfolio, orders) kept working and hid the problem.
#
# So: when the marker is present AND the mmr container is running, execute
# the CLI *inside the container* via `docker exec`. Overrides:
#   MMR_SKILL_EXEC=host|container|auto   (default auto)
#   MMR_CONTAINER=<name>                 (default mmr-mmr-1)
# MMR_ALLOW_HOST_DB=1 also forces host mode (you deliberately want a host DB).
# In container mode, host absolute paths under the repo root or $HOME are
# rewritten to their container equivalents, and MMR_* env vars are forwarded
# by NAME (`docker exec -e NAME` copies the value without putting it in argv).
# The container has its OWN copy of the repo: run `./docker.sh -s` after
# editing a strategy before backtesting/gauntleting it in container mode.
# ---------------------------------------------------------------------------
_CONTAINER = os.environ.get("MMR_CONTAINER", "mmr-mmr-1")
_CONTAINER_ROOT = "/home/trader/mmr"
_CONTAINER_HOME = "/home/trader"
_DB_MARKER = Path.home() / ".local" / "share" / "mmr" / "data" / ".db_in_container_volume"
_ENV_FORWARD_SKIP = {"MMR_SKILL_EXEC", "MMR_CONTAINER", "MMR_LOG_DIR", "MMR_ALLOW_HOST_DB"}
_exec_mode_cache: Optional[str] = None
# When auto mode lands on 'host' only because the container was NOT running,
# that answer goes stale the moment the stack comes up. It is re-probed after
# this many seconds instead of being cached for the life of the process.
_HOST_FALLBACK_TTL_S = 30.0
_exec_mode_host_fallback_at: Optional[float] = None


def _container_running() -> bool:
    try:
        r = subprocess.run(
            ["docker", "inspect", "-f", "{{.State.Running}}", _CONTAINER],
            capture_output=True, text=True, timeout=10,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return r.returncode == 0 and r.stdout.strip() == "true"


def _exec_mode() -> str:
    """'host' or 'container'; see the block above.

    A forced mode, MMR_ALLOW_HOST_DB, a container decision and a host decision
    with no DB marker are all stable and cached for the process. A host
    decision made only because the container was not running is NOT: in a
    long-lived session (an llmvm REPL) the stack is often started after the
    first helper call, and caching that answer sent every DuckDB-backed helper
    to the empty host stub for the rest of the session (found 2026-09-29:
    exec_mode() reported container_running=True next to mode='host'). It is
    re-probed once `_HOST_FALLBACK_TTL_S` has passed.
    """
    global _exec_mode_cache, _exec_mode_host_fallback_at
    if (_exec_mode_cache == "host" and _exec_mode_host_fallback_at is not None
            and time.monotonic() - _exec_mode_host_fallback_at >= _HOST_FALLBACK_TTL_S):
        _exec_mode_cache = None
    if _exec_mode_cache is None:
        _exec_mode_host_fallback_at = None
        forced = os.environ.get("MMR_SKILL_EXEC", "auto").strip().lower()
        if forced in ("host", "container"):
            _exec_mode_cache = forced
        elif os.environ.get("MMR_ALLOW_HOST_DB") == "1":
            _exec_mode_cache = "host"
        elif _DB_MARKER.exists() and _container_running():
            _exec_mode_cache = "container"
        else:
            _exec_mode_cache = "host"
            if _DB_MARKER.exists():
                # marker present, container down: provisional, re-probe later
                _exec_mode_host_fallback_at = time.monotonic()
    return _exec_mode_cache


def _py_prefix() -> List[str]:
    """Command prefix that lands us in the mmr venv: `uv run --project` on the
    host, or `docker exec ... <container>` where bare `python` IS the venv.
    Call sites append `["python", "-m", "trader.mmr_cli", ...]` etc."""
    if _exec_mode() != "container":
        return list(_UV_PREFIX)
    cmd = ["docker", "exec", "-i", "-w", _CONTAINER_ROOT,
           "-e", "NO_COLOR=1", "-e", "PYTHONDONTWRITEBYTECODE=1"]
    for name in sorted(os.environ):
        if name.startswith("MMR_") and name not in _ENV_FORWARD_SKIP:
            cmd += ["-e", name]
    return cmd + [_CONTAINER]


def _translate_paths(cmd: List[str]) -> List[str]:
    """Rewrite host absolute paths (repo root, $HOME) to container paths.

    An argument is under the repository when it IS the root or goes on from it
    after a path separator. `<root>-verify/x` only starts with the same text: it
    is a sibling, and is translated as whatever else it is (a path under $HOME,
    or nothing)."""
    home = str(Path.home())
    out: List[str] = []
    for a in cmd:
        if a == _MMR_ROOT or a.startswith(_MMR_ROOT + "/"):
            a = _CONTAINER_ROOT + a[len(_MMR_ROOT):]
        elif a.startswith(home + "/"):
            a = _CONTAINER_HOME + a[len(home):]
        out.append(a)
    return out

# Bounded-parallel slots for concurrent subprocess launches. DuckDB retries
# lock contention at the storage layer, so N parallel `mmr backtest` calls
# are safe; the cap just prevents fork-bombing on big batches.
_CLI_SLOTS = asyncio.Semaphore(16)

_ANSI_RE = re.compile(r'\x1b\[[0-9;]*[a-zA-Z]')


def _child_env() -> Dict[str, str]:
    """The environment of a command a helper starts: this process's own AS IT IS
    WHEN THE HELPER IS CALLED, and the two constants.

    There is no copy taken when this module is loaded (there was until
    2026-12-15, BUG-101). _py_prefix() names the session's MMR_* variables for
    `docker exec -e` from the environment at the call, and docker copies each
    value from the environment its client is started with: with a copy from the
    import, a role set after the skill was loaded (an llmvm session loads the
    skill first and is told its role later) was named and not delivered, and the
    command ran as operator - on the host as well, where the child simply
    inherits. Names and values are now from the same environment, in both modes.

    Every command a helper starts takes its environment from here; a helper with
    a `subprocess` call of its own does too.

    It follows that the role is judged as it is at the call: one removed or
    relaxed inside this process after the skill was loaded no longer binds, and
    an approver key set here after load reaches the CLI (the owner's decision 13,
    2026-12-13). The role is a rail for a cooperating loop; the control is the
    key and the notional tier."""
    return {**os.environ, "PYTHONDONTWRITEBYTECODE": "1", "NO_COLOR": "1"}


def _dockers_own_words(cmd: List[str]) -> int:
    """How many words at the start of a command are docker's own: `docker exec`,
    its options and the container's name, as _py_prefix() builds them. 0 for a
    command that is not `docker exec`.

    They are not arguments of the host, whatever they say, and are never
    translated: `-w /home/trader/mmr` names the CONTAINER's checkout, also on a
    host that has a directory of that name or keeps its checkout in one above
    it. Until 2026-12-14 the whole line went through _translate_paths. With the
    repository for a root (BUG-102) that made `-w /home/trader/mmr/mmr` of it on
    a host whose checkout is /home/trader, docker starts nothing in a directory
    the container does not have, and `close` and `cancel-all` ended there with
    every other command.

    The name is looked for after `docker exec`: a container may be called
    `docker` or `exec`. Should it be called like a word in between - a
    forwarded variable's name - it is found there, and nothing from there to
    the name is a path."""
    if cmd[:2] == ["docker", "exec"] and _CONTAINER in cmd[2:]:
        return cmd.index(_CONTAINER, 2) + 1
    return 0


def _invoke(cmd: List[str], timeout: Optional[int], start: Optional[Callable[[List[str]], Any]] = None) -> Any:
    """Run a subprocess; caller handles TimeoutExpired.

    With ``start`` (_run_cli_to_completion: a command the helper must not end)
    the line - translated here, in the one place a line is translated - is
    handed to it instead, and what it returns is returned.

    The command gets an empty standard input. It used to inherit this process's
    own: `docker exec -i` reads all of it into the container, and a question the
    command asks (`universe delete`) was answered by the agent's next line."""
    mark = ""
    if _exec_mode() == "container":
        own = _dockers_own_words(cmd)
        words = cmd[own:]
        if own and start is None and _may_be_ended(words):
            mark = uuid.uuid4().hex
            cmd = [*cmd[:own - 1], "-e", f"{_MARK}={mark}", *cmd[own - 1:]]
            own += 2
        cmd = [*cmd[:own], *_translate_paths(words)]
    if start is not None:
        return start(cmd)
    try:
        return subprocess.run(
            cmd, stdin=subprocess.DEVNULL, capture_output=True, text=True,
            cwd=_STARTED_IN, timeout=timeout, env=_child_env(),
        )
    except subprocess.TimeoutExpired:
        if mark:
            _end_in_the_container(mark)
        raise


# On a timeout only the docker CLIENT is ended; what it started in the container
# runs on beside trader_service, and a repeated backtest adds another. Such a
# command is started with a mark in its environment, which the processes it
# starts inherit, and everything that carries the mark is ended: SIGINT, on which
# a sweep closes its record, and SIGKILL for what is left ten seconds later.
#
# ONLY the backtests, which can run for hours, and the screens that never end by
# themselves: never an order, a cancel, an approval, a close, a liquidation, a
# resize, or anything else that changes something. What is not named here runs
# to its end (a plain read does within the SDK's own budgets).
_MARK = "MMR_HELPER_COMMAND"
_ENDED_ON_TIMEOUT = frozenset({
    ("backtest", None), ("bt", None), ("bt-sweep", None), ("walk-forward", None), ("sweep", "run"),
    ("strategies", "backtest"), ("watch", None), ("w", None), ("listen", None), ("stream", None), ("sweep", "watch")})
_END_WHAT_IS_MARKED = r"""
marked() {
    for p in "$2"/[0-9]*; do
        tr '\0' '\n' < "$p/environ" 2>/dev/null | grep -qxF -- "$1" && echo "${p##*/}"
    done
}
kill -INT $(marked "$1" "$2") 2>/dev/null
for i in 1 2 3 4 5 6 7 8 9 10; do sleep 1; [ -z "$(marked "$1" "$2")" ] && exit 0; done
kill -KILL $(marked "$1" "$2") 2>/dev/null
"""


def _may_be_ended(words: List[str]) -> bool:
    return words[:3] == ["python", "-m", "trader.mmr_cli"] and _command_words(words[3:]) in _ENDED_ON_TIMEOUT


def _end_in_the_container(mark: str) -> None:
    """Asked of docker and not waited for (`-d`); what docker cannot do is left as it was."""
    try:
        subprocess.run(["docker", "exec", "-d", _CONTAINER, "sh", "-c", _END_WHAT_IS_MARKED, "sh",
                        f"{_MARK}={mark}", "/proc"],
                       stdin=subprocess.DEVNULL, capture_output=True, timeout=10, env=_child_env())
    except (OSError, subprocess.TimeoutExpired):
        pass


# ---------------------------------------------------------------------------
# What a command is, for the one moment a helper has to know it: when the
# budget the helper gave the command runs out. (BUG-75)
#
# A helper's budget decides when the helper stops waiting and what it reports,
# nothing else: a request that is with trader_service by then is carried out
# whether or not its client is still alive. Until 2026-12-15 every expiry was
# answered "trader_service may be unresponsive (check IB Gateway
# connectivity)" - a cause the helper cannot know, silent about the order that
# may be live - and an agent told that tries again: a second order.
#
# So a command that CHANGES something and outlives its budget is answered
# UNKNOWN, worded for what the command does, and a read is answered as it
# always was. Which is which is this table: every command and sub-action of
# the CLI's parser by name, aliases included
# (tests/test_helper_command_classes.py holds it to build_parser() in both
# directions). A command the table has never heard of is state-changing.
# ---------------------------------------------------------------------------
_READ = "read"          # changes nothing: repeating it is harmless
_ORDER = "order"        # places orders at the broker
_CONTROL = "control"    # cancels orders, controls a strategy, rejects a proposal
_OTHER = "other"        # changes something else - or is not in the table

_COMMAND_CLASS: Dict[str, str] = {
    **dict.fromkeys((
        "portfolio", "p", "positions", "pos", "orders", "trades", "fees", "snapshot", "snap", "snapshot-batch", "recent", "glance", "depth",
        "resolve", "listen", "watch", "w", "account", "status", "verify", "preflight", "market-hours", "mh", "logs",
        "news", "news-fetch", "news-search", "news-enrich", "news-universe", "movers", "scan", "ideas", "scan-ideas",
        "portfolio-risk", "prisk", "reconcile", "portfolio-snapshot", "psnap", "portfolio-diff", "pdiff", "stream",
        "help", "h", "?", "exit", "quit", "q"), _READ),
    **dict.fromkeys((
        "buy", "sell", "approve", "close", "c", "close-all-positions", "resize-positions", "resize", "to-market",
        "protect"), _ORDER),
    **dict.fromkeys(("cancel", "cancel-all", "reject"), _CONTROL),
    **dict.fromkeys(("propose", "restore-ack", "backtest", "bt", "walk-forward", "bt-sweep"), _OTHER),
}

# Commands whose sub-action decides. None is the command with no sub-action
# (a listing or the usage text, for every one of them). Where a flag decides
# whether a sub-action writes (`data audit --update-baseline`, `data compact
# --apply`), it is state-changing. `risk` has no sub-action: alone it shows
# the limits, and every argument it takes sets one.
_SUB_ACTION_CLASS: Dict[str, Dict[Optional[str], str]] = {
    "strategies": {
        None: _READ, "intents": _READ, "available": _READ, "avail": _READ, "list-files": _READ, "inspect": _READ,
        "signals": _READ, "pnl": _READ, "fills": _READ,
        "enable": _CONTROL, "disable": _CONTROL, "reload": _CONTROL, "deploy": _CONTROL, "undeploy": _CONTROL,
        "adopt": _OTHER, "resolve-intent": _OTHER, "gauntlet": _OTHER, "create": _OTHER, "exclude-fill": _OTHER,
        "include-fill": _OTHER, "backtest": _OTHER},
    "diagnose": {None: _READ, "portfolio": _READ},
    "filter": {None: _READ, "show": _READ, "deny": _OTHER, "allow": _OTHER, "remove": _OTHER, "reset": _OTHER,
               "set": _OTHER},
    "session": {None: _READ, "limits": _READ, "reset": _OTHER, "set": _OTHER},
    "history": {None: _READ, "list": _READ, "ls": _READ, "massive": _OTHER, "twelvedata": _OTHER, "td": _OTHER,
                "ib": _OTHER},
    "financials": {None: _READ, "balance": _READ, "income": _READ, "cashflow": _READ, "ratios": _READ,
                   "filing": _READ},
    "options": {None: _READ, "expirations": _READ, "exp": _READ, "chain": _READ, "snapshot": _READ, "snap": _READ,
                "implied": _READ, "buy": _ORDER, "sell": _ORDER},
    "forex": {None: _READ, "snapshot": _READ, "snap": _READ, "snapshot-all": _READ, "movers": _READ,
              "quote": _READ, "convert": _READ},
    "proposals": {None: _READ, "show": _READ, "expire": _OTHER},
    "group": {None: _READ, "list": _READ, "show": _READ, "create": _OTHER, "delete": _OTHER, "add": _OTHER,
              "remove": _OTHER, "set": _OTHER},
    "triggers": {None: _READ, "list": _READ, "calls": _READ, "results": _READ, "prompt": _READ, "add": _OTHER, "remove": _OTHER, "wait": _OTHER,
                 "limit": _OTHER, "run": _OTHER},
    "reservations": {None: _READ, "list": _READ, "settle": _OTHER},
    "universe": {None: _READ, "list": _READ, "show": _READ, "create": _OTHER, "delete": _OTHER, "add": _OTHER,
                 "remove": _OTHER, "import": _OTHER},
    "sweep": {None: _READ, "list": _READ, "show": _READ, "overfit": _READ, "watch": _READ, "run": _OTHER},
    "backtests": {None: _READ, "list": _READ, "show": _READ, "confidence": _READ, "compare": _READ, "help": _READ,
                  "metrics": _READ, "archive": _OTHER, "unarchive": _OTHER, "delete": _OTHER},
    "data": {None: _READ, "summary": _READ, "query": _READ, "status": _READ, "download": _OTHER,
             "migrate-symbols": _OTHER, "quarantine-bad-bars": _OTHER, "audit": _OTHER, "migrate-timezone": _OTHER,
             "dedup-daily": _OTHER, "backup": _OTHER, "compact": _OTHER, "refresh": _OTHER},
    "risk": {None: _READ},
}
_COMMAND_ALIASES = {"strat": "strategies", "fin": "financials", "opt": "options", "fx": "forex", "u": "universe",
                    "bts": "backtests"}
# The options the parser takes BEFORE the command, and the ones two commands
# take before their sub-action, with the number of values each consumes: the
# value of a flag is never a sub-action (`backtests --sort-by score` is the
# listing, sorted - not a sub-action called `score`).
_GLOBAL_OPTIONS = frozenset({"--json", "--debug", "-d"})
_OPTIONS_BEFORE_SUB_ACTION: Dict[str, Dict[str, int]] = {
    "proposals": {"--status": 1, "--all": 0, "--limit": 1},
    "backtests": {"--strategy": 1, "--symbol": 1, "--sweep": 1, "--limit": 1, "--sort-by": 1, "--asc": 0,
                  "--card": 0, "--all": 0, "--archived": 0},
}

# The SDK's own budgets (trader/sdk.py: MMR.__init__, and enable_strategy /
# reload_strategies, on which `strategies deploy` / `undeploy` wait as well),
# and what a helper allows on top: its clock starts first - process start,
# connect, the upstream check and resolution all come before the RPC that
# matters - so with an equal budget the command is killed before it can print
# what the SDK concluded. 60 s is the headroom `approve` has always had.
_SDK_RPC_BUDGET_S = 30
_SDK_STRATEGY_CONTROL_BUDGET_S = 125
_HEADROOM_S = 60
_DEFAULT_BUDGET_S = 30
_ORDER_BUDGET_S = _SDK_RPC_BUDGET_S + _HEADROOM_S                                # 90
_STRATEGY_CONTROL_BUDGET_S = _SDK_STRATEGY_CONTROL_BUDGET_S + _HEADROOM_S        # 185
_LIQUIDATION_BUDGET_S = 120              # one order after another: close-all-positions, resize-positions


def _command_words(args: Sequence[str]) -> Tuple[Optional[str], Optional[str]]:
    """(command, sub-action) of an `mmr` argv, aliases resolved; a part that
    cannot be told from the tables above is None."""
    words = [str(word) for word in args]
    while words and words[0] in _GLOBAL_OPTIONS:
        words.pop(0)
    if not words:
        return None, None
    command = _COMMAND_ALIASES.get(words[0], words[0])
    actions = _SUB_ACTION_CLASS.get(command)
    if actions is None:
        return command, None
    rest = words[1:]
    options = _OPTIONS_BEFORE_SUB_ACTION.get(command, {})
    while rest:
        name, joined, _ = rest[0].partition("=")
        if name not in options:
            break
        rest = rest[1 + (0 if joined else options[name]):]
    return command, (rest[0] if rest else None)


def _command_class(args: Sequence[str]) -> str:
    """_READ / _ORDER / _CONTROL / _OTHER. Anything the tables do not name -
    a new command, a mistyped one, an option they have not heard of where a
    sub-action is expected - is _OTHER: state-changing."""
    command, action = _command_words(args)
    if command in _SUB_ACTION_CLASS:
        return _SUB_ACTION_CLASS[command].get(action, _OTHER)
    return _COMMAND_CLASS.get(command, _OTHER) if command is not None else _OTHER


def _budget_for(args: Sequence[str]) -> int:
    """The budget a command gets when it is typed into the escape hatch: the
    one the helper named after that command gives it."""
    kind = _command_class(args)
    command, action = _command_words(args)
    if kind == _ORDER:
        liquidation = command in ("close-all-positions", "resize-positions", "resize")
        return _LIQUIDATION_BUDGET_S if liquidation else _ORDER_BUDGET_S
    if kind == _CONTROL:
        waits_on_the_runtime = command == "strategies" and action != "disable"
        return _STRATEGY_CONTROL_BUDGET_S if waits_on_the_runtime else _ORDER_BUDGET_S
    return _DEFAULT_BUDGET_S


_EXPIRED_READ = "ERROR: Command timed out after {timeout}s — trader_service may be unresponsive " \
                "(check IB Gateway connectivity)"
_CONTROL_LOOK_AT = {"cancel": "`orders`", "cancel-all": "`orders`", "reject": "`proposals`",
                    "strategies": "`strategies`"}


def _unknown_verdict(args: Sequence[str], timeout) -> Optional[str]:
    """What a helper answers when a command that changes something is still
    running at the end of its budget; None for a read (its answer stays the
    one it always was). One line. It names no cause - the helper knows none -
    and never says that nothing happened."""
    kind = _command_class(args)
    if kind == _READ:
        return None
    command, action = _command_words(args)
    name = " ".join(word for word in (command, action) if word) or "mmr"
    opening = (f"UNKNOWN: `{name}` timed out after {timeout}s in the helper, which has stopped waiting for it "
               f"and cannot say what it did.")
    if kind == _ORDER:
        return (f"{opening} The command MAY HAVE BEEN EXECUTED and may still be running: an order may be working "
                f"or filled at the broker. Do NOT retry blindly — reconcile first (`orders`, `trades`, "
                f"`portfolio`; `proposals` for an approval) and act only on what they show.")
    if kind == _CONTROL:
        return (f"{opening} It MAY HAVE TAKEN EFFECT and may still be running. Do NOT retry blindly — reconcile "
                f"first: check {_CONTROL_LOOK_AT.get(str(command), '`status`')} to see whether it did. Once you "
                f"know, repeating it is safe.")
    return (f"{opening} It did not finish in that time: it may still be running, or it may have completed. Do NOT "
            f"retry blindly — reconcile first: check what the command changes before repeating it.")


def _run_cli_sync(*args: str, timeout: int = 30) -> str:
    """Run an mmr CLI command and return combined stdout+stderr."""
    cmd = _py_prefix() + ["python", "-m", "trader.mmr_cli"] + list(args)
    try:
        result = _invoke(cmd, timeout)
    except subprocess.TimeoutExpired:
        return _unknown_verdict(args, timeout) or _EXPIRED_READ.format(timeout=timeout)
    return _ANSI_RE.sub('', (result.stdout + result.stderr).strip())


# The commands that place one order after another, and what tells them to act.
_ONE_ORDER_AFTER_ANOTHER = ("close-all-positions", "resize-positions", "resize")
_CONSENT = "--yes"
_CONSENT_SHORT = "-y"
# Commands a helper stopped waiting for and did not end: (the process, its
# output file). Kept so that neither is collected while the command runs on.
_LEFT_RUNNING: List[Tuple[Any, Any]] = []

# What stands between such a command and its output file: a process of its own
# that reads the command's output from a pipe and writes it to the file - for as
# long as the file takes it. It never stops READING: what becomes of the file
# may not come back at the command as a stream it cannot write to (which would
# end it) or as a pipe that is full (at which it would stand still). So the
# writing is done beside the reading; a write that FAILS (the volume is full,
# or went away) ends the writing and nothing else; and a write that does not
# come back (a volume that hangs) is given up when the command has ended. Then
# it SAYS that the output is lost where the helper can hear it while both live
# (a word on its standard error, a pipe of the helper's; nobody listening is
# nothing to it) and ends with status _OUTPUT_LOST. It is its own session and
# ignores the signals that end a session: it ends when the command does, and
# not before.
#
# The program is this constant and nothing else - no value of a caller's is in
# it - and it is handed to this process's own interpreter on its standard
# input: it is not one of the programs that run in the service's virtualenv
# (`python -c`, _run_sdk_script_sync), has no part of MMR on its path (`-I -S`)
# and can reach nothing but the two descriptors it is given. Its words: the
# status for a lost output, the seconds it gives a last write, the descriptor
# of the command's pipe.
_OUTPUT_LOST = 3
_COPIER = r"""
import os, queue, signal, sys, threading
for name in ("SIGHUP", "SIGINT", "SIGTERM"):
    try:
        signal.signal(getattr(signal, name), signal.SIG_IGN)
    except Exception:
        pass
source = int(sys.argv[3])
printed = queue.Queue()
lost = []
def say_lost():
    if not lost:
        lost.append(int(sys.argv[1]))
        try:
            os.write(2, b"lost\n")
        except OSError:
            pass
def write():
    while True:
        chunk = printed.get()
        if chunk is None:
            return
        try:
            while chunk and not lost:
                chunk = chunk[os.write(1, chunk):]
        except OSError:
            say_lost()
writer = threading.Thread(target=write, daemon=True)
writer.start()
while True:
    try:
        chunk = os.read(source, 65536)
    except OSError:
        break
    if not chunk:
        break
    printed.put(chunk)
printed.put(None)
writer.join(float(sys.argv[2]))
if writer.is_alive():
    say_lost()
os._exit(lost[0] if lost else 0)
"""
# How long the copier waits, once the command has ENDED, for a write to the
# file that has not come back; and how long the helper then waits for the
# copier - longer, so that it hears what became of that write.
_COPIER_LAST_WRITE_S = 3.0
_COPIER_GRACE_S = 5.0
# How long the helper waits for the temporary volume to answer when it asks it
# for the output file. A volume that neither fails nor answers (a network mount
# that hangs, a disk that is spinning up) may not hold a liquidation back: after
# this long the command is started with no output file, and the answer says so.
_OUTPUT_FILE_WAIT_S = 2.0


def _asked_of_the_temporary_volume(work: Callable[[], Any],
                                   late: Optional[Callable[[Any], Any]] = None) -> Tuple[Any, str]:
    """(what ``work`` returned, '') - or (None, why there is nothing).

    ``work`` is something asked of the temporary volume (make the output file,
    remove it). It runs in a thread of its own and is waited for
    _OUTPUT_FILE_WAIT_S at most: the thread that starts the command never
    stands in a call the volume may not answer. What ``work`` returns after the
    wait was given up is handed to ``late`` in that thread (a file that arrives
    late is removed there) and nothing else is done with it. With no thread to
    be had, nothing is asked."""
    decided = threading.Lock()
    answered = threading.Event()
    answer: List[Tuple[Any, str]] = []
    given_up: List[bool] = []

    def ask() -> None:
        try:
            result, why_not = work(), ""
        except Exception as ex:
            result, why_not = None, f"{type(ex).__name__}: {ex}"
        with decided:
            if not given_up:
                answer.append((result, why_not))
                answered.set()
                return
        if late is not None and not why_not:
            late(result)

    try:
        threading.Thread(target=ask, name="mmr-liquidation-output-file", daemon=True).start()
    except RuntimeError as ex:                   # no thread to be had
        return None, f"{type(ex).__name__}: {ex}"
    answered.wait(_OUTPUT_FILE_WAIT_S)
    with decided:
        if answer:
            return answer[0]
        given_up.append(True)
    return None, f"the temporary directory did not answer within {_OUTPUT_FILE_WAIT_S:g}s"


def _make_the_output_file(name: str) -> Tuple[Any, str]:
    """(the output file of a command the helper must not end, open for writing;
    its path). In the temporary directory, readable by its owner only, with this
    process's id in its name. Raises when it cannot be made - then nothing is
    left of it."""
    handle, path = tempfile.mkstemp(prefix=f"mmr-{name}-{os.getpid()}-", suffix=".out",
                                    dir=tempfile.gettempdir())            # created with mode 0600
    try:
        os.close(handle)
        return open(path, "w"), path             # the same file, by its name: `output.name` is the path
    except BaseException:
        _remove_quietly(path)                    # made and then not opened: nothing is left of it
        raise


def _drop_the_output_file(made: Tuple[Any, str]) -> None:
    """An output file that was made and is not used: closed and removed."""
    output, path = made
    try:
        output.close()
    except OSError:
        pass
    _remove_quietly(path)


def _is_consent(word: str) -> bool:
    """Whether one word of a command line tells the command to act: `--yes`,
    `-y`, or an abbreviation of `--yes`. The CLI's parser reads a prefix of a
    long option as the option (`--ye` and `--y` ARE `--yes` to it), so a line
    that carries one acts - and counts here."""
    word = str(word)
    return word == _CONSENT_SHORT or (len(word) > 2 and _CONSENT.startswith(word))


def _runs_to_its_end(args: Sequence[str]) -> bool:
    """Whether a command line is a liquidation or a resize that was told to act
    (`--yes`, however it is spelt): the commands _run_cli_to_completion is for."""
    return _command_words(args)[0] in _ONE_ORDER_AFTER_ANOTHER and any(_is_consent(word) for word in args)


def _a_stream_that_cannot_fail(output: Any) -> Tuple[Any, int, int, int]:
    """(the copier, the end of a pipe the command writes to, the end of it the
    helper keeps, where the copier says that the output is lost): see _COPIER.
    Raises when no copier can be started - then nothing was started and nothing
    is left open."""
    if not sys.executable or getattr(sys, "frozen", False):
        raise RuntimeError("this interpreter cannot be started a second time")
    opened: List[int] = []
    try:
        program, to_program = os.pipe()
        opened += [program, to_program]
        read_end, write_end = os.pipe()
        opened += [read_end, write_end]
        hears, says = os.pipe()
        opened += [hears, says]
        os.set_blocking(hears, False)
        os.set_blocking(to_program, False)       # a pipe takes the program whole and at once, or there is no copier
        text = _COPIER.encode()
        if os.write(to_program, text) != len(text):
            raise RuntimeError("the copier's program did not fit into a pipe")
        opened.remove(to_program)
        os.close(to_program)                     # the program ends here: the interpreter reads it to its end
        copier = subprocess.Popen(
            [sys.executable, "-I", "-S", "-", str(_OUTPUT_LOST), str(_COPIER_LAST_WRITE_S), str(read_end)],
            stdin=program, stdout=output, stderr=says, pass_fds=(read_end,), start_new_session=True,
            env=_child_env())
    except BaseException:
        for end in opened:
            os.close(end)
        raise
    os.close(program)                            # the copier has its own, and its own of `says`
    os.close(says)
    return copier, write_end, read_end, hears


def _the_copier_said_lost(hears: int) -> bool:
    """Whether the copier has said - so far - that the output file does not
    take what the command prints. Never waits. Closes the helper's end: asked
    once."""
    try:
        return os.read(hears, 4) == b"lost"
    except OSError:                              # nothing said yet (BlockingIOError is one)
        return False
    finally:
        try:
            os.close(hears)
        except OSError:
            pass


def _read_on_when_the_copier_is_gone(copier: Any, read_end: int) -> None:
    """Runs in a thread of the helper for as long as the copier lives. The
    helper keeps its own end of the command's pipe open until then, so a copier
    that died - it could not come up, something ended it - does not leave the
    command writing to a pipe nobody reads (which would END it at that write):
    from the copier's end this thread reads what the command prints, and drops
    it. With a copier that ended as it should - after the command - there is
    nothing to read."""
    try:
        copier.wait()
    except Exception:
        pass                                     # whatever became of it: read on
    try:
        while os.read(read_end, 65536):
            pass
    except OSError:
        pass
    finally:
        try:
            os.close(read_end)
        except OSError:
            pass


def _run_cli_to_completion(*args: str, timeout: int) -> str:
    """Run an mmr command that the helper must never end: a confirmed
    `close-all-positions` or `resize-positions`. (The owner's decision 5a of
    2026-12-13: "close-all no longer dies at the helper's timeout".)

    `close-all-positions --yes` cancels every working order - the stops - and
    then closes the positions one after another. `subprocess.run` KILLS its
    child when the budget runs out; a liquidation killed between the cancel-all
    and its last close leaves positions open and unprotected. So the budget
    here only decides when the helper stops WAITING:

    * the command is started in a session of its own (a signal to the agent's
      process group does not reach it), with no standard input and with both
      output streams going to a file;
    * when it ends within the budget, the answer is what it printed, as from
      every other helper, and the file is removed;
    * when it does not, nothing is killed: the answer is the UNKNOWN verdict
      of a command that places orders, the path of the file and the output so
      far. The command runs on to its end.

    The file is in the temporary directory, readable by its owner only, and
    carries this process's id in its name.

    Nothing about that file is a condition of the command - neither of
    STARTING it nor of CARRYING IT OUT:

    * A temporary directory that is gone (a volume that went away under a
      long-lived agent: `tempfile` remembers its directory for the life of the
      process), read-only or full, or none at all, used to stop a liquidation
      before it was started - an exit that the route before this one sent.
      Then the command is started all the same, in its own session, with what
      it prints going nowhere, and the answer says that there is no output
      file and why.
    * A temporary volume that neither fails nor ANSWERS (a mount that hangs)
      held the command back for as long as that lasted - for good, if it never
      answered: the file was made in the thread that starts the command. It
      is asked for in a thread of its own (_asked_of_the_temporary_volume) and
      waited for _OUTPUT_FILE_WAIT_S at most; then the command is started with
      no output file, as above, and a file that arrives later is removed.
      Nothing is asked of that volume in this thread before the command is
      started - a file that was made and is not used (no copier) is removed
      afterwards.
    * The command does not write to the file. Until 2026-12-15 it did, and a
      file that was made and then could not be WRITTEN - the volume filled, or
      went away while the cancel-all was carried out - ended the command at
      its next line with an OSError: the stops cancelled, no close sent, and
      an empty answer. (The route before this one gave it a pipe the helper
      read, which no volume can fail.) It writes to a pipe, and a process of
      its own copies the pipe to the file for as long as the file takes it
      (_COPIER), and reads on whatever the file does; should that process be
      gone while this one lives, this one reads the pipe
      (_read_on_when_the_copier_is_gone). What happens to the file is then a
      matter of the ANSWER only, which says when the output was lost, and is
      never empty."""
    cmd = _py_prefix() + ["python", "-m", "trader.mmr_cli"] + list(args)
    name = _command_words(args)[0] or "command"
    output, path = None, None
    copier, stream, kept, hears = None, None, None, None
    unused = None
    # No directory, no permission, no space, no answer: no file. (Not asked in this thread.)
    made, no_file = _asked_of_the_temporary_volume(lambda: _make_the_output_file(name), late=_drop_the_output_file)
    if made is not None:
        try:
            copier, stream, kept, hears = _a_stream_that_cannot_fail(made[0])
            output, path = made
        except Exception as ex:                  # no copier: no file
            no_file = f"{type(ex).__name__}: {ex}"
            unused = made                        # made and then not used: removed once the command is started
    try:
        process = _invoke(cmd, None, start=lambda line: subprocess.Popen(
            line, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL if stream is None else stream,
            stderr=subprocess.STDOUT, start_new_session=True, cwd=_STARTED_IN, env=_child_env(),
        ))
    except BaseException:
        for end in (stream, kept, hears):        # the copier reads the end of its input, and ends
            if end is not None:
                os.close(end)
        if output is not None:
            output.close()
        _remove_quietly(path)
        if unused is not None:
            _drop_the_output_file(unused)
        raise
    if unused is not None:                       # the command is running: nothing is left of the file
        _asked_of_the_temporary_volume(lambda: _drop_the_output_file(unused))
    reader = None
    if stream is not None:
        os.close(stream)                         # the command has its own: the pipe ends when the command does
        reader = threading.Thread(target=_read_on_when_the_copier_is_gone, args=(copier, kept),
                                  name="mmr-liquidation-output", daemon=True)
        try:
            reader.start()
        except RuntimeError:                     # no thread to be had: the command is running, and is answered
            reader = None                        # for (the helper's end stays open as long as this process lives)
    try:
        process.wait(timeout)
    except subprocess.TimeoutExpired:
        # NOT killed, and nothing of its output stream is closed: the command goes on writing.
        _LEFT_RUNNING.append((process, output))
        ran_on = f"{_unknown_verdict(args, timeout)} The helper did NOT end the command: it runs on to its end"
        if output is None:
            return (f"{ran_on}. There is NO output file: the helper could not make one ({no_file}) and started "
                    f"the command all the same, so nothing it prints is kept - look at `orders`, `trades` and "
                    f"`portfolio` to see what it did, and do not start the command again.")
        so_far, unread = _text_of(path)
        so_far = _ANSI_RE.sub('', so_far.strip())
        lost = unread or _why_the_copier_lost_it(copier.poll(), _the_copier_said_lost(hears))
        if lost:
            return (f"{ran_on}. What it prints is NOT being kept any more: {path} {lost} - look at `orders`, "
                    f"`trades` and `portfolio` to see what it did, and do not start the command again. Its "
                    f"output until then:\n{so_far or '(nothing)'}")
        return (f"{ran_on}, and everything it prints is in {path} - read that file to see what it did, and do "
                f"not start the command again. Its output so far:\n{so_far or '(nothing yet)'}")
    ended = (f"`{name}` was started and has ended with exit status {process.returncode} (0: it reported no "
             f"failure).")
    if output is None:
        return (f"{ended} There is NO output file: the helper could not make one ({no_file}) and started the "
                f"command all the same, so what it printed is lost - look at `orders`, `trades` and `portfolio` "
                f"to see what it did before anything else, and do not start it again blindly.")
    if reader is not None:
        reader.join(_COPIER_GRACE_S)             # the command has ended: the last of its output, into the file
    else:
        try:
            copier.wait(_COPIER_GRACE_S)
        except subprocess.TimeoutExpired:
            pass
    output.close()
    text, unread = _text_of(path)
    text = _ANSI_RE.sub('', text.strip())
    _remove_quietly(path)
    lost = unread or _why_the_copier_lost_it(copier.poll(), _the_copier_said_lost(hears))
    if lost:
        return (f"{ended} Its output is LOST or incomplete: the output file {path} {lost} - look at `orders`, "
                f"`trades` and `portfolio` to see what it did before anything else, and do not start it again "
                f"blindly. " + (f"What was kept of its output:\n{text}" if text else "Nothing of its output was kept."))
    return text or f"{ended} It printed nothing."


def _why_the_copier_lost_it(status: Optional[int], said_lost: bool) -> str:
    """'' while the copier copies and when it ended as it should; otherwise
    what became of the output, as the rest of a sentence about the output file."""
    if said_lost or status == _OUTPUT_LOST:
        return "could not be written (a write to it failed or did not return: its volume is full, or gone)"
    if status is None or status == 0:
        return ""
    return f"was not written to its end (the process that writes it ended early, with status {status})"


def _remove_quietly(path: Optional[str]) -> None:
    if path:
        try:
            os.unlink(path)
        except OSError:
            pass


def _text_of(path: str) -> Tuple[str, str]:
    """(what the file holds, '') - or ('', why it could not be read, as the
    rest of a sentence about the file)."""
    try:
        with open(path, "r", errors="replace") as written:
            return written.read(), ""
    except OSError as ex:
        return "", f"could not be read ({type(ex).__name__}: {ex})"


def _run_cli_json_sync(*args: str, timeout: int = 30) -> dict:
    """Run mmr CLI with --json; parse stdout only (stderr carries uv / logging
    noise that would break json.loads)."""
    cmd = _py_prefix() + ["python", "-m", "trader.mmr_cli", "--json"] + list(args)
    try:
        result = _invoke(cmd, timeout)
    except subprocess.TimeoutExpired:
        expired = {"data": None, "error": f"timed out after {timeout}s", "timed_out": True}
        verdict = _unknown_verdict(args, timeout)
        if verdict is not None:                  # a command that changes something: see _unknown_verdict
            expired.update(outcome="UNKNOWN", message=verdict)
        return expired
    stdout = _ANSI_RE.sub('', result.stdout.strip())
    try:
        return json.loads(stdout)
    except json.JSONDecodeError:
        stderr = _ANSI_RE.sub('', result.stderr.strip())
        return {"data": stdout or stderr, "title": None, "error": "Failed to parse JSON"}


def _run_sdk_script_sync(script: str, timeout: int = 30) -> str:
    """Run a Python script in the mmr venv and return cleaned output."""
    cmd = _py_prefix() + ["python", "-c", script]
    try:
        result = _invoke(cmd, timeout)
    except subprocess.TimeoutExpired:
        return f"ERROR: Script timed out after {timeout}s — trader_service may be unresponsive"
    return _ANSI_RE.sub('', (result.stdout + result.stderr).strip())


async def _run_cli(*args: str, timeout: int = 30) -> str:
    async with _CLI_SLOTS:
        return await asyncio.to_thread(_run_cli_sync, *args, timeout=timeout)


async def _run_cli_unended(*args: str, timeout: int) -> str:
    """_run_cli for a command the helper must not end: see _run_cli_to_completion."""
    async with _CLI_SLOTS:
        return await asyncio.to_thread(_run_cli_to_completion, *args, timeout=timeout)


async def _run_cli_json(*args: str, timeout: int = 30) -> dict:
    async with _CLI_SLOTS:
        return await asyncio.to_thread(_run_cli_json_sync, *args, timeout=timeout)


async def _run_cli_json_str(*args: str, timeout: int = 30) -> str:
    """Thin convenience: 22+ helpers call ``_run_cli_json(...)`` then
    ``json.dumps(result, indent=2)`` verbatim. Collapse to one call so
    the pattern lives in one place."""
    result = await _run_cli_json(*args, timeout=timeout)
    return json.dumps(result, indent=2)


async def _run_sdk_script(script: str, timeout: int = 30) -> str:
    async with _CLI_SLOTS:
        return await asyncio.to_thread(_run_sdk_script_sync, script, timeout=timeout)


async def _in_a_thread_of_its_own(work: Callable[[], Any]) -> Any:
    """Run ``work`` off the event loop in a thread started for it, now.

    For the liquidation helper, which is an exit. Until 2026-12-15 it ran its
    command inside the coroutine: the agent's whole loop stood still for up to
    120 s (BUG-352), and the command was started the moment the helper was
    called, whatever else the agent had in flight. The hand-off every other
    helper uses frees the loop, but behind it the command would wait for one
    of the _CLI_SLOTS (sixteen backtests of a batch hold them for minutes) and
    then for a free thread of the loop's pool: an exit that waits where it did
    not. So this takes neither: one thread, for this one command.

    A caller that stops waiting (asyncio.wait_for, a cancelled task) does not
    end the command: it runs to its end in its thread, and the interpreter
    waits for that thread before it exits."""
    pool = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix="mmr-liquidation")
    try:
        return await asyncio.get_running_loop().run_in_executor(pool, work)
    finally:
        pool.shutdown(wait=False)


# ---------------------------------------------------------------------------
# Internal helpers used by implied_move() / capability probes.
# ---------------------------------------------------------------------------

def _mid(row: dict) -> Optional[float]:
    """Return mid-price from an options-chain row, falling back to last/mid."""
    bid = row.get("bid")
    ask = row.get("ask")
    if isinstance(bid, (int, float)) and isinstance(ask, (int, float)) \
            and bid > 0 and ask > 0:
        return (bid + ask) / 2
    if isinstance(row.get("mid"), (int, float)):
        return row["mid"]
    if isinstance(row.get("last"), (int, float)):
        return row["last"]
    return None


async def _last_close_local_or_remote(symbol: str) -> Optional[float]:
    """Get the most recent daily close for a symbol.

    Resolution order:
    1. Local DuckDB (free, instant).
    2. Massive ``list_aggs`` if ``MASSIVE_API_KEY`` / ``POLYGON_API_KEY`` is set.
    3. TwelveData ``/quote`` (returns ``previous_close``) if
       ``TWELVEDATA_API_KEY`` is set.
    """
    try:
        q = await _run_cli_json(
            "data", "query", symbol,
            "--bar-size", "1 day", "--days", "30", "--tail", "1",
            timeout=15,
        )
        d = q.get("data") if isinstance(q, dict) else None
        if isinstance(d, list) and d:
            c = d[-1].get("close")
            if isinstance(c, (int, float)):
                return float(c)
    except Exception:
        pass
    # Massive fallback (one bar)
    if os.environ.get("MASSIVE_API_KEY") or os.environ.get("POLYGON_API_KEY"):
        try:
            closes, _ = await _massive_daily_closes(symbol, days=10, limit=5)
            if closes:
                return float(closes[-1])
        except Exception:
            pass
    # TwelveData fallback (single REST quote — ~1 credit)
    if os.environ.get("TWELVEDATA_API_KEY"):
        try:
            close = await _twelvedata_last_close(symbol)
            if close is not None:
                return float(close)
        except Exception:
            pass
    return None


# Back-compat alias for any external callers that imported the old name.
_last_close_local_or_massive = _last_close_local_or_remote


# ---------------------------------------------------------------------------
# The two vendor programs. They run with `python -c` in the mmr venv - inside
# the container in container mode - outside the CLI, its role gate and the
# proposal pipeline, so each is a CONSTANT: the same program whatever a helper
# is handed. What a caller passes reaches it as DATA: one assignment per value
# in front of the program (`SYMBOL = '...'`), the value written as ONE string
# literal, `repr(str(value))`, which the program converts itself (a numeric
# look-back, an integer limit).
#
# Until 2026-12-13 the symbol, the look-back and the limit were pasted into the
# source, the symbol between quotes: a "symbol" that closed the quote was Python
# that ran beside the trading services (BUG-78; implied_move() reaches both
# programs from text a model may have taken from a news item). Now such a string
# is a ticker the vendor does not know, and a look-back or a limit that is not a
# number is no data. (Until then one that was Python without being a number was
# evaluated: '30+60' was 90 days, '0x10' was 16, True was one.) The program says
# so in a word of its own (NOT_A_NUMBER) and not with Python's error, which
# quotes the text it could not convert: the helper below takes the first list of
# numbers in the program's output for the closes, and a look-back of "[90]"
# would come back as a close.
#
# Never build one of these with an f-string, `%` or `.format`, and never paste a
# value without repr(): tests/test_helper_vendor_programs.py reads this file and
# fails on a program that is put together any other way.
# ---------------------------------------------------------------------------
_TWELVEDATA_LAST_CLOSE_SCRIPT = (
    "import os, json\n"
    "from twelvedata import TDClient\n"
    "key = os.environ.get('TWELVEDATA_API_KEY')\n"
    "if not key: raise SystemExit('NO_KEY')\n"
    "c = TDClient(apikey=key)\n"
    "q = c.quote(symbol=SYMBOL).as_json()\n"
    "v = q.get('previous_close') or q.get('close')\n"
    "print(json.dumps(float(v)) if v not in (None,'') else 'null')\n"
)

_MASSIVE_DAILY_CLOSES_SCRIPT = (
    "import os, json, datetime as dt\n"
    "from massive import RESTClient\n"
    "key = os.environ.get('MASSIVE_API_KEY') or os.environ.get('POLYGON_API_KEY')\n"
    "if not key: raise SystemExit('NO_KEY')\n"
    "client = RESTClient(api_key=key)\n"
    "try: days, limit = float(DAYS), int(LIMIT)\n"
    "except ValueError: raise SystemExit('NOT_A_NUMBER')\n"
    "end = dt.date.today()\nstart = end - dt.timedelta(days=days)\n"
    "aggs = list(client.list_aggs(SYMBOL, 1, 'day', start.isoformat(),"
    " end.isoformat(), limit=limit))\n"
    "out = [a.close for a in aggs]\n"
    "print(json.dumps(out))\n"
)


async def _twelvedata_last_close(symbol: str) -> Optional[float]:
    """Single ``/quote`` call to TwelveData; returns ``previous_close`` (the
    most recently completed session's close). Costs ~1 TD credit."""
    script = "SYMBOL = " + repr(str(symbol)) + "\n" + _TWELVEDATA_LAST_CLOSE_SCRIPT
    raw = await _run_sdk_script(script, timeout=20)
    m = re.search(r"-?\d+\.\d+", raw or "")
    if m:
        try:
            return float(m.group(0))
        except ValueError:
            return None
    return None


async def _daily_closes(symbol: str, history_days: int) -> tuple[list[float], str]:
    """Return (closes_list, source_label) for ``history_days`` of daily bars.

    Tries local DuckDB first; if it returns < 20 rows tops up via Massive
    list_aggs (which works whenever ``MASSIVE_API_KEY`` / ``POLYGON_API_KEY``
    is set in the env, regardless of whether data_service has the key).
    """
    closes: list[float] = []
    src = "local"
    try:
        q = await _run_cli_json(
            "data", "query", symbol,
            "--bar-size", "1 day", "--days", str(history_days),
            timeout=20,
        )
        d = q.get("data") if isinstance(q, dict) else None
        if isinstance(d, list):
            closes = [float(b["close"]) for b in d
                      if isinstance(b.get("close"), (int, float))]
    except Exception:
        pass
    if len(closes) < 20:
        try:
            massive_closes, src2 = await _massive_daily_closes(symbol, days=history_days)
            if len(massive_closes) > len(closes):
                closes, src = massive_closes, src2
        except Exception:
            pass
    return closes, src


async def _massive_daily_closes(
    symbol: str, days: int = 90, limit: int = 250,
) -> tuple[list[float], str]:
    """Pull daily closes directly from Massive (Polygon) using the env-var
    API key. Bypasses ``data_service`` (which doesn't always inherit the
    key from the user's shell)."""
    script = (
        "SYMBOL = " + repr(str(symbol)) + "\n"
        + "DAYS = " + repr(str(days)) + "\n"
        + "LIMIT = " + repr(str(limit)) + "\n"
        + _MASSIVE_DAILY_CLOSES_SCRIPT
    )
    raw = await _run_sdk_script(script, timeout=30)
    # Pull the first JSON list out of stdout (uv may emit progress lines first)
    m = re.search(r"\[[\d,.\s\-eE]*\]", raw)
    if not m:
        return [], "massive (parse failed)"
    try:
        closes = json.loads(m.group(0))
        return [float(x) for x in closes], "massive"
    except (ValueError, json.JSONDecodeError):
        return [], "massive (parse failed)"


class MMRHelpers:
    """MMR trading platform helpers. All methods are async and return strings or dicts."""

    @staticmethod
    async def exec_mode() -> dict:
        """
        Where CLI commands are being executed: on the host via `uv run`, or
        inside the mmr Docker container via `docker exec`.

        Call this first if a DuckDB-backed helper (proposals, backtests_list,
        data_summary, universe_list, ...) returns ShadowedDatabaseError — it
        means we are on the host while the live DB lives in the container
        volume. Auto mode picks the container whenever the
        `.db_in_container_volume` marker exists and the container is running.
        Override with MMR_SKILL_EXEC=host|container.

        Returns: {"mode": "host"|"container", "container": name,
                  "container_running": bool, "db_marker_present": bool}
        """
        return {
            "mode": _exec_mode(),
            "container": _CONTAINER,
            "container_running": _container_running(),
            "db_marker_present": _DB_MARKER.exists(),
            "override": os.environ.get("MMR_SKILL_EXEC", "auto"),
        }

    # ------------------------------------------------------------------
    # Portfolio & Account
    # ------------------------------------------------------------------

    @staticmethod
    async def portfolio() -> dict:
        """
        Get current portfolio with P&L for all positions.
        Returns JSON dict with list of positions: symbol, position, mktPrice,
        avgCost, marketValue, unrealizedPNL, realizedPNL, dailyPNL.
        Requires trader_service to be running.

        Example:
        result = await MMRHelpers.portfolio()
        # result["data"] → [{"symbol": "AAPL", "position": 100, ...}, ...]
        """
        return await _run_cli_json("portfolio")

    @staticmethod
    async def positions() -> str:
        """
        Get raw positions (no P&L).
        Returns a table with: account, conId, symbol, secType, position, avgCost, currency, total.
        Requires trader_service to be running.

        Example:
        result = await MMRHelpers.positions()
        """
        return await _run_cli("positions")

    @staticmethod
    async def orders() -> dict:
        """
        Get all open orders.
        Returns JSON dict with list of orders: orderId, action, orderType, lmtPrice, totalQuantity.
        Requires trader_service to be running.

        Example:
        result = await MMRHelpers.orders()
        # result["data"] → [{"orderId": 123, "action": "BUY", ...}, ...]
        """
        return await _run_cli_json("orders")

    @staticmethod
    async def trades() -> dict:
        """
        Get active trades.
        Returns JSON dict with list of trades: conId, symbol, orderId, action, status, filled, orderType, lmtPrice, totalQuantity.
        Requires trader_service to be running.

        Example:
        result = await MMRHelpers.trades()
        # result["data"] → [{"symbol": "AAPL", "orderId": 123, ...}, ...]
        """
        return await _run_cli_json("trades")

    @staticmethod
    async def account() -> str:
        """
        Get the IB account ID.
        Requires trader_service to be running.

        Example:
        result = await MMRHelpers.account()
        """
        return await _run_cli("account")

    @staticmethod
    async def status() -> dict:
        """
        Check service health / connectivity to trader_service.
        Returns JSON dict with: connected, account, ib_upstream_connected, account_values, positions, account_day, pnl, etc.

        IMPORTANT: Always check ib_upstream_connected before trading. If False, IB Gateway
        cannot reach IBKR servers — resolve, snapshot, buy, sell will all timeout.

        Currency: data["pnl"] sums per-position PnL in each INSTRUMENT's currency,
        unconverted. data["pnl"]["currency"] is that currency, or "MIXED" when
        positions span several (then use data["pnl"]["by_currency"], or
        portfolio_snapshot() for a base-currency daily figure). A position that
        was closed today is not in it: data["account_day"] is the whole account's
        day in its base currency, "judged" being what the daily-loss limit goes by.

        Example:
        result = await MMRHelpers.status()
        # result["data"]["ib_upstream_connected"] → True (or False if Gateway can't reach IBKR)
        # result["data"]["ib_upstream_error"] → "..." (only present when ib_upstream_connected is False)
        # result["data"]["connected"] → True
        # result["data"]["account_day"] → {"judged": -265.44, "ibkr": -149.0, "realized": -78.92, "unrealized": -180.8}
        """
        return await _run_cli_json("status")

    @staticmethod
    async def ib_data_farms(port: Optional[int] = None, timeout: float = 10.0,
                            host: Optional[str] = None) -> dict:
        """
        Probe IB Gateway data-farm health directly.

        Connects briefly to IB Gateway, hooks the error stream, and listens
        for farm-status events (codes 2103/2104/2105/2106/2119, plus the
        session-conflict signal 162). Use this when ``snapshot()`` or
        ``history_*`` calls time out — it tells you *why* (broken farm,
        session conflict, subscription gate, upstream outage) instead of
        forcing you to guess from a 30s timeout.

        :param port: Override the probe environment’s paper or live port
        :param timeout: Listen window in seconds (default 10)
        :param host: Override the gateway host in the probe environment

        :returns: Dict with keys::

            connected            bool — could we reach the API at all?
            ok                   bool — overall health ok? (no broken farms,
                                         no session conflict, ≥1 healthy farm)
            duration_sec         float
            farms                {farm_name: status} where status is one of
                                 'ok', 'lazy', 'connecting', 'broken'
            session_conflict     bool — error 162 seen (another login
                                         elsewhere is bumping this Gateway)
            subscription_gate    bool — 354/10168/10186 seen (probed contract
                                         needs a sub you don't have)
            upstream_broken      bool — error 2110 (Gateway lost connectivity
                                         to IB entirely)
            connect_error        str | None
            diagnosis            list[str] — human-readable next steps
            events               list of raw error events (debug)

        Example:
            r = await MMRHelpers.ib_data_farms()
            if not r["ok"]:
                # Print diagnosis lines verbatim — they're already
                # written for human consumption.
                for line in r["diagnosis"]:
                    print(line)
                # Don't bother trying snapshot() or history calls until
                # the Gateway recovers. Restart it via:
                #     ./docker.sh -r
        """
        # Run as subprocess so this stays consistent with other helpers
        # and doesn't drag ib_async into the skill's import surface.
        cmd = _py_prefix() + [
            "python", "-m", "trader.tools.ib_health",
            *(["--host", str(host)] if host is not None else []),
            *(["--port", str(port)] if port is not None else []),
            "--timeout", str(timeout),
            "--json",
        ]
        # Total budget = listen window + connect overhead + JSON dump.
        budget = int(timeout) + 15
        loop = asyncio.get_event_loop()
        try:
            result = await loop.run_in_executor(
                None,
                lambda: _invoke(cmd, timeout=budget),
            )
        except subprocess.TimeoutExpired:
            return {
                "connected": False,
                "ok": False,
                "connect_error": f"probe timed out after {budget}s",
                "diagnosis": [f"ib_health probe wedged after {budget}s — the "
                              f"Gateway may be unreachable or the probe is "
                              f"stuck. Try `./docker.sh -r`."],
                "farms": {}, "events": [],
                "session_conflict": False,
                "subscription_gate": False,
                "upstream_broken": False,
            }
        out = (result.stdout or "").strip()
        if not out:
            return {
                "connected": False,
                "ok": False,
                "connect_error": (result.stderr or "no output").strip()[:500],
                "diagnosis": ["ib_health probe produced no output — see "
                              "stderr in the connect_error field."],
                "farms": {}, "events": [],
                "session_conflict": False,
                "subscription_gate": False,
                "upstream_broken": False,
            }
        try:
            return json.loads(out)
        except json.JSONDecodeError as e:
            return {
                "connected": False,
                "ok": False,
                "connect_error": f"non-JSON probe output: {e}",
                "diagnosis": [f"ib_health probe returned malformed JSON: "
                              f"{out[:200]}"],
                "farms": {}, "events": [],
                "session_conflict": False,
                "subscription_gate": False,
                "upstream_broken": False,
            }

    @staticmethod
    async def preflight(canary_symbol: str = "QQQ") -> dict:
        """
        One-shot capability probe — call this FIRST in any new MMR session.

        Reports which data sources actually work right now. Most LLM trajectories
        burn dozens of tool calls discovering that:

          * IB is "connected" but the paper account has no live market-data
            subscription (every ``snapshot()`` times out at 30s).
          * The Polygon plan tier doesn't include options chains
            (``options_chain()`` returns ``NOT_AUTHORIZED``).
          * Local DuckDB has the symbol registered but only minute bars,
            not daily — so ``data_query("...", bar_size="1 day")`` returns
            empty.

        Preflight probes all three in ~10–20 s and gives the LLM a capability
        matrix it can branch on without firing 7 sequential timeouts.

        :param canary_symbol: Liquid US symbol used for probes. Default "QQQ".
        :return: Dict with shape::

            {
              "trader_service": {"connected": bool, "ib_upstream": bool, "account": str},
              "ib_market_data": {"works": bool, "reason": str | None,
                                 "last_price": float | None},
              "polygon_options": {"expirations_endpoint": bool,
                                  "chain_endpoint": bool, "tier": "free|paid|none"},
              "local_data": {"symbols": int, "bar_sizes": list[str],
                             "has_daily": bool, "has_minute": bool,
                             "canary_daily_rows": int},
              "recommendations": list[str],   # human-readable next steps
            }

        Example:
            pf = await MMRHelpers.preflight()
            if not pf["ib_market_data"]["works"]:
                # Skip snapshot() loops; route through implied_move() / history_massive()
                ...
            if not pf["polygon_options"]["chain_endpoint"]:
                # Don't try options_chain — use implied_move() with realized-vol fallback
                ...
        """
        report: dict = {
            "trader_service": {"connected": False, "ib_upstream": False, "account": None},
            "ib_data_farms": {"ok": False, "farms": {}, "session_conflict": False,
                              "subscription_gate": False, "upstream_broken": False,
                              "diagnosis": []},
            "ib_market_data": {"works": False, "reason": None, "last_price": None},
            "polygon_options": {"expirations_endpoint": False, "chain_endpoint": False,
                                "tier": "none"},
            "local_data": {"symbols": 0, "bar_sizes": [], "has_daily": False,
                           "has_minute": False, "canary_daily_rows": 0},
            "recommendations": [],
        }

        # --- 1. trader_service / IB upstream ---
        try:
            s = await asyncio.wait_for(_run_cli_json("status"), timeout=20)
            d = s.get("data") or {}
            report["trader_service"]["connected"] = bool(d.get("connected"))
            report["trader_service"]["ib_upstream"] = bool(d.get("ib_upstream_connected"))
            report["trader_service"]["account"] = d.get("account")
        except (asyncio.TimeoutError, Exception) as e:
            report["trader_service"]["error"] = f"{type(e).__name__}: {e}"

        # --- 1b. IB data-farm health ---
        # Direct probe of the Gateway's market-data subsystem. This is the
        # "why" behind any future snapshot timeout — broken farm vs session
        # conflict vs subscription gate vs upstream outage. Skipped when
        # the API isn't even reachable, since the probe would also fail
        # and we already have that info from #1.
        if report["trader_service"]["connected"]:
            try:
                farms = await asyncio.wait_for(
                    MMRHelpers.ib_data_farms(timeout=8),
                    timeout=25,
                )
                report["ib_data_farms"]["ok"] = bool(farms.get("ok"))
                report["ib_data_farms"]["farms"] = dict(farms.get("farms") or {})
                report["ib_data_farms"]["session_conflict"] = bool(
                    farms.get("session_conflict")
                )
                report["ib_data_farms"]["subscription_gate"] = bool(
                    farms.get("subscription_gate")
                )
                report["ib_data_farms"]["upstream_broken"] = bool(
                    farms.get("upstream_broken")
                )
                report["ib_data_farms"]["diagnosis"] = list(
                    farms.get("diagnosis") or []
                )
            except (asyncio.TimeoutError, Exception) as e:
                report["ib_data_farms"]["error"] = f"{type(e).__name__}: {e}"

        # --- 2. IB market data canary ---
        # Only worth probing if trader_service + ib_upstream are up. Use a tight
        # 10s budget so the canary itself doesn't blow the preflight time.
        if (report["trader_service"]["connected"]
                and report["trader_service"]["ib_upstream"]):
            try:
                snap = await _run_cli_json("snapshot", canary_symbol, "--source", "ib", timeout=10)
                data = snap.get("data") if isinstance(snap, dict) else None
                if snap.get("timed_out"):
                    report["ib_market_data"]["reason"] = (
                        "snapshot timed out — paper account likely has no live "
                        "market-data subscription (or another IB session holds the lock)"
                    )
                elif (isinstance(data, dict) and data.get("source") == "ib"
                      and data.get("conId") and isinstance(data.get("last"), (int, float))
                      and math.isfinite(data["last"]) and data["last"] > 0):
                    report["ib_market_data"]["works"] = True
                    report["ib_market_data"]["last_price"] = data.get("last")
                else:
                    msg = (snap.get("message") or snap.get("error")
                           or "expected an IB snapshot with contract ID and usable price")
                    report["ib_market_data"]["reason"] = str(msg)
            except Exception as e:
                report["ib_market_data"]["reason"] = f"{type(e).__name__}: {e}"
        else:
            report["ib_market_data"]["reason"] = (
                "trader_service or IB upstream not connected"
            )

        # --- 3. Polygon options tier probes ---
        # options expirations is a free endpoint on Polygon's cheapest tier;
        # options chain requires the paid tier. Probing both lets us label
        # the plan as "free" / "paid" / "none".
        try:
            exps = await _run_cli_json("options", "expirations", canary_symbol, timeout=20)
            data = exps.get("data") if isinstance(exps, dict) else None
            if isinstance(data, list) and len(data) > 0:
                report["polygon_options"]["expirations_endpoint"] = True
        except Exception:
            pass
        try:
            chain = await _run_cli_json(
                "options", "chain", canary_symbol, "--strike-min", "10000",
                "--strike-max", "10001", timeout=20,
            )
            msg = (chain.get("message") or "") if isinstance(chain, dict) else str(chain)
            if "NOT_AUTHORIZED" in msg:
                report["polygon_options"]["chain_endpoint"] = False
            elif chain.get("success") is not False or "No chain data" in msg:
                # Either an empty result (no strikes in 10000–10001 range, which
                # the CLI answers as a failure) or actual data — the endpoint is
                # reachable either way.
                report["polygon_options"]["chain_endpoint"] = True
        except Exception:
            pass
        if report["polygon_options"]["chain_endpoint"]:
            report["polygon_options"]["tier"] = "paid"
        elif report["polygon_options"]["expirations_endpoint"]:
            report["polygon_options"]["tier"] = "free"
        else:
            report["polygon_options"]["tier"] = "none"

        # --- 4. Local DuckDB inventory ---
        try:
            summ = await _run_cli_json("data", "summary", timeout=15)
            entries = summ.get("data") or []
            symbols = {e.get("symbol") for e in entries if isinstance(e, dict)}
            bar_sizes = {e.get("bar_size") for e in entries if isinstance(e, dict)}
            report["local_data"]["symbols"] = len(symbols)
            report["local_data"]["bar_sizes"] = sorted(b for b in bar_sizes if b)
            report["local_data"]["has_daily"] = "1 day" in bar_sizes
            report["local_data"]["has_minute"] = "1 min" in bar_sizes
        except Exception:
            pass

        # Probe the canary's actual stored daily-bar count (data summary lists
        # symbol×bar_size start/end but the start date often reflects contract
        # registration, not actual stored bars — so do a real read).
        try:
            q = await _run_cli_json(
                "data", "query", canary_symbol,
                "--bar-size", "1 day", "--days", "365", timeout=15,
            )
            qd = q.get("data") if isinstance(q, dict) else None
            if isinstance(qd, list):
                report["local_data"]["canary_daily_rows"] = len(qd)
        except Exception:
            pass

        # --- 5. Recommendations ---
        recs: list[str] = []
        ts = report["trader_service"]
        if not ts["connected"]:
            recs.append(
                "trader_service is unreachable — start it with "
                "`./run.sh start` (see `./run.sh --help`) and re-run preflight."
            )
        elif not ts["ib_upstream"]:
            recs.append(
                "IB Gateway is not connected to IBKR — resolve/snapshot/buy/sell "
                "will all fail. Check Gateway login / 2FA."
            )
        elif not report["ib_market_data"]["works"]:
            recs.append(
                "IB live market data is unavailable. Avoid snapshot() / "
                "snapshots_batch() loops. Use history_massive() or "
                "data_query() for prices, and implied_move() for vol/move estimates."
            )

        if report["polygon_options"]["tier"] == "none":
            recs.append(
                "Polygon API key is missing or invalid. options_* helpers will "
                "fail; implied_move() will fall back to realized-vol from local "
                "OHLCV (lower confidence)."
            )
        elif report["polygon_options"]["tier"] == "free":
            recs.append(
                "Polygon plan covers options_expirations only. options_chain "
                "and options_snapshot return NOT_AUTHORIZED — implied_move() "
                "will fall back to realized-vol."
            )

        # If the farm probe surfaced a hard fail, lift its diagnosis lines
        # to the top of recommendations — they're the most actionable.
        if not report["ib_data_farms"]["ok"] and report["ib_data_farms"]["diagnosis"]:
            for d in report["ib_data_farms"]["diagnosis"]:
                recs.append(d)

        if not report["local_data"]["has_daily"]:
            recs.append(
                "No 1-day local OHLCV. Run "
                "`data_download(symbols=[...], bar_size='1 day', days=365)` "
                "before any vol/move analysis."
            )
        elif report["local_data"]["canary_daily_rows"] < 30:
            recs.append(
                f"Only {report['local_data']['canary_daily_rows']} daily bars "
                f"locally for {canary_symbol}. Realized-vol estimates need ≥20. "
                f"Top up via history_massive(symbol='...', prev_days=90)."
            )

        report["recommendations"] = recs
        return report
    # ------------------------------------------------------------------
    # Symbol Resolution & Market Data
    # ------------------------------------------------------------------

    @staticmethod
    async def resolve(symbol: str, sectype: str = "STK",
                      exchange: str = "", currency: str = "") -> dict:
        """
        Resolve a symbol to IB contract details (conId, exchange, secType, etc).
        Returns JSON dict. Requires trader_service to be running.

        :param symbol: Stock ticker or conId (e.g. "AMD", "265598")
        :param sectype: Security type (STK, CASH, OPT, FUT, etc.)
        :param exchange: Exchange hint for international stocks (e.g. "ASX", "TSE")
        :param currency: Currency hint (e.g. "AUD", "JPY")
        :return: Dict with conId, symbol, secType, exchange, primaryExchange, currency, longName

        Example:
        result = await MMRHelpers.resolve("AMD")
        # result["data"] → [{"conId": 4391, "symbol": "AMD", ...}]
        result = await MMRHelpers.resolve("BHP", exchange="ASX", currency="AUD")
        """
        args = ["resolve", symbol, "--sectype", sectype]
        if exchange:
            args.extend(["--exchange", exchange])
        if currency:
            args.extend(["--currency", currency])
        return await _run_cli_json(*args)

    @staticmethod
    async def snapshot(symbol: str, delayed: bool = False,
                       exchange: str = "", currency: str = "",
                       source: str = "ib",
                       timeout: int = 12) -> dict:
        """
        Get a price snapshot for a symbol (bid, ask, last, OHLC, volume).
        Returns JSON dict with price data. Requires trader_service to be running.

        IMPORTANT: many IB paper accounts lack live market-data subscriptions —
        in that case ``snapshot()`` times out (default 12s) and returns
        ``{"data": None, "error": "...", "timed_out": True}``. Run
        ``MMRHelpers.preflight()`` once at session start to find out before
        firing 7 sequential snapshot calls.

        :param symbol: Stock ticker (e.g. "AMD")
        :param delayed: Use delayed market data (default False)
        :param exchange: Exchange hint for international stocks (e.g. "ASX")
        :param currency: Currency hint (e.g. "AUD")
        :param timeout: Max seconds to wait. Default 12 (the trader_service RPC
            itself caps at 30s; setting timeout < 30 lets us bail out early
            when IB market data is gated, which is a common paper-account
            failure mode).
        :return: Dict with bid, ask, last, open, high, low, close, volume, etc.

        Example:
        result = await MMRHelpers.snapshot("AAPL")
        # result["data"]["last"] → 150.25
        # result["data"]["bid"] → 150.20
        result = await MMRHelpers.snapshot("BHP", exchange="ASX", currency="AUD")
        """
        args = ["snapshot", symbol]
        if delayed:
            args.append("--delayed")
        if exchange:
            args.extend(["--exchange", exchange])
        if currency:
            args.extend(["--currency", currency])
        if source:
            args.extend(["--source", source])
        return await _run_cli_json(*args, timeout=timeout)

    @staticmethod
    async def snapshots_batch(
        symbols: List[str],
        exchange: str = "",
        currency: str = "",
        source: str = "ib",
        timeout: int = 60,
    ) -> dict:
        """
        Get price snapshots for multiple symbols in one call.
        Much faster than calling snapshot() in a loop (~4s vs ~4s per symbol).
        Returns JSON dict with list of snapshot dicts.
        Requires trader_service to be running.

        :param symbols: List of ticker strings (e.g. ["BHP", "CBA", "NAB"])
        :param exchange: Exchange hint for all symbols (e.g. "ASX")
        :param currency: Currency hint for all symbols (e.g. "AUD")
        :param timeout: Max seconds to wait. Default 60. As with ``snapshot()``,
            paper accounts without IB market-data subs will time out — call
            ``preflight()`` first to detect this.
        :return: Dict with list of snapshots, each containing bid, ask, last, open, high, low, close

        Example:
        result = await MMRHelpers.snapshots_batch(["BHP", "CBA", "NAB"], exchange="ASX", currency="AUD")
        # result["data"] → [{"symbol": "BHP", "last": 50.15, "bid": 50.14, ...}, ...]
        """
        args = ["snapshot-batch"] + symbols
        if exchange:
            args.extend(["--exchange", exchange])
        if currency:
            args.extend(["--currency", currency])
        if source:
            args.extend(["--source", source])
        return await _run_cli_json(*args, timeout=timeout)

    @staticmethod
    async def depth(symbol: str, rows: int = 5,
                    exchange: str = "", currency: str = "",
                    smart: bool = False, no_chart: bool = False) -> str:
        """
        Get Level 2 market depth (order book) for a symbol.
        Returns a Rich table + PNG chart saved to ~/.local/share/mmr/depth/.
        Requires trader_service to be running.

        :param symbol: Stock ticker (e.g. "AAPL")
        :param rows: Number of price levels per side (default 5, max 5)
        :param exchange: Exchange hint for international stocks (e.g. "ASX")
        :param currency: Currency hint (e.g. "AUD")
        :param smart: Use SMART depth aggregation
        :param no_chart: Skip PNG chart generation
        :return: Order book table + chart path. JSON mode returns {data, chart_path}

        Example:
        result = await MMRHelpers.depth("AAPL")
        result = await MMRHelpers.depth("BHP", exchange="ASX", currency="AUD")
        """
        args = ["depth", symbol, "--rows", str(rows)]
        if exchange:
            args.extend(["--exchange", exchange])
        if currency:
            args.extend(["--currency", currency])
        if smart:
            args.append("--smart")
        if no_chart:
            args.append("--no-chart")
        args.append("--no-open")  # never open Preview from LLM context
        return await _run_cli(*args)

    @staticmethod
    async def depth_json(symbol: str, rows: int = 5,
                         exchange: str = "", currency: str = "",
                         smart: bool = False) -> dict:
        """
        Get Level 2 market depth as JSON with a chart PNG path.
        Returns {"data": {symbol, conId, bids, asks, bid, ask, last, ...}, "chart_path": "/path/to/png"}.
        The chart_path points to a PNG image that can be read as a file for visual analysis.
        Requires trader_service to be running.

        :param symbol: Stock ticker (e.g. "AAPL")
        :param rows: Number of price levels per side (default 5)
        :param exchange: Exchange hint for international stocks (e.g. "ASX")
        :param currency: Currency hint (e.g. "AUD")
        :param smart: Use SMART depth aggregation
        :return: Dict with order book data and chart_path to PNG file

        Example:
        result = await MMRHelpers.depth_json("AAPL")
        # result["data"]["bids"] → [{price, size, marketMaker}, ...]
        # result["chart_path"] → "/Users/.../.local/share/mmr/depth/AAPL_20260315_161253.png"
        """
        args = ["depth", symbol, "--rows", str(rows), "--no-open"]
        if exchange:
            args.extend(["--exchange", exchange])
        if currency:
            args.extend(["--currency", currency])
        if smart:
            args.append("--smart")
        return await _run_cli_json(*args)

    # ------------------------------------------------------------------
    # Trading
    # ------------------------------------------------------------------

    @staticmethod
    async def buy(
        symbol: str,
        quantity: Optional[float] = None,
        amount: Optional[float] = None,
        limit_price: Optional[float] = None,
        market: bool = False,
        sectype: str = "STK",
        exchange: str = "",
        currency: str = "",
    ) -> str:
        """
        Place a buy order. Must specify either market=True or limit_price.
        Must specify either quantity (shares) or amount (dollar value).
        Requires trader_service to be running.

        :param symbol: Stock ticker (e.g. "AMD")
        :param quantity: Number of shares to buy
        :param amount: Dollar amount to buy
        :param limit_price: Limit price (omit for market order)
        :param market: True for market order
        :param sectype: Security type (STK, CASH, etc.)
        :param exchange: Exchange hint for international stocks (e.g. "ASX")
        :param currency: Currency hint (e.g. "AUD")

        Example:
        result = await MMRHelpers.buy("AMD", market=True, quantity=10)
        result = await MMRHelpers.buy("AMD", market=True, amount=500.0)
        result = await MMRHelpers.buy("BHP", market=True, quantity=100, exchange="ASX", currency="AUD")
        """
        args = ["buy", symbol]
        if market:
            args.append("--market")
        if limit_price is not None:
            args.extend(["--limit", str(limit_price)])
        if quantity is not None:
            args.extend(["--quantity", str(quantity)])
        if amount is not None:
            args.extend(["--amount", str(amount)])
        if sectype != "STK":
            args.extend(["--sectype", sectype])
        if exchange:
            args.extend(["--exchange", exchange])
        if currency:
            args.extend(["--currency", currency])
        return await _run_cli(*args, timeout=_ORDER_BUDGET_S)

    @staticmethod
    async def sell(
        symbol: str,
        quantity: Optional[float] = None,
        amount: Optional[float] = None,
        limit_price: Optional[float] = None,
        market: bool = False,
        sectype: str = "STK",
        exchange: str = "",
        currency: str = "",
    ) -> str:
        """
        Place a sell order. Must specify either market=True or limit_price.
        Must specify either quantity (shares) or amount (dollar value).
        Requires trader_service to be running.

        :param symbol: Stock ticker (e.g. "AMD")
        :param quantity: Number of shares to sell
        :param amount: Dollar amount to sell
        :param limit_price: Limit price (omit for market order)
        :param market: True for market order
        :param sectype: Security type (STK, CASH, etc.)
        :param exchange: Exchange hint for international stocks (e.g. "ASX")
        :param currency: Currency hint (e.g. "AUD")

        Example:
        result = await MMRHelpers.sell("AMD", market=True, quantity=10)
        result = await MMRHelpers.sell("BHP", market=True, quantity=50, exchange="ASX", currency="AUD")
        """
        args = ["sell", symbol]
        if market:
            args.append("--market")
        if limit_price is not None:
            args.extend(["--limit", str(limit_price)])
        if quantity is not None:
            args.extend(["--quantity", str(quantity)])
        if amount is not None:
            args.extend(["--amount", str(amount)])
        if sectype != "STK":
            args.extend(["--sectype", sectype])
        if exchange:
            args.extend(["--exchange", exchange])
        if currency:
            args.extend(["--currency", currency])
        return await _run_cli(*args, timeout=_ORDER_BUDGET_S)

    @staticmethod
    async def cancel(order_id: int) -> str:
        """
        Cancel a single order by its order ID.
        Requires trader_service to be running.

        :param order_id: The order ID to cancel

        Example:
        result = await MMRHelpers.cancel(12345)
        """
        return await _run_cli("cancel", str(order_id), timeout=_ORDER_BUDGET_S)

    @staticmethod
    async def cancel_all() -> str:
        """
        Cancel all open orders.
        Requires trader_service to be running.

        Example:
        result = await MMRHelpers.cancel_all()
        """
        return await _run_cli("cancel-all", timeout=_ORDER_BUDGET_S)

    # ------------------------------------------------------------------
    # Strategies
    # ------------------------------------------------------------------

    @staticmethod
    async def strategies() -> dict:
        """
        List all configured strategies with their state, bar_size, conids.
        Requires trader_service to be running.

        Returns a dict ``{"data": [{...}, ...], "title": "Strategies (...)"}``
        with one record per strategy. Records carry the same columns the
        CLI's pretty-printed table shows: name, state, bar_size, conids,
        class_name, etc.

        Example:
        result = await MMRHelpers.strategies()
        for row in result.get("data", []):
            print(row["name"], row["state"])
        """
        return await _run_cli_json("strategies")

    @staticmethod
    async def strategy_provenance(name: str) -> dict:
        """
        Trace a deployed strategy back to its source backtest run + sweep,
        and surface the diff between deployed params and the source run\'s
        params. Closes the "is this strategy actually using the winning
        params?" loop in one call.

        Lookup order:
          1. Read ``~/.config/mmr/strategy_runtime.yaml`` (or the active
             config) for a strategy whose ``name`` matches.
          2. Prefer a structured ``source_run_id:`` field on the strategy
             definition. Fall back to regex-extracting "run NNN" from the
             ``description`` (the historical convention).
          3. Look up that run in the local backtest store; pull params,
             metrics, and ``sweep_id``.
          4. Diff deployed ``params`` against source ``params`` and
             include a ``params_match`` flag.

        Does NOT require any service.

        Returns:
            {
                "strategy_name": str,
                "found": bool,                          # found in YAML
                "deployed_params": dict | None,
                "deployed_class_name": str | None,
                "source_run_id": int | None,
                "source_lookup_method": "yaml_field" | "description_regex" | None,
                "source_class_name": str | None,
                "source_params": dict | None,
                "source_sweep_id": int | None,
                "source_score": dict | None,            # {sharpe, return, drawdown, ...}
                "params_match": bool | None,            # True/False/None (None if source not found)
                "params_diff": list[dict] | None,       # [{key, deployed, source}]
            }

        Example:
            r = await MMRHelpers.strategy_provenance("orb_xlk")
            if r.get("params_match") is False:
                print("DRIFT:", r["params_diff"])
        """
        script = (
            "import json, os, re, sys\n"
            "import yaml\n"
            "from pathlib import Path\n"
            "from trader.data.backtest_store import BacktestStore\n"
            "from trader.container import Container\n"
            "\n"
            "name = " + repr(name) + "\n"
            "out = {'strategy_name': name, 'found': False,\n"
            "       'deployed_params': None, 'deployed_class_name': None,\n"
            "       'source_run_id': None, 'source_lookup_method': None,\n"
            "       'source_class_name': None, 'source_params': None,\n"
            "       'source_sweep_id': None, 'source_score': None,\n"
            "       'params_match': None, 'params_diff': None}\n"
            "\n"
            "# Locate strategy_runtime.yaml — try $HOME/.config/mmr first,\n"
            "# then the repo's config_defaults as a fallback.\n"
            "candidates = [\n"
            "    Path.home() / '.config' / 'mmr' / 'strategy_runtime.yaml',\n"
            "    Path(__file__).resolve().parent / 'config_defaults' / 'strategy_runtime.yaml'\n"
            "    if False else None,\n"
            "]\n"
            "candidates = [c for c in candidates if c]\n"
            "for c in (Path.home() / '.config' / 'mmr' / 'strategy_runtime.yaml',):\n"
            "    if c.exists():\n"
            "        candidates = [c]; break\n"
            "if not candidates:\n"
            "    print(json.dumps(out)); sys.exit(0)\n"
            "\n"
            "with open(candidates[0]) as fh:\n"
            "    cfg = yaml.safe_load(fh) or {}\n"
            "strat = next((s for s in (cfg.get('strategies') or []) if s.get('name') == name), None)\n"
            "if not strat:\n"
            "    print(json.dumps(out)); sys.exit(0)\n"
            "\n"
            "out['found'] = True\n"
            "out['deployed_params'] = strat.get('params') or {}\n"
            "out['deployed_class_name'] = strat.get('class_name')\n"
            "\n"
            "# Resolve source_run_id\n"
            "rid = strat.get('source_run_id')\n"
            "if isinstance(rid, int):\n"
            "    out['source_run_id'] = rid\n"
            "    out['source_lookup_method'] = 'yaml_field'\n"
            "else:\n"
            "    desc = strat.get('description') or ''\n"
            "    m = re.search(r'\\brun\\s+(\\d+)\\b', desc, re.IGNORECASE)\n"
            "    if m:\n"
            "        out['source_run_id'] = int(m.group(1))\n"
            "        out['source_lookup_method'] = 'description_regex'\n"
            "\n"
            "# Look up the backtest record\n"
            "if out['source_run_id'] is not None:\n"
            "    container = Container.instance()\n"
            "    cfg2 = container.config()\n"
            "    bt_path = cfg2.get('duckdb_path') or os.path.expanduser('~/.local/share/mmr/data/mmr.duckdb')\n"
            "    store = BacktestStore(bt_path)\n"
            "    rec = store.get(out['source_run_id'])\n"
            "    if rec is not None:\n"
            "        out['source_class_name'] = rec.class_name\n"
            "        out['source_params'] = rec.params or {}\n"
            "        out['source_sweep_id'] = rec.sweep_id\n"
            "        out['source_score'] = {\n"
            "            'total_return': rec.total_return,\n"
            "            'sharpe_ratio': rec.sharpe_ratio,\n"
            "            'sortino_ratio': rec.sortino_ratio,\n"
            "            'max_drawdown': rec.max_drawdown,\n"
            "            'profit_factor': rec.profit_factor,\n"
            "            'win_rate': rec.win_rate,\n"
            "            'total_trades': rec.total_trades,\n"
            "        }\n"
            "        # Diff\n"
            "        dep = out['deployed_params'] or {}\n"
            "        src = out['source_params'] or {}\n"
            "        keys = sorted(set(dep) | set(src))\n"
            "        diff = [{'key': k, 'deployed': dep.get(k), 'source': src.get(k)}\n"
            "                for k in keys if dep.get(k) != src.get(k)]\n"
            "        out['params_diff'] = diff\n"
            "        out['params_match'] = (len(diff) == 0)\n"
            "\n"
            "print(json.dumps(out, default=str))\n"
        )
        raw = await _run_sdk_script(script, timeout=30)
        try:
            # The script prints exactly one JSON line on success; logs may
            # also be present, so take the last well-formed json object.
            for line in reversed((raw or '').splitlines()):
                line = line.strip()
                if line.startswith('{') and line.endswith('}'):
                    return json.loads(line)
            return {"error": "no JSON output", "raw": (raw or "")[:500]}
        except Exception as ex:
            return {"error": f"{type(ex).__name__}: {ex}", "raw": (raw or "")[:500]}

    @staticmethod
    async def enable_strategy(name: str) -> str:
        """
        Enable a strategy by name.
        Requires trader_service to be running.

        :param name: Strategy name

        Example:
        result = await MMRHelpers.enable_strategy("smi_crossover")
        """
        return await _run_cli("strategies", "enable", name, timeout=_STRATEGY_CONTROL_BUDGET_S)

    @staticmethod
    async def disable_strategy(name: str) -> str:
        """
        Disable a strategy by name.
        Requires trader_service to be running.

        :param name: Strategy name

        Example:
        result = await MMRHelpers.disable_strategy("smi_crossover")
        """
        return await _run_cli("strategies", "disable", name, timeout=_ORDER_BUDGET_S)

    @staticmethod
    async def reload_strategies() -> str:
        """
        Reload strategies from YAML config and re-subscribe to instruments.
        Triggers immediate reconciliation without waiting for the 30-second cycle.
        Requires trader_service to be running.

        Example:
        result = await MMRHelpers.reload_strategies()
        """
        return await _run_cli("strategies", "reload", timeout=_STRATEGY_CONTROL_BUDGET_S)

    # ------------------------------------------------------------------
    # Universe Management (most commands work without trader_service)
    # ------------------------------------------------------------------

    @staticmethod
    async def universe_list() -> str:
        """
        List all universes with their symbol counts.
        Does NOT require trader_service.

        Example:
        result = await MMRHelpers.universe_list()
        """
        return await _run_cli("universe", "list")

    @staticmethod
    async def universe_show(name: str) -> str:
        """
        Show all symbols in a universe with conId, symbol, secType, exchange, etc.
        Does NOT require trader_service.

        :param name: Universe name (e.g. "nasdaq_top25", "portfolio")

        Example:
        result = await MMRHelpers.universe_show("portfolio")
        """
        return await _run_cli("universe", "show", name)

    @staticmethod
    async def universe_create(name: str) -> str:
        """
        Create a new empty universe.
        Does NOT require trader_service.

        :param name: Name for the new universe

        Example:
        result = await MMRHelpers.universe_create("my_watchlist")
        """
        return await _run_cli("universe", "create", name)

    @staticmethod
    async def universe_delete(name: str) -> str:
        """
        Delete a universe. Automatically confirms deletion (no interactive prompt).
        Does NOT require trader_service.

        :param name: Universe name to delete

        Example:
        result = await MMRHelpers.universe_delete("old_universe")
        """
        def the_deletion() -> subprocess.CompletedProcess:
            # Pipe "y" to auto-confirm the deletion prompt
            cmd = _py_prefix() + ["python", "-m", "trader.mmr_cli", "universe", "delete", name]
            return subprocess.run(
                cmd,
                input="y\n",
                capture_output=True,
                text=True,
                cwd=_STARTED_IN,
                timeout=15,
                env=_child_env(),
            )

        try:
            # Off the event loop, by the hand-off every other helper uses. Until
            # 2026-12-15 the command was run here, inside the coroutine, and the
            # agent's whole loop stood still for up to 15 s (BUG-352).
            async with _CLI_SLOTS:
                result = await asyncio.to_thread(the_deletion)
        except subprocess.TimeoutExpired:
            # The deletion may have happened: the verdict every other helper gives
            # (BUG-75), where this one let the exception out.
            return _unknown_verdict(["universe", "delete"], 15)
        output = (result.stdout + result.stderr).strip()
        output = re.sub(r'\x1b\[[0-9;]*[a-zA-Z]', '', output)
        return output

    @staticmethod
    async def universe_add(
        name: str,
        symbols: List[str],
        exchange: str = "",
        currency: str = "",
        sectype: str = "STK",
    ) -> str:
        """Resolve symbols via IB and add them to a universe. Creates
        the universe if missing. REQUIRES trader_service.

        **Always pass ``exchange`` + ``currency`` for non-US listings**,
        otherwise resolve() defaults to USD/SMART and silently picks the
        wrong contract (e.g. a US-listed ADR instead of the ASX primary)
        or fails outright. ASX → ``exchange="ASX", currency="AUD"``;
        SEHK → ``HKD``; Tokyo → ``"TSEJ", "JPY"``; CA → ``"TSE" or "VENTURE", "CAD"``.

        Example:
        # US (defaults OK)
        await MMRHelpers.universe_add("tech", ["AAPL", "MSFT", "NVDA"])
        # ASX (MUST specify exchange + currency)
        await MMRHelpers.universe_add("asx_watch", ["BHP", "RIO", "STO", "WDS"],
                                        exchange="ASX", currency="AUD")
        """
        args = ["universe", "add", name] + symbols
        if exchange:
            args.extend(["--exchange", exchange])
        if currency:
            args.extend(["--currency", currency])
        if sectype and sectype != "STK":
            args.extend(["--sectype", sectype])
        return await _run_cli(*args, timeout=120)

    @staticmethod
    async def universe_remove(name: str, symbol: str, conid: Optional[int] = None) -> str:
        """
        Remove a symbol from a universe.
        Does NOT require trader_service.

        :param name: Universe name
        :param symbol: Symbol to remove (e.g. "MSFT"; a ticker, never a conId)
        :param conid: The listing to remove, by conId. Required when the ticker
            has two listings in that universe: without it the command removes
            nothing and lists them.

        Example:
        result = await MMRHelpers.universe_remove("tech_stocks", "INTC")
        result = await MMRHelpers.universe_remove("watch", "BHP", conid=4036812)
        """
        args = ["universe", "remove", name, symbol]
        if conid is not None:
            args.extend(["--conid", str(conid)])
        return await _run_cli(*args)

    @staticmethod
    async def universe_import(name: str, csv_file: str) -> str:
        """
        Bulk import symbols into a universe from a CSV file.
        CSV must have a header with SecurityDefinition fields.
        At minimum: symbol,exchange,conId,secType,primaryExchange,currency.
        Does NOT require trader_service.

        :param name: Universe name
        :param csv_file: Path to CSV file

        Example:
        result = await MMRHelpers.universe_import("my_universe", "/path/to/symbols.csv")
        """
        return await _run_cli("universe", "import", name, csv_file)

    # ------------------------------------------------------------------
    # Financial Statements (no trader_service needed, uses Massive.com API)
    # ------------------------------------------------------------------

    @staticmethod
    async def balance_sheet(
        symbol: str,
        limit: int = 4,
        timeframe: str = "quarterly",
        source: str = "massive",
    ) -> str:
        """
        Get balance sheet data. Does NOT require trader_service.

        :param symbol: Stock ticker (e.g. "AAPL")
        :param limit: Number of periods to return (default 4)
        :param timeframe: "quarterly" or "annual" (default "quarterly")
        :param source: "massive" (default) or "twelvedata" — see
            references/DATA.md for coverage/cost differences. TwelveData
            statements have deeper line-item detail but cost ~100 credits
            per call on a Grow plan.

        Example:
        result = await MMRHelpers.balance_sheet("AAPL")
        result = await MMRHelpers.balance_sheet("NVDA", limit=8, timeframe="annual")
        result = await MMRHelpers.balance_sheet("AAPL", source="twelvedata")
        """
        args = ["financials", "balance", symbol, "--limit", str(limit),
                "--timeframe", timeframe, "--source", source]
        return await _run_cli(*args)

    @staticmethod
    async def income_statement(
        symbol: str,
        limit: int = 4,
        timeframe: str = "quarterly",
        source: str = "massive",
    ) -> str:
        """
        Get income statement data. Does NOT require trader_service.

        :param symbol: Stock ticker (e.g. "AAPL")
        :param limit: Number of periods to return (default 4)
        :param timeframe: "quarterly" or "annual" (default "quarterly")
        :param source: "massive" (default) or "twelvedata"

        Example:
        result = await MMRHelpers.income_statement("AAPL")
        result = await MMRHelpers.income_statement("NVDA", limit=8, timeframe="annual")
        """
        args = ["financials", "income", symbol, "--limit", str(limit),
                "--timeframe", timeframe, "--source", source]
        return await _run_cli(*args)

    @staticmethod
    async def cash_flow(
        symbol: str,
        limit: int = 4,
        timeframe: str = "quarterly",
        source: str = "massive",
    ) -> str:
        """
        Get cash flow statement data. Does NOT require trader_service.

        :param symbol: Stock ticker (e.g. "AAPL")
        :param limit: Number of periods to return (default 4)
        :param timeframe: "quarterly" or "annual" (default "quarterly")
        :param source: "massive" (default) or "twelvedata"

        Example:
        result = await MMRHelpers.cash_flow("MSFT")
        result = await MMRHelpers.cash_flow("AAPL", limit=8, timeframe="annual")
        """
        args = ["financials", "cashflow", symbol, "--limit", str(limit),
                "--timeframe", timeframe, "--source", source]
        return await _run_cli(*args)

    @staticmethod
    async def filing_section(
        symbol: str,
        section: str = "business",
        limit: int = 1,
    ) -> str:
        """
        Get 10-K filing section text from Massive.com.
        Returns the full text of the specified section from SEC 10-K filings.
        Does NOT require trader_service. Requires massive_api_key in config.

        :param symbol: Stock ticker (e.g. "AAPL")
        :param section: "business" or "risk_factors" (default "business")
        :param limit: Number of filings to return (default 1, most recent)

        Example:
        result = await MMRHelpers.filing_section("AAPL", section="business")
        result = await MMRHelpers.filing_section("NVDA", section="risk_factors")
        """
        args = ["financials", "filing", symbol, "--section", section, "--limit", str(limit)]
        return await _run_cli(*args, timeout=60)

    @staticmethod
    async def ratios(symbol: str, source: str = "massive") -> str:
        """
        Get financial ratios / key statistics. Does NOT require trader_service.

        - ``source="massive"`` (default): ~11 TTM fields from Polygon-style
          ratios (P/E, P/B, P/S, EV/EBITDA, ROA, ROE, D/E, dividend yield,
          EPS, market cap, free cash flow).
        - ``source="twelvedata"``: ~60 flat-keyed fields — valuations,
          margins, income statement TTM, balance sheet MRQ, cash flow TTM,
          share statistics, 52-week price summary, dividend history,
          split history. Significantly richer, but each call costs ~100
          TwelveData credits (Grow plan = 610/min).

        :param symbol: Stock ticker (e.g. "AAPL")
        :param source: "massive" (default) or "twelvedata"

        Example:
        result = await MMRHelpers.ratios("AAPL")
        deep = await MMRHelpers.ratios("AAPL", source="twelvedata")
        """
        return await _run_cli("financials", "ratios", symbol, "--source", source)

    # ------------------------------------------------------------------
    # Historical Data
    # ------------------------------------------------------------------

    @staticmethod
    async def history_massive(
        symbol: Optional[str] = None,
        universe: Optional[str] = None,
        bar_size: str = "1 day",
        prev_days: int = 30,
        timeout: int = 300,
    ) -> str:
        """
        Download historical data from Massive.com.
        Must specify either symbol or universe.
        Does NOT require trader_service.

        :param symbol: Single symbol (e.g. "AAPL")
        :param universe: Universe name (e.g. "portfolio")
        :param bar_size: Bar size (default "1 day")
        :param prev_days: Days of history to download (default 30)
        :param timeout: Seconds before the CLI subprocess is killed. Bump
            this for universes with many symbols or 1-min pulls.

        Example:
        result = await MMRHelpers.history_massive(symbol="AAPL", bar_size="1 day", prev_days=30)
        result = await MMRHelpers.history_massive(universe="portfolio", prev_days=60)
        """
        args = ["history", "massive", "--bar_size", bar_size, "--prev_days", str(prev_days)]
        if symbol:
            args.extend(["--symbol", symbol])
        if universe:
            args.extend(["--universe", universe])
        return await _run_cli(*args, timeout=timeout)

    @staticmethod
    async def history_twelvedata(
        symbol: Optional[str] = None,
        universe: Optional[str] = None,
        bar_size: str = "1 day",
        prev_days: int = 30,
        timeout: int = 300,
    ) -> str:
        """
        Download historical data from TwelveData via data_service.
        Requires trader_service + data_service running (RPC path) and
        twelvedata_api_key configured (trader.yaml or TWELVEDATA_API_KEY
        env var).

        Coverage difference vs history_massive: TwelveData intraday
        (1/5/15/30-min) includes pre-market (from 04:00 ET) + post-market
        (to 19:59 ET) bars by default. Massive is 24h. Daily+ is a single
        bar per session in both cases.

        Requires data_service running. For no-service direct pulls, use
        ``data_download(symbols, source="twelvedata")`` instead.

        :param symbol: Single symbol (e.g. "AAPL")
        :param universe: Universe name (e.g. "portfolio")
        :param bar_size: Bar size (default "1 day"). Extended-hours is only
            added to intraday (1/5/15/30-min) bars — daily+ ignores it.
        :param prev_days: Days of history to download (default 30)
        :param timeout: Seconds before the CLI subprocess is killed.

        Example:
        result = await MMRHelpers.history_twelvedata(symbol="AAPL", bar_size="1 min", prev_days=30)
        """
        args = ["history", "twelvedata", "--bar_size", bar_size, "--prev_days", str(prev_days)]
        if symbol:
            args.extend(["--symbol", symbol])
        if universe:
            args.extend(["--universe", universe])
        return await _run_cli(*args, timeout=timeout)

    @staticmethod
    async def history_ib(
        symbol: Optional[str] = None,
        universe: Optional[str] = None,
        bar_size: str = "1 min",
        prev_days: int = 5,
        timeout: int = 300,
    ) -> str:
        """
        Download historical data from Interactive Brokers.
        Must specify either symbol or universe.
        Does NOT require trader_service but does need IB Gateway running.

        :param symbol: Single symbol (e.g. "AAPL")
        :param universe: Universe name (e.g. "portfolio")
        :param bar_size: Bar size (default "1 min")
        :param prev_days: Days of history to download (default 5)
        :param timeout: Seconds before the CLI subprocess is killed. IB pacing
            limits apply; bump well past 300s for universe-scale pulls.

        Example:
        result = await MMRHelpers.history_ib(symbol="AAPL", bar_size="1 min", prev_days=5)
        """
        args = ["history", "ib", "--bar_size", bar_size, "--prev_days", str(prev_days)]
        if symbol:
            args.extend(["--symbol", symbol])
        if universe:
            args.extend(["--universe", universe])
        return await _run_cli(*args, timeout=timeout)

    # ------------------------------------------------------------------
    # Options
    # ------------------------------------------------------------------

    @staticmethod
    async def options_expirations(symbol: str) -> str:
        """
        Get available expiration dates for a symbol's options.
        Shows dates with days-to-expiration (DTE).
        Does NOT require trader_service. Requires massive_api_key in config.

        :param symbol: Stock ticker (e.g. "AAPL")

        Example:
        result = await MMRHelpers.options_expirations("AAPL")
        """
        return await _run_cli("options", "expirations", symbol)

    @staticmethod
    async def options_chain(
        symbol: str,
        expiration: Optional[str] = None,
        contract_type: Optional[str] = None,
        strike_min: Optional[float] = None,
        strike_max: Optional[float] = None,
    ) -> str:
        """
        Get options chain snapshot for a symbol.
        Shows strike, bid, ask, mid, last, volume, open interest, IV, greeks, break-even.
        Does NOT require trader_service. Requires massive_api_key in config.

        :param symbol: Stock ticker (e.g. "AAPL")
        :param expiration: Filter by expiration date (YYYY-MM-DD). Default: nearest.
        :param contract_type: Filter by "call" or "put"
        :param strike_min: Minimum strike price
        :param strike_max: Maximum strike price

        Example:
        result = await MMRHelpers.options_chain("AAPL", expiration="2026-03-20", contract_type="call")
        result = await MMRHelpers.options_chain("AAPL", strike_min=200, strike_max=250)
        """
        args = ["options", "chain", symbol]
        if expiration:
            args.extend(["-e", expiration])
        if contract_type:
            args.extend(["--type", contract_type])
        if strike_min is not None:
            args.extend(["--strike-min", str(strike_min)])
        if strike_max is not None:
            args.extend(["--strike-max", str(strike_max)])
        return await _run_cli(*args)

    @staticmethod
    async def options_snapshot(option_ticker: str) -> str:
        """
        Get detailed snapshot for a single option contract.
        Shows greeks, bid/ask, IV, open interest, break-even, underlying price.
        Does NOT require trader_service. Requires massive_api_key in config.

        :param option_ticker: Massive option ticker (e.g. "O:AAPL260320C00250000")

        Example:
        result = await MMRHelpers.options_snapshot("O:AAPL260320C00250000")
        """
        return await _run_cli("options", "snapshot", option_ticker)

    @staticmethod
    async def options_implied(
        symbol: str,
        expiration: str,
        risk_free_rate: float = 0.05,
    ) -> str:
        """
        Get implied probability distribution for an options expiration.
        Shows market-implied vs constant-vol probability chart.
        Does NOT require trader_service. Requires massive_api_key in config.

        :param symbol: Stock ticker (e.g. "AAPL")
        :param expiration: Expiration date (YYYY-MM-DD)
        :param risk_free_rate: Risk-free rate (default 0.05)

        Example:
        result = await MMRHelpers.options_implied("AAPL", "2026-03-20")
        """
        args = ["options", "implied", symbol, "-e", expiration,
                "--risk-free-rate", str(risk_free_rate)]
        return await _run_cli(*args)

    @staticmethod
    async def implied_move(
        symbol: str,
        expiration: Optional[str] = None,
        dte: Optional[int] = None,
        history_days: int = 90,
        prefer: str = "auto",
    ) -> dict:
        """
        Estimate the expected price move (1 sigma) over a horizon for a symbol.

        Canonical "earnings implied move" / hedging-window helper. Tries data
        sources in order of confidence and returns the first that works:

          1. ``polygon_atm_straddle`` — pulls ATM call+put from
             ``options_chain``, computes ``(call_mid + put_mid) / spot``.
             Highest confidence (market-implied). Requires the paid Polygon
             options tier.
          2. ``realized_vol`` — pulls ``history_days`` of daily closes
             (local DuckDB → Massive list_aggs top-up if local is thin),
             computes annualised log-return stdev, scales by
             ``sqrt(DTE/252)``. Lower confidence but always available as long
             as the Massive key is set or local OHLCV exists.

        :param symbol: Underlying ticker (e.g. "GOOGL")
        :param expiration: YYYY-MM-DD. If both ``expiration`` and ``dte`` are
            None, defaults to the nearest weekly expiration via
            ``options_expirations``.
        :param dte: Days-to-expiry shortcut. If set, ``expiration`` is
            computed as today + DTE calendar days (next trading day if it
            falls on a weekend).
        :param history_days: Lookback window for realized-vol fallback
            (default 90 calendar days). 30+ is reasonable; 60–90 smooths
            out single-event noise.
        :param prefer: ``"auto"`` (default — try Polygon first then
            realized vol), ``"polygon"`` (only Polygon, fail if not
            authorized), or ``"realized"`` (skip Polygon entirely — useful
            if you already know the plan tier from preflight()).

        :return: Dict with shape::

            {
              "symbol": "GOOGL",
              "expiration": "2026-05-01",
              "dte_calendar": 2,
              "dte_trading": 2,
              "method": "realized_vol" | "polygon_atm_straddle",
              "confidence": "high" | "medium" | "low",
              "spot": 167.45,
              "implied_move_pct": 1.92,            # 1-sigma % move
              "implied_move_dollar": 3.21,
              "expected_low": 164.24,              # spot * (1 - move)
              "expected_high": 170.66,             # spot * (1 + move)
              "annualized_vol_pct": 21.3,          # only set for realized_vol
              "atm_strike": null,                  # only set for polygon
              "call_mid": null, "put_mid": null,   # only set for polygon
              "source_rows": 63,                   # bars used (realized_vol)
              "notes": "...",
            }

        Example:
            # Quickly: implied move through Friday for GOOGL (earnings tonight)
            mv = await MMRHelpers.implied_move("GOOGL", expiration="2026-05-01")
            # mv["implied_move_pct"] → 5.4

            # Or by DTE
            mv = await MMRHelpers.implied_move("AAPL", dte=2)
        """
        import datetime as _dt
        import math as _math

        # --- Resolve expiration / DTE ---
        # US-listed options: count DTE from the New York calendar date, not
        # the host's (a host east of New York is a day ahead of the US most of the day).
        from zoneinfo import ZoneInfo as _ZoneInfo
        today = _dt.datetime.now(_ZoneInfo("America/New_York")).date()
        if expiration is None and dte is None:
            # Nearest weekly: ask options_expirations (free Polygon endpoint)
            try:
                exps = await _run_cli_json("options", "expirations", symbol, timeout=20)
                data = exps.get("data") or []
                if data:
                    expiration = data[0].get("expiration")
            except Exception:
                pass
        if expiration is None and dte is not None:
            target = today + _dt.timedelta(days=dte)
            # If weekend, push to Monday
            while target.weekday() >= 5:
                target += _dt.timedelta(days=1)
            expiration = target.isoformat()
        if expiration is None:
            return {
                "symbol": symbol,
                "error": "Could not determine expiration and no DTE provided",
                "method": None,
            }

        try:
            exp_date = _dt.date.fromisoformat(expiration)
        except ValueError:
            return {"symbol": symbol, "error": f"Invalid expiration: {expiration}",
                    "method": None}
        dte_cal = max((exp_date - today).days, 0)

        # Trading-day approximation: 5/7 of calendar days, floor at 0.5 to
        # avoid sqrt(0) for same-day expirations.
        dte_trading = max(dte_cal * 5.0 / 7.0, 0.5)

        result: dict = {
            "symbol": symbol,
            "expiration": expiration,
            "dte_calendar": dte_cal,
            "dte_trading": round(dte_trading, 2),
            "method": None,
            "confidence": None,
            "spot": None,
            "implied_move_pct": None,
            "implied_move_dollar": None,
            "expected_low": None,
            "expected_high": None,
            "annualized_vol_pct": None,
            "atm_strike": None,
            "call_mid": None,
            "put_mid": None,
            "source_rows": 0,
            "notes": "",
        }

        # --- Tier 1: Polygon ATM straddle ---
        if prefer in ("auto", "polygon"):
            try:
                # We need spot first to pick ATM. Pull narrow strike window
                # around the most recent close from local OHLCV (free).
                spot = await _last_close_local_or_remote(symbol)
                if spot is not None:
                    win = max(spot * 0.05, 5.0)
                    chain_json = await _run_cli_json(
                        "options", "chain", symbol,
                        "-e", expiration,
                        "--strike-min", str(round(spot - win, 2)),
                        "--strike-max", str(round(spot + win, 2)),
                        timeout=30,
                    )
                    msg = (chain_json.get("message") or "") if isinstance(chain_json, dict) else ""
                    if "NOT_AUTHORIZED" in msg:
                        if prefer == "polygon":
                            result["method"] = "polygon_atm_straddle"
                            result["error"] = (
                                "Polygon plan does not include options chain. "
                                "Re-run with prefer='realized' or use 'auto'."
                            )
                            return result
                        # else fall through to realized vol
                    elif chain_json.get("error"):       # timed out, or no JSON
                        raise RuntimeError(f"options chain: {chain_json['error']}"
                                           f" ({chain_json.get('data') or 'no output'})")
                    else:
                        rows = chain_json.get("data") or []
                        # Build call/put strike→mid maps
                        calls = {r["strike"]: _mid(r) for r in rows
                                 if r.get("type") == "call" and _mid(r) is not None}
                        puts = {r["strike"]: _mid(r) for r in rows
                                if r.get("type") == "put" and _mid(r) is not None}
                        common = sorted(set(calls) & set(puts),
                                        key=lambda k: abs(k - spot))
                        if common:
                            atm = common[0]
                            cm, pm = calls[atm], puts[atm]
                            move_pct = (cm + pm) / spot * 100
                            result.update({
                                "method": "polygon_atm_straddle",
                                "confidence": "high",
                                "spot": spot,
                                "implied_move_pct": round(move_pct, 3),
                                "implied_move_dollar": round(cm + pm, 4),
                                "expected_low": round(spot - (cm + pm), 4),
                                "expected_high": round(spot + (cm + pm), 4),
                                "atm_strike": atm,
                                "call_mid": cm,
                                "put_mid": pm,
                                "source_rows": len(rows),
                                "notes": "ATM straddle from Polygon chain.",
                            })
                            return result
            except Exception as e:
                if prefer == "polygon":
                    result["method"] = "polygon_atm_straddle"
                    result["error"] = f"{type(e).__name__}: {e}"
                    return result
                # else fall through

        # --- Tier 2: Realized vol fallback ---
        try:
            closes, src = await _daily_closes(symbol, history_days)
            if len(closes) < 5:
                result["error"] = (
                    f"Insufficient history for realized-vol estimate "
                    f"(have {len(closes)} bars, need ≥5)."
                )
                return result
            spot = closes[-1]
            rets = [_math.log(closes[i] / closes[i-1])
                    for i in range(1, len(closes))]
            n = len(rets)
            mean = sum(rets) / n
            var = sum((r - mean) ** 2 for r in rets) / max(n - 1, 1)
            sigma_d = _math.sqrt(var)
            sigma_ann = sigma_d * _math.sqrt(252)
            move_frac = sigma_ann * _math.sqrt(dte_trading / 252)
            confidence = "medium" if n >= 30 else "low"
            result.update({
                "method": "realized_vol",
                "confidence": confidence,
                "spot": round(spot, 4),
                "implied_move_pct": round(move_frac * 100, 3),
                "implied_move_dollar": round(spot * move_frac, 4),
                "expected_low": round(spot * (1 - move_frac), 4),
                "expected_high": round(spot * (1 + move_frac), 4),
                "annualized_vol_pct": round(sigma_ann * 100, 2),
                "source_rows": n + 1,
                "notes": (
                    f"Realized vol from {src} ({n+1} closes). "
                    f"Earnings/event-driven moves often exceed this; treat "
                    f"as a baseline, not a market-implied number."
                ),
            })
            return result
        except Exception as e:
            result["error"] = f"realized-vol fallback failed: {type(e).__name__}: {e}"
            return result

    @staticmethod
    async def buy_option(
        symbol: str,
        expiration: str,
        strike: float,
        right: str,
        quantity: float,
        limit_price: Optional[float] = None,
        market: bool = False,
    ) -> str:
        """
        Buy option contracts. Resolves option contract via IB and places order.
        REQUIRES trader_service to be running.

        :param symbol: Underlying ticker (e.g. "AAPL")
        :param expiration: Expiration date (YYYY-MM-DD)
        :param strike: Strike price
        :param right: "C" for call, "P" for put
        :param quantity: Number of contracts
        :param limit_price: Limit price per contract (omit for market order)
        :param market: True for market order

        Example:
        result = await MMRHelpers.buy_option("AAPL", "2026-03-20", 250.0, "C", 5, market=True)
        result = await MMRHelpers.buy_option("AAPL", "2026-03-20", 250.0, "C", 5, limit_price=3.50)
        """
        args = ["options", "buy", symbol, "-e", expiration, "-s", str(strike),
                "-r", right, "-q", str(quantity)]
        if market:
            args.append("--market")
        if limit_price is not None:
            args.extend(["--limit", str(limit_price)])
        return await _run_cli(*args, timeout=_ORDER_BUDGET_S)

    @staticmethod
    async def sell_option(
        symbol: str,
        expiration: str,
        strike: float,
        right: str,
        quantity: float,
        limit_price: Optional[float] = None,
        market: bool = False,
    ) -> str:
        """
        Sell option contracts. Resolves option contract via IB and places order.
        REQUIRES trader_service to be running.

        :param symbol: Underlying ticker (e.g. "AAPL")
        :param expiration: Expiration date (YYYY-MM-DD)
        :param strike: Strike price
        :param right: "C" for call, "P" for put
        :param quantity: Number of contracts
        :param limit_price: Limit price per contract (omit for market order)
        :param market: True for market order

        Example:
        result = await MMRHelpers.sell_option("AAPL", "2026-03-20", 250.0, "C", 5, market=True)
        result = await MMRHelpers.sell_option("AAPL", "2026-03-20", 250.0, "P", 3, limit_price=2.00)
        """
        args = ["options", "sell", symbol, "-e", expiration, "-s", str(strike),
                "-r", right, "-q", str(quantity)]
        if market:
            args.append("--market")
        if limit_price is not None:
            args.extend(["--limit", str(limit_price)])
        return await _run_cli(*args, timeout=_ORDER_BUDGET_S)

    # ------------------------------------------------------------------
    # Data Exploration (no service needed)
    # ------------------------------------------------------------------

    @staticmethod
    async def data_summary() -> dict:
        """
        Show summary of all local historical data in DuckDB.

        Returns a dict ``{"data": [{...}, ...], "title": "Data Summary"}``.
        Each record has ``conId``, ``symbol``, ``bar_size``, ``start``,
        ``end``, ``rows`` etc. Symbols whose ``conId`` is empty have a
        non-empty ``warnings`` list (e.g. "conId not resolved") so you
        can filter problem rows directly.

        Does NOT require any service.

        Example:
        result = await MMRHelpers.data_summary()
        unresolved = [r for r in result["data"] if not r.get("conId")]
        """
        return await _run_cli_json("data", "summary")

    @staticmethod
    async def data_freshness(
        stale_days: int = 7,
        min_history_days: int = 60,
    ) -> dict:
        """
        Audit the local DuckDB data store and surface anomalies in one
        call. Catches the classes of issue an exploring agent would
        otherwise have to spot by eye:

          * **stale**          — last bar is more than ``stale_days``
                                 (calendar) days ago.
          * **short_history**  — total span < ``min_history_days``
                                 calendar days.
          * **unresolved_conid** — symbol present but ``conId`` is empty
                                   or zero (resolution never completed).
          * **range_gap**      — start is after a near-identical sibling\'s
                                 start by > 30 days (e.g. GLD has 3 months
                                 while everything else has 2 years).

        Does NOT require any service.

        Returns:
            {
                "as_of": "2026-05-03T...",
                "stale_days_threshold": 7,
                "min_history_days_threshold": 60,
                "summary": {
                    "total_symbols": int,
                    "ok": int,
                    "stale": int,
                    "short_history": int,
                    "unresolved_conid": int,
                    "range_gap": int,
                },
                "issues": [
                    {"symbol": "GLD", "bar_size": "1 min", "kind": "short_history",
                     "detail": "spans 91 days (< 60d threshold)",
                     "start": "...", "end": "...", "rows": 12345, "conId": 51529211},
                    ...
                ],
            }

        Example:
            r = await MMRHelpers.data_freshness(stale_days=7)
            for issue in r["issues"]:
                print(issue["symbol"], issue["kind"], issue["detail"])
        """
        # Reuse data_summary() — it already returns a dict per (symbol, bar_size).
        summary = await MMRHelpers.data_summary()
        rows = summary.get("data") or []
        if isinstance(rows, dict):
            # Some CLI dispatch paths wrap the list under data.{records|rows}
            rows = rows.get("records") or rows.get("rows") or []

        import datetime as _dt
        now = _dt.datetime.now(_dt.timezone.utc)
        threshold_stale = _dt.timedelta(days=stale_days)

        # Group by symbol so we can detect range_gap (one symbol much
        # shorter than its siblings on the same bar_size).
        by_bar: Dict[str, List[dict]] = {}
        for r in rows:
            bar = (r.get("bar_size") or "").strip()
            by_bar.setdefault(bar, []).append(r)

        # Median start per bar_size, used for range_gap detection.
        from statistics import median
        median_starts: Dict[str, _dt.datetime] = {}
        for bar, group in by_bar.items():
            starts = []
            for r in group:
                s = r.get("start")
                if not s:
                    continue
                try:
                    starts.append(_dt.datetime.fromisoformat(str(s).replace("Z", "+00:00")))
                except Exception:
                    continue
            if starts:
                # Use the smallest 25th-percentile-ish (median is fine for >= 4 symbols)
                if len(starts) >= 4:
                    median_starts[bar] = sorted(starts)[len(starts) // 2]
                else:
                    median_starts[bar] = min(starts)

        issues: List[dict] = []
        ok = stale = short = unresolved = gap = 0

        for r in rows:
            symbol = r.get("symbol") or "?"
            bar = (r.get("bar_size") or "").strip()
            con_id = r.get("conId") or r.get("con_id") or 0
            start_raw = r.get("start")
            end_raw = r.get("end")
            row_count = r.get("rows") or 0

            problems = []

            # 1. unresolved_conid
            try:
                cid_int = int(con_id) if con_id not in (None, "", 0, "0") else 0
            except (TypeError, ValueError):
                cid_int = 0
            if cid_int <= 0:
                unresolved += 1
                problems.append(("unresolved_conid", "conId is empty or zero"))

            # 2/3/4: need parseable timestamps
            try:
                start = _dt.datetime.fromisoformat(str(start_raw).replace("Z", "+00:00")) if start_raw else None
            except Exception:
                start = None
            try:
                end = _dt.datetime.fromisoformat(str(end_raw).replace("Z", "+00:00")) if end_raw else None
            except Exception:
                end = None

            if end is not None:
                # Make end tz-aware in UTC for comparison
                if end.tzinfo is None:
                    end = end.replace(tzinfo=_dt.timezone.utc)
                age = now - end
                if age > threshold_stale:
                    stale += 1
                    problems.append(("stale", f"last bar {age.days}d ago (> {stale_days}d threshold)"))

            if start is not None and end is not None:
                if start.tzinfo is None:
                    start = start.replace(tzinfo=_dt.timezone.utc)
                if end.tzinfo is None:
                    end = end.replace(tzinfo=_dt.timezone.utc)
                span_days = (end - start).days
                if span_days < min_history_days:
                    short += 1
                    problems.append(("short_history", f"spans {span_days}d (< {min_history_days}d threshold)"))

            if start is not None and bar in median_starts:
                if start.tzinfo is None:
                    start = start.replace(tzinfo=_dt.timezone.utc)
                msd = median_starts[bar]
                if msd.tzinfo is None:
                    msd = msd.replace(tzinfo=_dt.timezone.utc)
                if (start - msd).days > 30:
                    gap += 1
                    problems.append((
                        "range_gap",
                        f"starts {(start - msd).days}d after peers on {bar}",
                    ))

            if not problems:
                ok += 1
                continue

            for kind, detail in problems:
                issues.append({
                    "symbol": symbol,
                    "bar_size": bar,
                    "kind": kind,
                    "detail": detail,
                    "start": start_raw,
                    "end": end_raw,
                    "rows": row_count,
                    "conId": cid_int,
                })

        return {
            "as_of": now.isoformat(),
            "stale_days_threshold": stale_days,
            "min_history_days_threshold": min_history_days,
            "summary": {
                "total_symbols": len(rows),
                "ok": ok,
                "stale": stale,
                "short_history": short,
                "unresolved_conid": unresolved,
                "range_gap": gap,
            },
            "issues": issues,
        }

    @staticmethod
    async def data_query(
        symbol: str,
        bar_size: str = "1 day",
        days: int = 30,
        tail: Optional[int] = None,
    ) -> str:
        """
        Read OHLCV data from local DuckDB.
        Does NOT require any service.

        Empty results are common when the requested ``bar_size`` doesn't exist
        for the symbol (e.g. you asked for "1 day" but only "1 min" was
        downloaded). When ``data`` comes back empty this helper enriches the
        JSON with a ``hint`` field listing the bar sizes that DO exist locally
        for the symbol — so the LLM doesn't have to call ``data_summary``
        and grep for itself.

        :param symbol: Stock ticker or conId (e.g. "AAPL", "265598")
        :param bar_size: Bar size (default "1 day")
        :param days: Days of history to query (default 30)
        :param tail: Show only last N rows

        Example:
        result = await MMRHelpers.data_query("AAPL", bar_size="1 day", days=30)
        """
        args = ["data", "query", symbol, "--bar-size", bar_size, "--days", str(days)]
        if tail is not None:
            args.extend(["--tail", str(tail)])
        result = await _run_cli_json(*args)
        # Enrich empty results with a diagnostic about what IS available.
        if isinstance(result, dict):
            data = result.get("data")
            if isinstance(data, list) and len(data) == 0:
                try:
                    summ = await _run_cli_json("data", "summary", timeout=15)
                    entries = summ.get("data") or []
                    sizes = sorted({
                        e.get("bar_size") for e in entries
                        if isinstance(e, dict) and e.get("symbol") == symbol
                        and e.get("bar_size")
                    })
                    if sizes:
                        result["hint"] = (
                            f"No '{bar_size}' bars locally for {symbol}, but "
                            f"these bar sizes ARE available: {sizes}. "
                            f"Either retry with a stored bar_size or run "
                            f"data_download(symbols=['{symbol}'], "
                            f"bar_size='{bar_size}', days={days})."
                        )
                    else:
                        result["hint"] = (
                            f"No local OHLCV for {symbol} at any bar size. "
                            f"Run data_download(symbols=['{symbol}'], "
                            f"bar_size='{bar_size}', days={days}) first."
                        )
                except Exception:
                    pass
        return json.dumps(result, indent=2)

    @staticmethod
    async def data_download(
        symbols: List[str],
        bar_size: str = "1 day",
        days: int = 365,
        timeout: int = 300,
        progress: bool = False,
        source: str = "massive",
        force: bool = False,
    ) -> str:
        """Download data to local DuckDB. ``timeout`` is total (batch) by
        default; per-symbol with ``progress=True``, which also prints a
        live status line and makes partial progress on failure easy to
        reason about (prior symbols are already persisted).

        :param source: "massive" (default) or "twelvedata". TwelveData's
            intraday (1/5/15/30-min) returns extended hours by default
            (04:00-19:59 ET, ~960 bars/day on 1-min). Massive returns
            full 24h (~860 bars/day on 1-min including overnight prints).
            See references/DATA.md for coverage and cost tradeoffs.
        :param force: bypass the freshness guard. Needed when re-fetching
            already-stored days to pick up extended-hours bars you didn't
            have before, or to backfill coverage after toggling source.

        Just ``await`` this directly — no create_task/run_coroutine_threadsafe
        (the helper cell has no running loop to attach to).
        """
        extra = ["--source", source]
        if force:
            extra.append("--force")
        if not progress:
            args = ["data", "download"] + symbols + ["--bar-size", bar_size,
                    "--days", str(days)] + extra
            return await _run_cli_json_str(*args, timeout=timeout)

        # progress=True: one subprocess per symbol so we can stream progress.
        import sys as _sys
        total = len(symbols)
        completed = 0
        failed = 0
        per_symbol = []
        print(
            f"Downloading {total} symbols ({bar_size}, {days}d, source={source})...",
            flush=True, file=_sys.stdout,
        )
        for i, symbol in enumerate(symbols, 1):
            print(f"  [{i}/{total}] {symbol}...", flush=True, file=_sys.stdout)
            args = ["data", "download", symbol, "--bar-size", bar_size,
                    "--days", str(days)] + extra
            r = await _run_cli_json(*args, timeout=timeout)
            success = bool(r.get("success") or r.get("completed", 0) > 0) and not r.get("error")
            per_symbol.append({
                "symbol": symbol,
                "success": success,
                "message": r.get("message") or r.get("error") or "",
            })
            if success:
                completed += 1
                print(
                    f"    ✓ {symbol}: {r.get('message', 'ok')}",
                    flush=True, file=_sys.stdout,
                )
            else:
                failed += 1
                print(
                    f"    ✗ {symbol}: {r.get('error') or r.get('message', 'unknown error')}",
                    flush=True, file=_sys.stdout,
                )

        print(
            f"Done: {completed}/{total} succeeded, {failed} failed",
            flush=True, file=_sys.stdout,
        )
        return json.dumps({
            "success": failed == 0,
            "completed": completed,
            "failed": failed,
            "total": total,
            "per_symbol": per_symbol,
        }, indent=2)

    # ------------------------------------------------------------------
    # Backtesting (no service needed)
    # ------------------------------------------------------------------

    @staticmethod
    async def backtest(
        strategy_path: str,
        class_name: str,
        conids: Optional[List[int]] = None,
        universe: Optional[str] = None,
        days: int = 365,
        capital: float = 100000,
        bar_size: str = "1 min",
        params: Optional[Dict[str, Any]] = None,
        summary_only: bool = True,
        timeout: int = 300,
    ) -> str:
        """Backtest a strategy (local DuckDB, no service needed).

        Gotchas:
          - ``strategy_path`` must be **absolute** — CLI subprocess does not inherit cwd.
          - ``on_prices``-only strategies are O(N²); call ``strategies_inspect()`` first
            and prefer ``mode == "precompute"`` or drop ``days=30`` to calibrate.
          - ``params``: upper-case keys override class attrs, lower-case go to
            ``self.params``; typos raise ``ValueError``.
          - ``summary_only=True`` (default) omits the per-trade array; trades still
            persist to the DB for ``backtests_show``.

        Returns JSON with ``data.summary`` containing: ``run_id``, ``applied_params``,
        ``total_return`` (NOT return_pct), ``sharpe_ratio`` (NOT sharpe),
        ``sortino_ratio``, ``calmar_ratio``, ``profit_factor`` (can be ``"inf"``),
        ``expectancy_bps``, ``max_drawdown`` (negative float), ``total_trades``
        (NOT trades), ``win_rate`` (null when no trades), ``time_in_market_pct``,
        ``final_equity``, ``start_date``, ``end_date``. See STRATEGIES.md for
        the full field glossary.
        """
        args = ["backtest", "-s", strategy_path, "--class", class_name,
                "--days", str(days), "--capital", str(capital), "--bar-size", bar_size]
        if conids:
            args.extend(["--conids"] + [str(c) for c in conids])
        if universe:
            args.extend(["--universe", universe])
        if params:
            args.extend(["--params", json.dumps(params)])
        if summary_only:
            args.append("--summary-only")
        return await _run_cli_json_str(*args, timeout=timeout)

    @staticmethod
    async def backtest_sweep(
        strategy_path: str,
        class_name: str,
        param_grid: Dict[str, List[Any]],
        conids: Optional[List[int]] = None,
        universe: Optional[str] = None,
        days: int = 180,
        capital: float = 100000,
        bar_size: str = "1 min",
        top: int = 10,
        note: str = "",
        timeout: int = 1800,
        concurrency: int = 1,
        per_job_timeout: int = 600,
    ) -> str:
        """Cartesian-product parameter sweep over ``param_grid``. Persists
        one backtest_runs row per combo and returns a composite-score
        leaderboard.

        Sequential by default (data loads once, reused). **Pass
        ``concurrency=N`` for anything > ~10 combos on 1-min data** — the
        helper fans out through ``backtest_batch`` internally, turning a
        30-combo × 90s job (~45 min) into an N-way parallel ~5-10 min run.

        ``param_grid`` = ``{KEY: [v1, v2, ...]}``. Cartesian product.
        See ``backtest`` for path/params gotchas.
        """
        # Parallel path — decompose into batch jobs. This sidesteps the
        # `bt-sweep` CLI entirely; we re-rank the batch results locally
        # by composite score so the caller gets the same leaderboard
        # shape as the sequential path.
        if concurrency > 1:
            import itertools
            keys = list(param_grid.keys())
            value_lists = [
                v if isinstance(v, list) else [v]
                for v in param_grid.values()
            ]
            combos = list(itertools.product(*value_lists))
            jobs = [
                {
                    "strategy_path": strategy_path,
                    "class_name": class_name,
                    "conids": conids,
                    "universe": universe,
                    "days": days,
                    "capital": capital,
                    "bar_size": bar_size,
                    "params": dict(zip(keys, combo)),
                    "note": note or f"sweep[{class_name}]",
                }
                for combo in combos
            ]
            batch_raw = await MMRHelpers.backtest_batch(
                jobs, concurrency=concurrency, summary_only=True,
                per_job_timeout=per_job_timeout,
            )
            batch = json.loads(batch_raw)
            entries = batch.get("data", []) if isinstance(batch, dict) else []

            # Build a light leaderboard shape matching the sequential path.
            leaderboard = []
            errors = []
            for entry in entries:
                if entry.get("status") == "ok":
                    # Defensive `or {}` at each level: a timed-out/failed child
                    # can have result=None (or missing input), and the plain
                    # .get("k", {}) chain then does None.get(...) → AttributeError,
                    # crashing the whole parallel sweep.
                    summary = (
                        ((entry.get("result") or {}).get("data") or {}).get("summary") or {}
                    )
                    leaderboard.append({
                        "run_id": summary.get("run_id"),
                        "params": summary.get("applied_params", {})
                                   or (entry.get("input") or {}).get("params", {}),
                        "total_return": summary.get("total_return"),
                        "sharpe_ratio": summary.get("sharpe_ratio"),
                        "sortino_ratio": summary.get("sortino_ratio"),
                        "profit_factor": summary.get("profit_factor"),
                        "expectancy_bps": summary.get("expectancy_bps"),
                        "total_trades": summary.get("total_trades"),
                        "max_drawdown": summary.get("max_drawdown"),
                    })
                else:
                    errors.append({
                        "params": entry["input"].get("params", {}),
                        "error": entry.get("error") or entry.get("status"),
                    })

            # Rank by a simple score (sortino + pf - dd penalty) since the
            # full _bt_composite_score lives server-side. Callers wanting
            # the canonical score can pull `backtests_list(sort_by="score")`
            # next; this ranking is a reasonable in-report ordering.
            def _rough_score(r: Dict[str, Any]) -> float:
                sortino = r.get("sortino_ratio") or 0.0
                pf = r.get("profit_factor")
                if pf == "inf" or (isinstance(pf, (int, float)) and pf > 1e15):
                    pf = 3.0
                elif not isinstance(pf, (int, float)):
                    pf = 0.0
                dd = abs(r.get("max_drawdown") or 0.0)
                return sortino + min(pf, 3.0) - 10 * dd

            leaderboard.sort(key=_rough_score, reverse=True)
            return json.dumps({
                "data": {
                    "total_combinations": len(combos),
                    "successful": len(leaderboard),
                    "failed": len(errors),
                    "leaderboard": leaderboard[:top],
                    "errors": errors,
                    "concurrency": concurrency,
                },
                "title": f"Sweep: {class_name} (parallel, concurrency={concurrency})",
            }, indent=2)

        # Sequential path — the original bt-sweep CLI.
        args = ["bt-sweep", "-s", strategy_path, "--class", class_name,
                "--days", str(days), "--capital", str(capital),
                "--bar-size", bar_size, "--grid", json.dumps(param_grid),
                "--top", str(top)]
        if conids:
            args.extend(["--conids"] + [str(c) for c in conids])
        if universe:
            args.extend(["--universe", universe])
        if note:
            args.extend(["--note", note])
        return await _run_cli_json_str(*args, timeout=timeout)

    @staticmethod
    async def backtest_batch(
        jobs: List[Dict[str, Any]],
        concurrency: int = 4,
        summary_only: bool = True,
        per_job_timeout: int = 300,
    ) -> str:
        """Run many heterogeneous backtests in parallel subprocesses.
        Use for mixed strategies/symbols; use ``backtest_sweep`` for
        single-strategy cartesian grids.

        Each ``job`` is a dict: ``strategy_path`` (absolute, required),
        ``class_name`` (required), ``conids`` OR ``universe`` (required),
        plus optional ``days``, ``capital``, ``bar_size``, ``params``,
        ``note``.

        Returns ``{"data": [{status, input, result?, error?}, ...]}`` in
        input order — ``status`` is ``"ok"`` | ``"timeout"`` | ``"error"``.
        JSON string per the module convention; wrap in ``json.loads``
        to iterate.
        """
        async def _one(job: Dict[str, Any]) -> Dict[str, Any]:
            try:
                raw = await MMRHelpers.backtest(
                    strategy_path=job["strategy_path"],
                    class_name=job["class_name"],
                    conids=job.get("conids"),
                    universe=job.get("universe"),
                    days=job.get("days", 180),
                    capital=job.get("capital", 100000),
                    bar_size=job.get("bar_size", "1 min"),
                    params=job.get("params"),
                    summary_only=summary_only,
                    timeout=per_job_timeout,
                )
                parsed = json.loads(raw)
                # The JSON helper answers these; it does not raise them.
                if not isinstance(parsed, dict) or not isinstance(parsed.get("data"), dict):
                    answer = parsed if isinstance(parsed, dict) else {}
                    said = [answer.get("message"), answer.get("error"), answer.get("data")]
                    return {"status": "timeout" if answer.get("timed_out") else "error", "input": job,
                            "error": ": ".join(str(words) for words in said if words) or "no result"}
                return {"status": "ok", "input": job, "result": parsed}
            except asyncio.TimeoutError:
                return {"status": "timeout", "input": job}
            except Exception as ex:
                return {"status": "error", "input": job,
                        "error": f"{type(ex).__name__}: {ex}"}

        sem = asyncio.Semaphore(max(1, concurrency))

        async def _guarded(j: Dict[str, Any]) -> Dict[str, Any]:
            async with sem:
                return await _one(j)

        results = await asyncio.gather(*[_guarded(j) for j in jobs])
        return json.dumps({
            "data": results,
            "title": f"Backtest batch ({len(jobs)} jobs, concurrency={concurrency})",
        }, indent=2)

    @staticmethod
    async def strategies_inspect(
        directory: Optional[str] = None,
        strategy: Optional[str] = None,
    ) -> str:
        """AST scan of ``strategies/`` — returns ``[{file, class, mode,
        tunables, docstring}]``. ``mode`` is ``"precompute"`` (fast, O(N))
        or ``"on_prices"`` (O(N²) on backtest — avoid or drop days=30).
        ``tunables`` merges class-level constants and
        ``self.params.get()`` lookups with their defaults.

        **Call before planning a sweep** to know which strategies are
        fast enough and what knobs each exposes.
        """
        args = ["strategies", "inspect"]
        if directory:
            args.extend(["--directory", directory])
        if strategy:
            args.extend(["--strategy", strategy])
        return await _run_cli_json_str(*args)

    # ------------------------------------------------------------------
    # Strategy Lifecycle (no service needed)
    # ------------------------------------------------------------------

    @staticmethod
    async def strategy_create(name: str, directory: str = "strategies") -> str:
        """
        Create a strategy template file.
        Does NOT require any service.

        :param name: Strategy name in snake_case (e.g. "my_strategy")
        :param directory: Directory for strategy file (default "strategies")

        Example:
        result = await MMRHelpers.strategy_create("momentum_breakout")
        """
        args = ["strategies", "create", name, "--directory", directory]
        return await _run_cli_json_str(*args)

    @staticmethod
    async def strategy_deploy(
        name: str,
        conids: Optional[List[int]] = None,
        universe: Optional[str] = None,
        bar_size: str = "1 min",
        days: int = 90,
        paper_only: bool = False,
        module: Optional[str] = None,
        class_name: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
    ) -> str:
        """Deploy a strategy to ``~/.config/mmr/strategy_runtime.yaml``.
        Does NOT require any service.

        **Do NOT hand-edit ``config_defaults/strategy_runtime.yaml``** in the
        project tree — that's the bundled default template, only copied
        to the real runtime path at first container startup. Always use
        this helper (or the CLI `strategies deploy`) so writes land in
        the path the trader actually reads (``~/.config/mmr/``, which is
        now bind-mounted into the container).

        ``name``   : deployed entry name (must be unique per config)
        ``module`` : override the inferred ``strategies/<name>.py`` path.
                     Required when deploying the same strategy class under
                     multiple names (``orb_gld`` + ``orb_googl`` both
                     pointing at ``strategies/opening_range_breakout.py``).
        ``class_name`` : override the CamelCase-of-name default
        ``params`` : dict of param overrides written to the YAML's
                     ``params:`` field — same semantics as
                     ``backtest(params=...)`` and ``bt-sweep --grid``.
                     Upper-case keys shadow class attributes, lower-case
                     keys land in ``StrategyContext.params``.

        Sweep-winner deployment is the canonical use case:

        ``paper_only``: if True, emits ``--paper-only`` so the strategy
        refuses to load against a live trader_service. Routing itself is
        always determined by the trader_service's account — this flag is
        a safety gate for untested strategies, not a routing directive.

        ```python
        await MMRHelpers.strategy_deploy(
            "orb_gld",
            conids=[51529211],
            module="strategies/opening_range_breakout.py",
            class_name="OpeningRangeBreakout",
            params={"RANGE_MINUTES": 45, "VOLUME_MULT": 1.3},
        )
        ```

        After deploy, call ``reload_strategies()`` so trader_service
        picks it up without a 30-second wait.
        """
        args = ["strategies", "deploy", name, "--bar-size", bar_size, "--days", str(days)]
        if conids:
            args.extend(["--conids"] + [str(c) for c in conids])
        if universe:
            args.extend(["--universe", universe])
        if paper_only:
            args.append("--paper-only")
        if module:
            args.extend(["--module", module])
        if class_name:
            args.extend(["--class", class_name])
        if params:
            args.extend(["--params", json.dumps(params)])
        return await _run_cli_json_str(*args, timeout=_STRATEGY_CONTROL_BUDGET_S)

    @staticmethod
    async def strategy_undeploy(name: str) -> str:
        """
        Remove a strategy from strategy_runtime.yaml.
        Does NOT require any service.

        :param name: Strategy name to remove

        Example:
        result = await MMRHelpers.strategy_undeploy("my_strategy")
        """
        return await _run_cli_json_str("strategies", "undeploy", name, timeout=_STRATEGY_CONTROL_BUDGET_S)

    @staticmethod
    async def strategy_signals(name: str, limit: int = 20) -> str:
        """
        View recent signals from a strategy (from event store).
        Does NOT require any service.

        :param name: Strategy name
        :param limit: Number of signals to show (default 20)

        Example:
        result = await MMRHelpers.strategy_signals("my_strategy")
        """
        return await _run_cli_json_str("strategies", "signals", name, "--limit", str(limit))

    @staticmethod
    async def strategy_backtest(
        name: str,
        days: int = 365,
        capital: float = 100000,
    ) -> str:
        """
        Backtest a deployed strategy by its name (looks up config).
        Does NOT require any service.

        :param name: Strategy name (must be in strategy_runtime.yaml)
        :param days: Days of history (default 365)
        :param capital: Initial capital (default 100000)

        Example:
        result = await MMRHelpers.strategy_backtest("smi_crossover_amd", days=365)
        """
        args = ["strategies", "backtest", name, "--days", str(days), "--capital", str(capital)]
        return await _run_cli_json_str(*args, timeout=300)

    @staticmethod
    async def backtests_list(
        sort_by: str = "score",
        limit: int = 25,
        strategy: Optional[str] = None,
        symbol: Optional[str] = None,
        descending: bool = True,
        include_archived: bool = False,
        archived_only: bool = False,
        sweep_id: Optional[int] = None,
    ) -> dict:
        """
        List past backtest runs from the local history store.
        Does NOT require any service.

        Returns ``{"data": [{...}, ...], "title": "Backtests"}`` — one
        dict per run with run_id, class_name, symbols, params, score,
        sharpe, return, drawdown, sweep_id (when sourced from a sweep),
        and archived status.

        The default ``sort_by="score"`` ranks by a composite quality score
        (weighted blend of sortino, profit_factor, expectancy_bps, return,
        and drawdown, gated by trade count). Use ``"time"`` for most-recent
        first, or any metric column: ``return``, ``sharpe``, ``sortino``,
        ``calmar``, ``pf``, ``expectancy``, ``max_dd``, ``trades``, ``tim``.

        Archived runs are hidden by default. Pass ``include_archived=True``
        to show everything, or ``archived_only=True`` to list only hidden
        runs (useful for reviewing before purging or bulk unarchiving).

        :param sort_by: Sort column (default "score")
        :param limit: Max rows (default 25; ``0`` or ``-1`` = no cap)
        :param strategy: Filter by class name (optional)
        :param symbol: Filter to runs whose symbols list contains this ticker (optional)
        :param descending: Descending order (default True — "best first")
        :param include_archived: Show archived runs alongside active (default False)
        :param archived_only: Show only archived runs (default False)
        :param sweep_id: Filter to runs from a specific sweep (optional)

        Example:
        result = await MMRHelpers.backtests_list(sort_by="score", limit=10)
        result = await MMRHelpers.backtests_list(strategy="KeltnerBreakout")
        result = await MMRHelpers.backtests_list(symbol="XLK")
        result = await MMRHelpers.backtests_list(sweep_id=4)
        """
        args = ["backtests", "--sort-by", sort_by, "--limit", str(limit)]
        if not descending:
            args.append("--asc")
        if strategy:
            args.extend(["--strategy", strategy])
        if symbol:
            args.extend(["--symbol", symbol])
        if sweep_id is not None:
            args.extend(["--sweep", str(sweep_id)])
        if archived_only:
            args.append("--archived")
        elif include_archived:
            args.append("--all")
        return await _run_cli_json(*args)

    @staticmethod
    async def backtests_archive(run_ids: List[int]) -> dict:
        """
        Archive one or more backtest runs — hides them from the default
        ``backtests_list`` but keeps the data for later analysis. Reversible
        via ``backtests_unarchive``. Prefer this over ``delete`` when tidying
        up the history view: archived runs remain queryable with
        ``include_archived=True`` or ``archived_only=True``.

        Does NOT require any service.

        :param run_ids: List of run ids to archive

        Example:
        result = await MMRHelpers.backtests_archive([72, 73, 74])
        """
        args = ["backtests", "archive"] + [str(i) for i in run_ids]
        return await _run_cli_json(*args)

    @staticmethod
    async def backtests_unarchive(run_ids: List[int]) -> dict:
        """
        Restore previously-archived runs to the default ``backtests_list``.

        Does NOT require any service.

        :param run_ids: List of run ids to unarchive

        Example:
        result = await MMRHelpers.backtests_unarchive([72])
        """
        args = ["backtests", "unarchive"] + [str(i) for i in run_ids]
        return await _run_cli_json(*args)

    @staticmethod
    async def backtests_show(run_id: int, include_raw: bool = False) -> dict:
        """Full detail for one run, including the ``statistical_confidence``
        block (PSR, t-stat, bootstrap CIs, skew/kurt, losing-streak MC).

        ``include_raw=False`` (default) omits the per-trade + equity-curve
        arrays (multi-MB on 1-min × 365d). Turn on only when you need the
        raw series. For bulk PSR/CI reads across many runs, prefer
        ``backtests_confidence([ids])``.

        Confidence-block fields documented in STRATEGIES.md → "Statistical
        confidence tests".
        """
        args = ["backtests", "show", str(run_id)]
        if include_raw:
            args.append("--include-raw")
        return await _run_cli_json(*args)

    @staticmethod
    async def sweep_run(
        manifest_path: str,
        dry_run: bool = False,
        concurrency: Optional[int] = None,
        skip_freshness: bool = False,
        timeout: int = 14400,
    ) -> str:
        """Execute a declarative sweep manifest end-to-end — cron-able
        nightly runs. Expands symbol × param grids, freshness-checks,
        runs in parallel, persists a ``sweeps`` row + one
        ``backtest_runs`` row per job, drops a markdown digest to
        ``~/.local/share/mmr/reports/``.

        ``dry_run`` — expand + estimate wall time, skip execution.
        ``concurrency`` — override every sweep's concurrency (None = use
        the sweep's own or auto-tune to ``cpu_count-1``).
        ``skip_freshness`` — bypass the stale-data guard (refuses if any
        conid lacks a bar from the last 3 trading days).

        Manifest schema lives in STRATEGIES.md → "Sweep manifests".
        """
        args = ["sweep", "run", manifest_path]
        if dry_run:
            args.append("--dry-run")
        if concurrency is not None:
            args.extend(["--concurrency", str(concurrency)])
        if skip_freshness:
            args.append("--skip-freshness")
        return await _run_cli_json_str(*args, timeout=timeout)

    @staticmethod
    async def sweeps_list(limit: int = 25) -> dict:
        """
        List past sweeps with their status and summary counts.

        Returns ``{"data": [{...}, ...], "title": "Sweeps"}``.
        Per-sweep metadata includes ``digest_path`` so you can go
        read the morning markdown report directly. Use this as the
        entry point on "what backtesting has been done?" questions —
        it's the curated view; ``backtests_list`` is the flat per-run
        view.

        Does NOT require any service.
        """
        args = ["sweep", "list", "--limit", str(limit)]
        return await _run_cli_json(*args)

    @staticmethod
    async def sweeps_show(sweep_id: int, top: int = 10) -> dict:
        """
        Show a sweep's metadata + the top-N runs by composite score.

        Returns a dict (always — no more defensive ``json.loads`` guard).
        Schema: ``{"sweep": {...metadata...}, "top_runs": [...], ...}``.

        Drill-down from ``sweeps_list`` -> ``sweeps_show`` -> (optionally)
        ``backtests_confidence`` on the top run ids for full statistical
        validation.

        Does NOT require any service.
        """
        args = ["sweep", "show", str(sweep_id), "--top", str(top)]
        return await _run_cli_json(*args)

    @staticmethod
    async def backtests_confidence(
        run_ids: List[int],
        timeout: int = 180,
    ) -> dict:
        """Bulk PSR/CI/skew/streak read across N runs. Compact
        (~500 bytes/run) — the right post-sweep tool for ranking
        candidates without paging through MB-scale per-run blobs.

        Returns one row per id: ``{run_id, class_name, symbols, params,
        period, summary, statistical_confidence}``. Budget ~2-3s per run
        on 1-min data; default 180s timeout covers ~60 runs. Chunk
        larger batches or raise ``timeout``.
        """
        args = ["backtests", "confidence"] + [str(i) for i in run_ids]
        return await _run_cli_json(*args, timeout=timeout)

    # ------------------------------------------------------------------
    # Position Management
    # ------------------------------------------------------------------

    @staticmethod
    async def close_all_positions() -> str:
        """
        Close all positions at market. Cancels all open orders first, then
        submits market sell/buy-to-cover for every position. Bypasses risk gate.
        Requires trader_service. WARNING: This is a liquidation command.

        Example:
        result = await MMRHelpers.close_all_positions()
        """
        def the_liquidation() -> subprocess.CompletedProcess:
            # Pipe "y" to auto-confirm
            cmd = _py_prefix() + ["python", "-m", "trader.mmr_cli", "close-all-positions"]
            return subprocess.run(
                cmd, input="y\n", capture_output=True, text=True,
                cwd=_STARTED_IN, timeout=_LIQUIDATION_BUDGET_S,
                env=_child_env(),
            )

        try:
            # Off the event loop (BUG-352), and started at once: see
            # _in_a_thread_of_its_own.
            result = await _in_a_thread_of_its_own(the_liquidation)
        except subprocess.TimeoutExpired:
            # Orders may have been cancelled and closes sent: the verdict every other
            # order helper gives (BUG-75), where this one let the exception out. The
            # command is not started again.
            return _unknown_verdict(["close-all-positions"], _LIQUIDATION_BUDGET_S)
        output = (result.stdout + result.stderr).strip()
        output = re.sub(r'\x1b\[[0-9;]*[a-zA-Z]', '', output)
        return output

    @staticmethod
    async def resize_positions(
        max_bound: Optional[float] = None,
        min_bound: Optional[float] = None,
        dry_run: bool = False,
    ) -> str:
        """
        Proportionally resize all positions to fit within a target portfolio value.
        Requires trader_service.

        :param max_bound: Maximum portfolio value (trim positions if above)
        :param min_bound: Minimum portfolio value. Shows what would have to grow and
            sends nothing: a grow is an opening, use propose.
        :param dry_run: Preview without executing (default False)

        Example:
        result = await MMRHelpers.resize_positions(max_bound=500000, dry_run=True)
        """
        args = ["resize-positions"]
        if max_bound is not None:
            args.extend(["--max-bound", str(max_bound)])
        if min_bound is not None:
            args.extend(["--min-bound", str(min_bound)])
        if dry_run:
            args.append("--dry-run")
        return await _run_cli(*args, timeout=_LIQUIDATION_BUDGET_S)

    # ------------------------------------------------------------------
    # Trade Proposals (no service needed to create; approve needs trader_service)
    # ------------------------------------------------------------------

    @staticmethod
    async def propose(
        symbol: str,
        action: str,
        quantity: Optional[float] = None,
        amount: Optional[float] = None,
        market: bool = True,
        limit_price: Optional[float] = None,
        confidence: float = 0.0,
        reasoning: str = "",
        thesis: str = "",
        source: str = "",
        group: str = "",
        exchange: str = "",
        currency: str = "",
        enrich_news: bool = False,
        enrich_news_limit: int = 3,
    ) -> dict:
        """Create a trade proposal (stored locally; not executed until
        ``approve()``). When neither ``quantity`` nor ``amount`` is
        given, auto-sizes via: base × risk × confidence × ATR-volatility
        (volatile = smaller, stable = larger). ATR/snapshot enrichment
        needs trader_service; creation itself does not.

        ``action``: "BUY" | "SELL". ``group`` auto-registers the symbol
        into the named group. ``exchange``/``currency`` for international.

        ``data["pending_duplicates"]`` lists the other proposals still PENDING
        for the same instrument and side (null: they could not be read). The
        proposal is made all the same: each one approved is one more order.

        ``enrich_news=True`` calls the local ``~/dev/scraper`` scraper at
        ``http://127.0.0.1:8089`` (or ``$NEWS_SERVICE_URL``) and appends
        the top ``enrich_news_limit`` article excerpts as a
        "## News context (auto-enriched)" section to ``reasoning``. The
        next reviewer (LLM or human) sees the catalyst, not just the
        thesis. Degrades silently if the news service is down — the
        proposal is still saved without enrichment. Use when you want
        the recorded reasoning to include the WHY behind a move.

        Example:
        result = await MMRHelpers.propose("AAPL", "BUY", confidence=0.7, reasoning="Breakout above resistance")
        result = await MMRHelpers.propose("BHP", "BUY", confidence=0.6, group="mining", exchange="ASX", currency="AUD")
        # With news enrichment (records article excerpts in the proposal's reasoning)
        result = await MMRHelpers.propose("AMD", "BUY", confidence=0.8,
            reasoning="Wells Fargo target raise to $615", enrich_news=True, enrich_news_limit=3)
        """
        args = ["propose", symbol, action]
        if market:
            args.append("--market")
        if limit_price is not None:
            args.extend(["--limit", str(limit_price)])
        if quantity is not None:
            args.extend(["--quantity", str(quantity)])
        if amount is not None:
            args.extend(["--amount", str(amount)])
        if confidence:
            args.extend(["--confidence", str(confidence)])
        if reasoning:
            args.extend(["--reasoning", reasoning])
        if thesis:
            args.extend(["--thesis", thesis])
        if source:
            args.extend(["--source", source])
        if group:
            args.extend(["--group", group])
        if exchange:
            args.extend(["--exchange", exchange])
        if currency:
            args.extend(["--currency", currency])
        if enrich_news:
            args.append("--enrich-news")
            args.extend(["--enrich-news-limit", str(enrich_news_limit)])
        # News enrichment adds search + N scrapes; allow extra time when on.
        timeout = 90 if enrich_news else 30
        return await _run_cli_json(*args, timeout=timeout)

    @staticmethod
    async def proposals(status: Optional[str] = None, all_statuses: bool = False) -> dict:
        """
        List trade proposals. Does NOT require trader_service.

        Returns a dict ``{"data": [{...}, ...], "title": "Proposals (...)"}``.
        Each record has the structured proposal fields (id, status, symbol,
        side, quantity, amount, rationale, created_at, ...). Use
        ``proposal_show(id)`` for the full payload including failure
        diagnostics on FAILED proposals.

        :param status: Filter by status (PENDING, EXECUTED, REJECTED, FAILED, ...)
        :param all_statuses: Show all statuses (default: PENDING only)

        Example:
        result = await MMRHelpers.proposals()
        failed = [p for p in result["data"] if p["status"] == "FAILED"]
        """
        args = ["proposals"]
        if status:
            args.extend(["--status", status])
        if all_statuses:
            args.append("--all")
        return await _run_cli_json(*args)

    @staticmethod
    async def proposal_show(proposal_id: int) -> dict:
        """
        Show full detail for a single proposal — the right call for
        diagnosing FAILED proposals (the list view doesn\'t include
        rejection_reason / metadata).

        Returns the complete proposal record:
            id, status, symbol, action, sec_type, quantity, amount,
            order_type, limit_price, exit_type, take_profit_price,
            stop_loss_price, trailing_stop_*, tif, outside_rth,
            good_till_date, reasoning, confidence, thesis, source,
            metadata, created_at, updated_at, order_ids,
            rejection_reason  ← the failure diagnostic for FAILED runs,
            group, snapshot_*, leverage_*

        Does NOT require trader_service.

        Example:
        result = await MMRHelpers.proposal_show(42)
        if result.get("status") == "FAILED":
            print("Reason:", result.get("rejection_reason"))
        """
        return await _run_cli_json("proposals", "show", str(proposal_id))

    @staticmethod
    async def approve(proposal_id: int) -> str:
        """
        Approve and execute a trade proposal. Requires trader_service.

        :param proposal_id: Proposal ID to approve

        Example:
        result = await MMRHelpers.approve(42)
        """
        # approve places a LIVE order. The CLI's own RPC timeout (~30s) handles a
        # slow trader_service by leaving the proposal APPROVED and printing an
        # UNKNOWN/reconcile message. Give the subprocess extra headroom beyond
        # that so it can finish and report, instead of being SIGKILLed mid-order
        # at exactly the RPC timeout (which would look like a clean failure while
        # the order may actually be live).
        result = await _run_cli("approve", str(proposal_id), timeout=_ORDER_BUDGET_S)
        if "timed out" in result.lower():
            return (
                f"UNKNOWN: approve #{proposal_id} did not return in time. The order "
                f"MAY BE LIVE on the broker — do NOT re-approve. Reconcile with "
                f"`orders` / `portfolio` and `proposals show {proposal_id}` before "
                f"taking any further action.\n\n{result}"
            )
        return result

    @staticmethod
    async def reject(proposal_id: int, reason: str = "") -> str:
        """
        Reject a trade proposal. Does NOT require trader_service.

        :param proposal_id: Proposal ID to reject
        :param reason: Optional rejection reason

        Example:
        result = await MMRHelpers.reject(42, reason="Changed thesis")
        """
        args = ["reject", str(proposal_id)]
        if reason:
            args.extend(["--reason", reason])
        return await _run_cli(*args, timeout=_ORDER_BUDGET_S)

    # ------------------------------------------------------------------
    # Market Scanning & Ideas
    # ------------------------------------------------------------------

    @staticmethod
    async def ideas(
        preset: str = "momentum",
        tickers: Optional[List[str]] = None,
        universe: Optional[str] = None,
        num: int = 15,
        location: str = "",
        detail: bool = False,
        fundamentals: bool = False,
        news: bool = False,
        news_bodies: bool = False,
        news_bodies_limit: int = 3,
        source: str = "massive",
    ) -> dict:
        """
        Scan for trading ideas using technical indicators and scoring.
        Returns JSON dict with list of scored candidates.

        Source selection:
        - ``source="massive"`` (default): US only, ~4s scan, news+sentiment
          enrichment available, Polygon-style ratios.
        - ``source="twelvedata"``: US only, ~8-15s scan (local indicator
          compute from one time_series call per ticker), richer fundamentals
          via get_statistics. NEWS IS NOT AVAILABLE on this path — news=True
          silently drops to empty columns with a one-line notice.
        - ``location="STK.XX.YYY"``: uses IB for international markets. When
          set, ``source`` is ignored.

        :param preset: momentum, gap-up, gap-down, mean-reversion, breakout, volatile
        :param tickers: Scan specific tickers instead of movers
        :param universe: Scan a universe instead of movers
        :param num: Number of results (default 15)
        :param location: IB location code (e.g. "STK.AU.ASX"). Overrides source.
        :param detail: Show all columns including indicators
        :param fundamentals: Enrich with financial ratios (slower). On
            TwelveData, ~100 credits per enriched ticker.
        :param news: Enrich with latest news + sentiment from the underlying
            data provider (Polygon/Massive). MASSIVE ONLY — headline only.
        :param news_bodies: Enrich the top ``news_bodies_limit`` results
            with FULL article bodies via the local ~/dev/scraper scraper at
            ``http://127.0.0.1:8089``. Adds ``news_title``/``news_url``/
            ``news_body`` columns (~400 char excerpt). Answers "WHY is it
            moving?" rather than just "what's moving". Slower (~3-5s per
            enriched ticker). Degrades silently if news service is down.
        :param news_bodies_limit: How many top-ranked tickers to enrich
            with article bodies (default 3). Each adds search+scrape time.
        :param source: "massive" (default) or "twelvedata". Ignored if location is set.

        Example:
        result = await MMRHelpers.ideas()
        result = await MMRHelpers.ideas("momentum", tickers=["AAPL", "MSFT", "AMD"])
        result = await MMRHelpers.ideas("momentum", tickers=["AAPL"], source="twelvedata", fundamentals=True)
        result = await MMRHelpers.ideas("momentum", location="STK.AU.ASX", tickers=["BHP", "RIO"])
        # WHY-is-it-moving: bodies for the top 3 results inline
        result = await MMRHelpers.ideas("momentum", tickers=["AMD","NVDA","AAPL"],
            news_bodies=True, news_bodies_limit=3)
        """
        args = ["ideas", preset, "--num", str(num)]
        if tickers:
            args.extend(["--tickers"] + tickers)
        if universe:
            args.extend(["--universe", universe])
        if location:
            args.extend(["--location", location])
        else:
            args.extend(["--source", source])
        if detail:
            args.append("--detail")
        if fundamentals:
            args.append("--fundamentals")
        if news:
            args.append("--news")
        if news_bodies:
            args.append("--news-bodies")
            args.extend(["--news-bodies-limit", str(news_bodies_limit)])
        # TwelveData scans add ~1s per indicator-fetched ticker (one time_series
        # call each) vs Massive's batched server-side indicators.
        timeout = 120 if location else (60 if source == "twelvedata" else 30)
        if news_bodies:
            # ~5s per scraped article (search + scrape + parse); cap headroom.
            timeout = max(timeout, 30 + int(news_bodies_limit) * 10)
        return await _run_cli_json(*args, timeout=timeout)

    @staticmethod
    async def news(ticker: str = "", limit: int = 10, detail: bool = False) -> str:
        """
        Get market news headlines via Polygon/Benzinga. For full article
        bodies use ``news_fetch``/``news_enrich`` (calls the local
        ~/dev/scraper scraper instead — different backend).

        Requires massive_api_key. Does NOT require trader_service.

        :param ticker: Stock ticker (omit for general market news)
        :param limit: Number of articles (default 10)
        :param detail: Show full details + sentiment

        Example:
        result = await MMRHelpers.news()
        result = await MMRHelpers.news("AAPL", limit=5, detail=True)
        """
        args = ["news"]
        if ticker:
            args.append(ticker)
        args.extend(["--limit", str(limit)])
        if detail:
            args.append("--detail")
        return await _run_cli(*args)

    @staticmethod
    async def news_fetch(url: str, use_cache: bool = True,
                         allow_archive_fallback: bool = True) -> dict:
        """
        Scrape one article URL via the local ~/dev/scraper service. Returns
        the article as clean Markdown — handles Cloudflare, paywalls
        (FT/WSJ/NYT/Bloomberg fall through to archive.ph), bot blocks.

        REQUIRES the news service to be running:
            cd ~/dev/scraper && ./docker.sh -g
        If unreachable, the CLI fails fast with that exact start command.

        Returned dict (``ok=True`` case)::
            {"ok": true, "status": "ok",
             "article": {"title": str, "markdown": str, "metadata": {...}},
             "fetcher_source": "httpx" | "playwright" | "scrapingbee" |
                               "archive.ph" | ..., "attempts": [...]}
        On failure ``ok=False`` and ``error`` is populated; always check
        ``ok`` before trusting ``article.markdown``.

        :param url: Article URL (http:// or https://)
        :param use_cache: Replay a recent cached scrape if available (default True)
        :param allow_archive_fallback: Fall through to archive.ph for paywalls (default True)

        Example:
        result = await MMRHelpers.news_fetch("https://www.ft.com/content/...")
        if result.get("ok"): print(result["article"]["markdown"][:2000])
        """
        args = ["news-fetch", url]
        if not use_cache:
            args.append("--no-cache")
        if not allow_archive_fallback:
            args.append("--no-archive")
        return await _run_cli_json(*args, timeout=180)

    @staticmethod
    async def news_search(query: str, engine: str = "google_news",
                          limit: int = 10) -> dict:
        """
        Web search via the local ~/dev/scraper service. Returns ranked result
        list with source / published_at / title / url. Doesn't scrape;
        pair with ``news_fetch`` for bodies, or use ``news_enrich``
        (which composes both).

        REQUIRES the news service to be running.

        :param query: Search query (single quoted string)
        :param engine: "google_news" (default, freshest), "google", "ddg", "auto"
        :param limit: Max results (default 10)

        Example:
        result = await MMRHelpers.news_search("AMD earnings", limit=5)
        for r in result.get("data", []): print(r["source"], r["title"])
        """
        return await _run_cli_json(
            "news-search", query, "--engine", engine, "--limit", str(limit),
            timeout=60,
        )

    @staticmethod
    async def news_universe(universe: str, limit: int = 2,
                            since_hours: int = 24,
                            include_bodies: bool = False,
                            max_symbols: int = 0,
                            concurrency: int = 4,
                            exchange: Optional[str] = None,
                            show_empty: bool = False) -> dict:
        """
        Pre-market news hunt across an entire universe. For each ticker
        runs ``news_search`` and filters to articles published within
        ``since_hours``. Optionally scrapes article bodies (slower —
        ~3-5s per article; use ``include_bodies=False`` for a fast
        headlines-only sweep that's good for narrowing to "which
        symbols have anything to talk about").

        Use case: 10-30 min before market open, find which symbols in
        your watchlist had overnight catalysts.

        Returns ``{"data": [{symbol, articles: [{title, url, source,
        published_at, markdown_preview}, ...], count}, ...], ...}``.
        Sorted by ``count`` descending; tickers with 0 fresh articles
        are omitted by default.

        REQUIRES the news service to be running.

        :param universe: Universe name (use ``await MMRHelpers.universe_list()``
            to discover available universes; common: "asx", "downloads")
        :param limit: Max articles per ticker (default 2)
        :param since_hours: Only include articles published in last N
            hours (default 24). Set 0 to disable time filter.
        :param include_bodies: If True, scrape each article body too.
            Default False because headlines + URLs are usually enough
            to decide which symbols deserve deeper attention.
        :param max_symbols: Cap symbols scanned (default 0 = all)
        :param concurrency: Parallel scrape workers (default 4)
        :param exchange: Hint added to the search query (e.g. "ASX")
        :param show_empty: Include tickers with no fresh news (default False)

        Example:
        # Quick pre-open ASX scan (headlines only, ~30s for 53 syms)
        result = await MMRHelpers.news_universe("asx", since_hours=12)
        for row in result.get("data", []):
            print(f'{row["symbol"]}: {row["count"]} articles')
            for a in row["articles"]:
                print(f'  {a["published_at"]} {a["source"]}: {a["title"]}')

        # Deeper dive on the same set with bodies (slower, minutes)
        result = await MMRHelpers.news_universe("asx", limit=2,
            include_bodies=True, since_hours=24, concurrency=6)
        """
        args = [
            "news-universe", universe,
            "--limit", str(limit),
            "--since-hours", str(since_hours),
            "--concurrency", str(concurrency),
        ]
        if max_symbols:
            args.extend(["--max-symbols", str(max_symbols)])
        if exchange:
            args.extend(["--exchange", exchange])
        if show_empty:
            args.append("--show-empty")
        if not include_bodies:
            args.append("--no-bodies")
        # Wall-time estimate: search-only ~0.5s/sym, with bodies +5s × limit.
        # Cap at 600s — universe could be 100+ symbols.
        per_sym = 0.5 + (5 * limit if include_bodies else 0)
        est = int(per_sym * 60 / max(1, concurrency)) + 30
        return await _run_cli_json(*args, timeout=min(600, max(60, est)))

    @staticmethod
    async def news_enrich(ticker: str, limit: int = 5,
                          exchange: Optional[str] = None) -> dict:
        """
        Search + parallel-scrape top news article bodies for a ticker.
        google_news query of the form ``"{TICKER} stock [{exchange}] news"``,
        then scrapes each result's URL via the news service.

        Returns ``{"data": [{title, url, source, published_at,
        markdown_chars, markdown_preview, ok, fetcher}, ...]}``.
        ``markdown_preview`` is the first 500 chars of the article body —
        use ``news_fetch(url)`` on a specific result for the full body.

        REQUIRES the news service to be running.

        :param ticker: Stock ticker symbol (e.g. "AMD", "BHP")
        :param limit: Max articles to scrape (default 5). Each costs ~3-5s.
        :param exchange: Exchange hint added to the search query (e.g. "ASX")

        Example:
        result = await MMRHelpers.news_enrich("AMD", limit=3)
        # → 3 dicts with title, url, source, preview etc.
        result = await MMRHelpers.news_enrich("BHP", exchange="ASX")
        """
        args = ["news-enrich", ticker, "--limit", str(limit)]
        if exchange:
            args.extend(["--exchange", exchange])
        # ~5s per article + search overhead.
        return await _run_cli_json(*args, timeout=30 + limit * 15)

    @staticmethod
    async def movers(
        market: str = "stocks",
        losers: bool = False,
        num: int = 20,
        source: str = "massive",
    ) -> str:
        """
        Get top market movers. Does NOT require trader_service.

        :param market: stocks or crypto
        :param losers: Show losers instead of gainers
        :param num: Number of results (default 20)
        :param source: "massive" (default) or "twelvedata". TwelveData's
            list includes a name column that Massive doesn't; coverage
            overlaps heavily on the top entries. No other
            market has movers at either vendor.

        Example:
        result = await MMRHelpers.movers()
        result = await MMRHelpers.movers(market="crypto", losers=True)
        result = await MMRHelpers.movers(source="twelvedata")
        """
        args = ["movers", "--market", market, "--num", str(num), "--source", source]
        if losers:
            args.append("--losers")
        return await _run_cli(*args)

    @staticmethod
    async def market_hours() -> dict:
        """
        Show market open/close status for major exchanges.
        Returns JSON dict with exchange statuses. Does NOT require any service.

        Example:
        result = await MMRHelpers.market_hours()
        # result["data"] → [{"exchange": "ASX", "status": "OPEN", ...}, ...]
        """
        return await _run_cli_json("market-hours")

    # ------------------------------------------------------------------
    # Forex
    # ------------------------------------------------------------------

    @staticmethod
    async def forex_snapshot(pair: str, source: str = "ib") -> str:
        """
        Get forex pair snapshot.

        :param pair: Currency pair (e.g. "EURUSD")
        :param source: "ib" (default, needs trader_service), "massive" (needs
            massive_api_key + a Polygon forex plan), or "twelvedata" (needs
            twelvedata_api_key, returns OHLC + last + change but no bid/ask).

        Example:
        result = await MMRHelpers.forex_snapshot("EURUSD")
        result = await MMRHelpers.forex_snapshot("GBPUSD", source="massive")
        result = await MMRHelpers.forex_snapshot("EURUSD", source="twelvedata")
        """
        return await _run_cli("forex", "snapshot", pair, "--source", source)

    @staticmethod
    async def forex_quote(from_currency: str, to_currency: str, source: str = "ib") -> str:
        """
        Get the last forex quote for a currency pair.

        :param from_currency: Base currency (e.g. "EUR")
        :param to_currency: Quote currency (e.g. "USD")
        :param source: "ib" (default, needs trader_service), "massive" (needs
            massive_api_key), or "twelvedata" (uses /exchange_rate; returns
            ``{pair, last, timestamp}`` — no bid/ask on REST).

        Example:
        result = await MMRHelpers.forex_quote("EUR", "USD", source="twelvedata")
        """
        return await _run_cli(
            "forex", "quote", from_currency, to_currency, "--source", source,
        )

    @staticmethod
    async def forex_convert(
        from_currency: str,
        to_currency: str,
        amount: float,
        source: Optional[str] = None,
    ) -> str:
        """
        Convert an amount between currencies.

        :param from_currency: Base currency (e.g. "EUR")
        :param to_currency: Quote currency (e.g. "USD")
        :param amount: Amount in the base currency
        :param source: None (default) leaves it to the command line, whose own
            default is `default_data_source` ("twelvedata": rate + converted).
            "massive" returns bid/ask + converted and needs a plan with forex.

        Example:
        result = await MMRHelpers.forex_convert("EUR", "USD", 100.0)
        result = await MMRHelpers.forex_convert("EUR", "USD", 100.0, source="massive")
        """
        return await _run_cli(
            "forex", "convert", from_currency, to_currency, str(amount),
            *(["--source", source] if source else []),
        )

    @staticmethod
    async def forex_movers(losers: bool = False) -> str:
        """
        Get top forex movers. Requires massive_api_key.

        :param losers: Show losers instead of gainers

        Example:
        result = await MMRHelpers.forex_movers()
        """
        args = ["forex", "movers"]
        if losers:
            args.append("--losers")
        return await _run_cli(*args)

    # ------------------------------------------------------------------
    # Risk & Session Management
    # ------------------------------------------------------------------

    @staticmethod
    async def risk() -> dict:
        """
        View current risk gate limits (max open orders, daily loss, position size, etc).
        Returns JSON dict. Requires trader_service.

        Example:
        result = await MMRHelpers.risk()
        # result["data"] → [{"limit": "max_daily_loss", "value": 1000, ...}, ...]
        """
        return await _run_cli_json("risk")

    @staticmethod
    async def session_limits() -> str:
        """
        View current position sizing limits and session settings.
        Does NOT require trader_service.

        Example:
        result = await MMRHelpers.session_limits()
        """
        return await _run_cli("session", "limits")

    @staticmethod
    async def portfolio_snapshot() -> dict:
        """
        Compact portfolio snapshot with key metrics for loop monitoring.
        Returns JSON with: total_value, daily_pnl, position_count, exposure_pct,
        and top 10 movers (sorted by absolute daily % change).
        Requires trader_service.

        A figure that is not known is None, never 0, and data["warnings"] says
        why: daily_pnl while a position's day P&L has not been reported (the
        first moments after a reconnect), total_value / exposure_pct while a
        position is not valued. "Nothing moved" is not what None means.

        Much smaller than portfolio() — designed to be called every cycle
        without bloating the context window.

        Example:
        snap = await MMRHelpers.portfolio_snapshot()
        # snap["data"]["daily_pnl"] → -51.23
        # snap["data"]["movers"][0] → {"symbol": "XRO", "change_pct": -0.0215, ...}
        """
        return await _run_cli_json("portfolio-snapshot")

    @staticmethod
    async def portfolio_diff() -> dict:
        """
        Portfolio changes since each position was last reported. Returns JSON with:
        {changed, new, removed, unchanged_count, prev_timestamp}.
        Requires trader_service.

        On first call (no previous snapshot), all positions appear as 'new'.
        'changed' only includes positions whose value is >0.5% away from their
        baseline (or whose quantity changed). The baseline is per position and
        moves only when that position is reported, so an unchanged position
        keeps accumulating: a slow drift shows up once it adds up to 0.5%.
        'prev_value' is the last reported value; 'baseline_timestamp' on each
        changed entry says when that was (it can predate 'prev_timestamp',
        which is the previous call).

        Every entry carries "conId" beside "symbol": two listings of one ticker
        are two positions. A name that was closed is 'removed' once. A value
        that is not known yet is None and the position is listed as changed.
        After trader_service was switched to another account everything is new.

        Example:
        diff = await MMRHelpers.portfolio_diff()
        # diff["data"]["changed"] → [{"symbol": "XRO", "value_change": -105.23, ...}]
        # diff["data"]["new"] → []
        # diff["data"]["removed"] → []
        # diff["data"]["unchanged_count"] → 15
        """
        return await _run_cli_json("portfolio-diff")

    @staticmethod
    async def session_status() -> dict:
        """
        Full session status: position sizing config (including volatility settings),
        portfolio state, remaining capacity, and recommended position sizes at
        different confidence levels. Returns JSON.

        Currency: amounts are in the ACCOUNT BASE CURRENCY, including every key
        with the historical "_usd" suffix (remaining_usd, amount_usd, ...).
        data["base_currency"] names it (None if it could not be read) and each
        block carries "currency". portfolio["daily_pnl"] is converted too, unless
        a rate is missing: portfolio["daily_pnl_currency"] then names the
        instruments' currency ("MIXED" when positions span several) and
        portfolio["rpc_errors"] says why.

        Example:
        status = await MMRHelpers.session_status()
        # status["data"]["config"]["volatility_adjustment"] → True
        # status["data"]["recommended_sizes"]["high_confidence"]["reasoning"]
        """
        return await _run_cli_json("session")

    @staticmethod
    async def portfolio_risk() -> dict:
        """
        Portfolio risk analysis: concentration (HHI), position weights, group
        allocation vs budget, correlation clusters, warnings, and a plain-English
        summary. Returns JSON. Requires trader_service for portfolio data.

        Example:
        report = await MMRHelpers.portfolio_risk()
        # report["data"]["hhi"] → 0.064
        # report["data"]["warnings"] → [{level, message, symbols}]
        # report["data"]["group_allocations"] → [{name, pct, budget_pct, over_budget}]
        # report["data"]["summary"] → "Portfolio has 17 positions..."
        """
        return await _run_cli_json("portfolio-risk")

    # ------------------------------------------------------------------
    # Position Groups
    # ------------------------------------------------------------------

    @staticmethod
    async def group_list() -> dict:
        """
        List all position groups with members and budget allocations. Returns JSON.
        Does NOT require trader_service.

        Example:
        groups = await MMRHelpers.group_list()
        # groups["data"]["groups"] → [{name, members, max_allocation_pct, ...}]
        """
        return await _run_cli_json("group", "list")

    @staticmethod
    async def group_create(name: str, budget: float = 0.0, description: str = "") -> str:
        """
        Create a position group with optional allocation budget.
        Does NOT require trader_service.

        :param name: Group name (e.g. "mining", "tech", "defensive")
        :param budget: Max allocation as percentage (e.g. 20 = 20% of portfolio)
        :param description: Group description

        Example:
        result = await MMRHelpers.group_create("mining", budget=20, description="Mining stocks")
        """
        args = ["group", "create", name]
        if budget:
            args.extend(["--budget", str(budget)])
        if description:
            args.extend(["--description", description])
        return await _run_cli(*args)

    @staticmethod
    async def group_delete(name: str) -> str:
        """
        Delete a position group and its members.
        Does NOT require trader_service.

        Example:
        result = await MMRHelpers.group_delete("mining")
        """
        return await _run_cli("group", "delete", name)

    @staticmethod
    async def group_show(name: str) -> dict:
        """
        Show group details including members and budget. Returns JSON.
        Does NOT require trader_service.

        Example:
        group = await MMRHelpers.group_show("mining")
        # group["data"]["members"] → ["BHP", "RIO", "FMG"]
        """
        return await _run_cli_json("group", "show", name)

    @staticmethod
    async def group_add(name: str, symbols: List[str]) -> str:
        """
        Add symbols to a position group.
        Does NOT require trader_service.

        :param name: Group name
        :param symbols: List of ticker symbols to add

        Example:
        result = await MMRHelpers.group_add("mining", ["BHP", "RIO", "FMG"])
        """
        return await _run_cli("group", "add", name, *symbols)

    @staticmethod
    async def group_remove(name: str, symbol: str) -> str:
        """
        Remove a symbol from a position group.
        Does NOT require trader_service.

        Example:
        result = await MMRHelpers.group_remove("mining", "BHP")
        """
        return await _run_cli("group", "remove", name, symbol)

    @staticmethod
    async def group_set(name: str, budget: Optional[float] = None, description: Optional[str] = None) -> str:
        """
        Update group settings (budget, description).
        Does NOT require trader_service.

        :param name: Group name
        :param budget: New max allocation percentage (e.g. 25 = 25%)
        :param description: New description

        Example:
        result = await MMRHelpers.group_set("mining", budget=25)
        """
        args = ["group", "set", name]
        if budget is not None:
            args.extend(["--budget", str(budget)])
        if description is not None:
            args.extend(["--description", description])
        return await _run_cli(*args)

    # ------------------------------------------------------------------
    # Direct CLI (escape hatch)
    # ------------------------------------------------------------------

    @staticmethod
    async def cli(command: str) -> str:
        """
        Run any mmr CLI command directly. Use this as an escape hatch
        when no specific helper exists. The command string is split by spaces.

        :param command: Full CLI command (e.g. "universe show portfolio")

        Example:
        result = await MMRHelpers.cli("universe list")
        result = await MMRHelpers.cli("resolve AAPL")
        """
        # shlex.split respects quotes so `propose AMD BUY --reasoning "a b c"`
        # keeps "a b c" as one argument instead of being mangled into three.
        import shlex
        args = shlex.split(command)
        # The budget of the helper named after the command: `cli("approve 3")` on a
        # fixed 30 s undid the precaution approve() takes (BUG-75). A read keeps 30 s.
        if _runs_to_its_end(args):
            # A liquidation or a resize that was told to act: the budget ends the
            # helper's wait and never the command (see _run_cli_to_completion).
            return await _run_cli_unended(*args, timeout=_budget_for(args))
        return await _run_cli(*args, timeout=_budget_for(args))
