"""Harness for the agent-surface tests: the helpers an LLM agent calls
(skills/mmr-skill/scripts/mmr_helpers.py), the trading-loop skill
(skills/mmr-loop-skill/scripts/loop_engine.py) and the host-side CLI shell around
the role gate.

Nothing here starts docker, a container, a service or a child process:

* the helper module is loaded BY PATH (skills/ is not a package) and its
  ``subprocess`` is replaced by a recorder (:class:`FakeSubprocess`) that keeps the
  argv, the environment, the stdin and the budget of every command it is handed;
* "the mmr command" is the real ``trader.mmr_cli.main()`` - the real parser, the
  real dispatch, the real handlers - run in this process against the SDK object a
  test supplies in place of ``MMR()`` (:func:`run_mmr`, :class:`InProcessMmr`);
* the SDK, where a test wants it real, is a real ``trader.sdk.MMR`` whose only fake
  is the RPC client under it (:func:`sdk_over`, :class:`RecordingRpc`);
* the loop engine is imported with two stub modules standing in for its runtime
  (:func:`load_loop_engine`).

The docker semantics modelled in :func:`child_environment` are docker's documented
ones (``-e NAME`` copies the value from the client's environment); docker itself
was never run to confirm them.
"""
from __future__ import annotations

import argparse
import contextlib
import importlib.util
import io
import itertools
import logging
import os
import re
import subprocess
import sys
import threading
import types
from dataclasses import dataclass, field
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Iterator, Optional
from unittest import mock

import trader.mmr_cli as cli
from trader.common.reactivex import SuccessFail
from trader.sdk import MMR

REPO = Path(__file__).resolve().parents[1]
HELPERS_PATH = REPO / 'skills' / 'mmr-skill' / 'scripts' / 'mmr_helpers.py'
ENGINE_PATH = REPO / 'skills' / 'mmr-loop-skill' / 'scripts' / 'loop_engine.py'

_serial = itertools.count()

# These tests are about what MMR_ROLE and its companions do, so none of them may
# come from the shell the suite happens to be started in (a developer who works as
# `MMR_ROLE=proposer` would otherwise see every in-process command refused). A test
# that wants one sets it with `environment(...)`.
for _ambient in ('MMR_ROLE', 'MMR_APPROVER_KEY', 'MMR_SKILL_EXEC', 'MMR_CONTAINER', 'MMR_ALLOW_HOST_DB',
                 'MMR_NO_CONTAINER_PROXY'):
    os.environ.pop(_ambient, None)


# --------------------------------------------------------------------------- the CLI's command table

@dataclass(frozen=True)
class Row:
    """One (command, sub-action) of the real parser, with the shortest argv it accepts.

    An alias is a row of its own: `strat enable` and `strategies enable` are two
    ways to reach one handler and a gate has to hold for both."""
    command: str
    action: Optional[str]
    argv: tuple

    @property
    def label(self) -> str:
        return self.command if self.action is None else f'{self.command} {self.action}'


def _subparsers(parser: argparse.ArgumentParser):
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            return action
    return None


def _placeholder(action: argparse.Action) -> str:
    if action.choices:
        return str(next(iter(action.choices)))
    return '1' if action.type in (int, float) else 'X'


def _required_arguments(parser: argparse.ArgumentParser) -> list:
    argv: list = []
    for action in parser._actions:
        if isinstance(action, (argparse._SubParsersAction, argparse._HelpAction)):
            continue
        if action.option_strings:
            if not action.required:
                continue
            argv.append(action.option_strings[-1])
            if action.nargs == 0:
                continue
        elif action.nargs in ('?', '*'):
            continue
        argv.extend([_placeholder(action)] * (action.nargs if isinstance(action.nargs, int) else 1))
    return argv


PARSER = cli.build_parser()


def cli_rows() -> list:
    """Every (command, sub-action) the real parser knows, walked - not listed."""
    rows = []
    for name, parser in _subparsers(PARSER).choices.items():
        rows.append(Row(name, None, (name, *_required_arguments(parser))))
        nested = _subparsers(parser)
        if nested is not None:
            for action, action_parser in nested.choices.items():
                rows.append(Row(name, action, (name, *_required_arguments(parser),
                                               action, *_required_arguments(action_parser))))
    return rows


# --------------------------------------------------------------------------- the subprocess layer

@dataclass
class Run:
    """One command a helper handed to ``subprocess.run``."""
    argv: list
    kwargs: dict

    @property
    def env(self) -> Optional[dict]:
        return self.kwargs.get('env')

    @property
    def input(self) -> Optional[str]:
        return self.kwargs.get('input')

    @property
    def timeout(self):
        return self.kwargs.get('timeout')

    @property
    def in_container(self) -> bool:
        return self.argv[:2] == ['docker', 'exec']

    @property
    def cli_argv(self) -> list:
        """What follows `python -m trader.mmr_cli`."""
        return self.argv[self.argv.index('trader.mmr_cli') + 1:]

    @property
    def program(self) -> str:
        """What follows `python -c`."""
        return self.argv[self.argv.index('-c') + 1]

    @property
    def docker_env(self) -> list:
        """The `-e` arguments of a `docker exec` (names, or NAME=value): docker's own,
        i.e. the ones before the command it runs (`python ...`)."""
        options = self.argv[:self.argv.index('python')] if 'python' in self.argv else self.argv
        return [options[i + 1] for i, part in enumerate(options[:-1]) if part in ('-e', '--env')]


class FakeSubprocess:
    """Stands in for the ``subprocess`` module inside a helper module."""

    TimeoutExpired = subprocess.TimeoutExpired
    CompletedProcess = subprocess.CompletedProcess

    def __init__(self, respond: Optional[Callable[[Run], Any]] = None):
        self.runs: list = []
        self.respond = respond

    def run(self, cmd, **kwargs):
        run = Run(list(cmd), dict(kwargs))
        self.runs.append(run)
        if self.respond is None:
            return subprocess.CompletedProcess(run.argv, 0, stdout='', stderr='')
        return self.respond(run)

    @property
    def last(self) -> Run:
        return self.runs[-1]


def outlives_its_budget(run: Run):
    """A ``respond`` for :class:`FakeSubprocess`: the command is still running when
    the budget the helper gave it expires, which is what ``subprocess.run`` reports
    by killing the child and raising."""
    raise subprocess.TimeoutExpired(run.argv, run.timeout)


def load_helpers(mode: str = 'host', respond: Optional[Callable[[Run], Any]] = None):
    """The helper module, loaded by path as the skill loader does, with its
    subprocess layer replaced. ``mode`` pins where commands "run" (host: `uv run`;
    container: `docker exec`) so nothing probes docker or looks for the DB marker.

    Returns ``(module, FakeSubprocess)``. The module snapshots the environment when
    it is loaded (that is BUG-101's subject): set variables before calling this to
    model "set before the skill was loaded"."""
    spec = importlib.util.spec_from_file_location(f'mmr_helpers_under_test_{next(_serial)}', HELPERS_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    module._exec_mode_cache = mode
    module._exec_mode_host_fallback_at = None
    fake = FakeSubprocess(respond)
    module.subprocess = fake
    return module, fake


# --------------------------------------------------------------------------- the mmr command, in process

class ScriptedStdin(io.StringIO):
    """A pipe - or, with ``tty``, a terminal - whose reads are counted."""

    def __init__(self, text: str = '', tty: bool = False):
        super().__init__(text)
        self._tty = tty
        self.reads = 0

    def isatty(self) -> bool:
        return self._tty

    def readline(self, *args):
        self.reads += 1
        return super().readline(*args)


class _Stdout(io.StringIO):
    def __init__(self, tty: bool = False):
        super().__init__()
        self._tty = tty

    def isatty(self) -> bool:
        return self._tty


_ANSI = re.compile(r'\x1b\[[0-9;]*[a-zA-Z]')


@dataclass
class CliResult:
    returncode: int
    stdout: str
    stderr: str
    stdin_reads: int

    @property
    def text(self) -> str:
        """Everything the command printed, stdout then stderr, without a terminal's
        colour codes."""
        return _ANSI.sub('', self.stdout + self.stderr)

    @property
    def flat(self) -> str:
        """:attr:`text` with every run of whitespace collapsed, for looking up a
        sentence whatever line breaks the console put into it."""
        return ' '.join(self.text.split())


_MAIN = threading.Lock()


class _SdkFactory:
    """What ``main()`` finds under the name ``MMR``: calling it yields the test's SDK
    object, and everything else (the static helpers the handlers use) is the real
    class's."""

    def __init__(self, sdk):
        self._sdk = sdk

    def __call__(self, *args, **kwargs):
        return self._sdk

    def __getattr__(self, name: str):
        return getattr(MMR, name)


def run_mmr(argv, sdk, *, stdin: str = '', tty: bool = False, environ: Optional[dict] = None) -> CliResult:
    """``mmr <argv>`` without a process: the real ``main()`` with ``sdk`` where it
    would construct ``MMR()``.

    ``stdin`` is what is on standard input and ``tty`` whether that is a terminal.
    ``environ`` sets (value) or removes (None) variables for the run. The container
    proxy is switched off unless ``environ`` says otherwise: this stands for the
    command where it finally runs (inside the container, or on a host whose database
    is its own)."""
    out, err, source = _Stdout(tty), io.StringIO(), ScriptedStdin(stdin, tty)
    # COLUMNS: Rich wraps at the console width (80 off a terminal); a wide one keeps
    # every line the CLI prints on one line, so a test can look for a sentence.
    variables = {'MMR_NO_CONTAINER_PROXY': '1', 'COLUMNS': '400', **(environ or {})}
    with _MAIN, contextlib.ExitStack() as stack:
        stack.enter_context(mock.patch.dict(os.environ, {k: v for k, v in variables.items() if v is not None}))
        for name in [k for k, v in variables.items() if v is None]:
            os.environ.pop(name, None)
        stack.enter_context(mock.patch.object(sys, 'argv', ['mmr', *argv]))
        stack.enter_context(mock.patch.object(sys, 'stdin', source))
        stack.enter_context(mock.patch.object(cli, 'MMR', _SdkFactory(sdk)))
        stack.enter_context(mock.patch.object(cli, 'build_parser', lambda: PARSER))
        stack.enter_context(mock.patch.object(cli, '_exit_code', 0))
        stack.enter_context(mock.patch.object(cli, '_json_mode', False))
        stack.enter_context(mock.patch.object(cli, '_interactive', False))
        # main() silences logging for the life of the process it believes it is.
        stack.enter_context(mock.patch.object(logging, 'disable', lambda *a, **k: None))
        stack.enter_context(contextlib.redirect_stdout(out))
        stack.enter_context(contextlib.redirect_stderr(err))
        try:
            cli.main()
            code = 0
        except SystemExit as ex:
            code = ex.code if isinstance(ex.code, int) else (0 if ex.code is None else 1)
    return CliResult(code, out.getvalue(), err.getvalue(), source.reads)


@contextlib.contextmanager
def handlers_recorded() -> Iterator[list]:
    """Replace every ``_handle_*`` function of the CLI by a recorder for a block and
    yield the list of names entered. Dispatch reaches a command's work either through
    one of these or through the SDK object, so with both recorded "the command was
    acted on" is observable - and nothing a handler would do can happen."""
    entered: list = []
    with contextlib.ExitStack() as stack:
        for name in dir(cli):
            if name.startswith('_handle_') and callable(getattr(cli, name)):
                stack.enter_context(mock.patch.object(
                    cli, name, lambda *args, _name=name, **kwargs: entered.append(_name)))
        yield entered


def child_environment(run: Run) -> dict:
    """MMR_ROLE and MMR_APPROVER_KEY as the command will find them where it runs.

    Host mode: the environment handed to ``subprocess.run`` (the process's own when
    none is handed). Container mode: what ``docker exec -e`` delivers - a bare NAME
    is copied from the docker client's environment and is absent in the container
    when it is absent there; NAME=value is taken as written."""
    handed = run.env if run.env is not None else dict(os.environ)
    if run.in_container:
        delivered: dict = {}
        for item in run.docker_env:
            if '=' in item:
                name, value = item.split('=', 1)
                delivered[name] = value
            elif item in handed:
                delivered[item] = handed[item]
    else:
        delivered = handed
    return {name: delivered.get(name) for name in ('MMR_ROLE', 'MMR_APPROVER_KEY')}


class InProcessMmr:
    """A ``respond`` for :class:`FakeSubprocess`: every `python -m trader.mmr_cli ...`
    a helper starts is run by :func:`run_mmr` with the stdin and the role the helper
    really gave it, and comes back as the ``CompletedProcess`` the helper reads."""

    def __init__(self, sdk, *, tty: bool = False):
        self.sdk = sdk
        self.tty = tty
        self.results: list = []

    def __call__(self, run: Run):
        result = run_mmr(run.cli_argv, self.sdk, stdin=run.input or '', tty=self.tty,
                         environ=child_environment(run))
        self.results.append(result)
        return subprocess.CompletedProcess(run.argv, result.returncode, stdout=result.stdout, stderr=result.stderr)


# --------------------------------------------------------------------------- SDK stand-ins

@dataclass
class Call:
    name: str
    args: tuple
    kwargs: dict
    options: dict = field(default_factory=dict)


class _Recorder:
    def __init__(self, **answers):
        self.calls: list = []
        self.answers = answers

    def _answer(self, call: Call):
        self.calls.append(call)
        if call.name not in self.answers:
            return SuccessFail.success()
        answer = self.answers[call.name]
        return answer(*call.args, **call.kwargs) if callable(answer) else answer

    def made(self, name: str) -> list:
        return [call for call in self.calls if call.name == name]

    @property
    def names(self) -> list:
        return [call.name for call in self.calls]


class RecordingSdk(_Recorder):
    """Stands in for ``trader.sdk.MMR`` where the SDK is not what is under test:
    every call is recorded and answered from ``answers`` (a value, or a callable
    given the call's arguments), by default with a plain success."""

    PLUMBING = ('connect', 'close', 'check_ib_upstream')

    def __init__(self, **answers):
        answers.setdefault('check_ib_upstream', None)
        super().__init__(**answers)
        self._position_map: dict = {}

    def connect(self, probe: bool = False):
        self.calls.append(Call('connect', (), {'probe': probe}))
        return self

    def close(self):
        self.calls.append(Call('close', (), {}))

    def __getattr__(self, name: str):
        if name.startswith('__'):
            raise AttributeError(name)
        return lambda *args, **kwargs: self._answer(Call(name, args, kwargs))

    @property
    def acted(self) -> list:
        """Every call that is more than connecting, closing or asking for the link state."""
        return [call for call in self.calls if call.name not in self.PLUMBING]


class RecordingRpc(_Recorder):
    """The trader_service API as the SDK's client sees it. Each call also keeps the
    options the SDK asked the client for (``timeout=`` among them)."""

    def __init__(self, **answers):
        super().__init__(**answers)
        self._options: dict = {}

    def __getattr__(self, name: str):
        if name.startswith('__'):
            raise AttributeError(name)
        options = dict(self._options)
        return lambda *args, **kwargs: self._answer(Call(name, args, kwargs, options))


def sdk_over(rpc: RecordingRpc) -> MMR:
    """A real ``trader.sdk.MMR`` whose only fake is the RPC client beneath it."""
    sdk = MMR.__new__(MMR)
    sdk._timeout = 30
    sdk._data_client = None
    sdk._subscriptions = []
    sdk._position_map = {}
    sdk._contract_map = {}
    sdk._contract_by_conid = {}
    sdk._ambiguous_symbols = set()

    def client(**options):
        rpc._options = options
        return rpc

    sdk._client = SimpleNamespace(is_setup=True, rpc=client)
    sdk.connect = lambda probe=False: sdk          # main() connects; there is nothing to connect to
    sdk.close = lambda: None
    return sdk


@dataclass(frozen=True)
class Holding:
    """One position as the account reports it. ``position`` is signed."""
    symbol: str
    con_id: int
    position: float
    currency: str = 'USD'
    exchange: str = 'SMART'
    primary: str = 'NASDAQ'
    price: float = 100.0
    daily_pnl: float = 0.0


@dataclass(frozen=True)
class SentOrder:
    con_id: int
    symbol: str
    action: str
    quantity: float
    market: bool
    limit_price: Optional[float]


class AccountRpc(RecordingRpc):
    """trader_service for an account that holds ``holdings``: the portfolio, the
    cancel-all and the order entry the liquidation paths use.

    A close of a conId in ``refuses`` is answered with a clean refusal; one in
    ``raises`` does not answer at all (the client's RPC timeout). Every order the
    SDK ATTEMPTED is in :attr:`orders`, whether or not it was answered."""

    def __init__(self, holdings, *, refuses=(), raises=(), account: str = 'DU1234567', **answers):
        from ib_async import Contract
        from trader.data.data_access import PortfolioSummary
        self.holdings = list(holdings)
        self.refuses, self.raises = set(refuses), set(raises)
        summaries = [PortfolioSummary(
            contract=Contract(conId=h.con_id, symbol=h.symbol, secType='STK', exchange=h.exchange,
                              primaryExchange=h.primary, currency=h.currency),
            position=h.position, marketPrice=h.price, marketValue=h.position * h.price,
            averageCost=h.price, unrealizedPNL=0.0, realizedPNL=0.0, account=account, dailyPNL=h.daily_pnl)
            for h in self.holdings]
        answers.setdefault('get_portfolio_summary', lambda: list(summaries))
        answers.setdefault('get_status', lambda: {'ib_upstream_connected': True})
        answers.setdefault('list_strategy_holdings', lambda conid=None: [])
        answers.setdefault('cancel_all', lambda: SuccessFail.success(obj=[]))
        answers.setdefault('place_order_simple', self._place)
        super().__init__(**answers)

    def _place(self, **order):
        con_id = int(order['contract'].conId)
        if con_id in self.raises:
            raise TimeoutError('RPC place_order_simple timed out after 30s')
        if con_id in self.refuses:
            return SuccessFail.fail(error=f'DEFERRED: {order["action"]} {order["quantity"]:g} not placed: all held '
                                          f'are reserved by working reductions owned elsewhere')
        return SuccessFail.success(obj=None)

    @property
    def orders(self) -> list:
        return [SentOrder(int(call.kwargs['contract'].conId), call.kwargs['contract'].symbol,
                          call.kwargs['action'], call.kwargs['quantity'], bool(call.kwargs['market_order']),
                          call.kwargs.get('limit_price'))
                for call in self.made('place_order_simple')]


# --------------------------------------------------------------------------- the loop engine

class _HookResult:
    def __init__(self, inject=None, continue_loop=False):
        self.inject, self.continue_loop = inject, continue_loop


def load_loop_engine(helpers: Any = None):
    """loop_engine.py with two stub modules standing in for the llmvm runtime it
    imports, and the names that runtime injects into a helpers block
    (``MMRHelpers``, ``register_hook``, ``unregister_hook``) supplied here.

    Every call returns a fresh module: ``TradingLoop`` keeps its state on the class."""
    llm = types.ModuleType('llmvm_lite.llm')
    llm.User = type('User', (str,), {})
    runtime = types.ModuleType('llmvm_lite.llmvm_runtime')
    runtime.HookResult = _HookResult
    stubs = {'llmvm_lite': types.ModuleType('llmvm_lite'), 'llmvm_lite.llm': llm,
             'llmvm_lite.llmvm_runtime': runtime}
    with mock.patch.dict(sys.modules, stubs):
        spec = importlib.util.spec_from_file_location(f'loop_engine_under_test_{next(_serial)}', ENGINE_PATH)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
    module.hooks = []
    module.register_hook = lambda name, hook, description='', triggers=None: module.hooks.append(name)
    module.unregister_hook = lambda name: module.hooks.remove(name)
    module.MMRHelpers = helpers
    return module


@contextlib.contextmanager
def environment(**variables) -> Iterator[None]:
    """Set (value) or remove (None) environment variables for a block."""
    with mock.patch.dict(os.environ, {k: v for k, v in variables.items() if v is not None}):
        for name in [k for k, v in variables.items() if v is None]:
            os.environ.pop(name, None)
        yield
