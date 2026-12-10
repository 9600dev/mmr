"""Invariant spec: which account, port and mode a process acts on.

THE HARM
    An order sent to an account the operator did not choose: real money traded by a service
    whose mode nobody stated, by one that read a misspelt word as the other mode, or by an
    executor that believes it is paper beside a trader pinned to a live account. Paper and
    live differ by one word in a file and one variable in an environment, and the two
    services resolve them separately.

WHAT IS STATED
    1. The spelling rule. A mode is exactly ``paper`` or ``live``, case- and
       whitespace-insensitive; every other text refuses. Exhaustive over a small alphabet and
       sampled over all text.

    2. The lattice. Five inputs decide the identity and each has a handful of values that
       matter:

           trading_mode in the YAML   absent / null / paper / live / 'Paper' / ' live ' / junk
           TRADING_MODE               unset / '' / paper / live / 'Paper'
           PAPER_TRADING              unset / true / false
           IB_ACCOUNT                 unset / '' / a D id / a U id
           IB_SERVER_PORT             unset / the paper port / the live port

       All 1,260 combinations are resolved three ways and each must give the answer WRITTEN
       OUT BELOW (``todays_identity`` / ``todays_consumers`` - a second statement of the rule,
       not an import of the first): by the pure ``resolve_identity``; by the real
       ``Container`` (the dict it resolves constructors from, and its typed config); and by
       the real ``Trader`` and ``StrategyRuntime`` constructors with the real ``AutoExecutor``
       the real ``connect()`` builds.

       Beside the lattice: an account that is NOT EMPTY but blank, or has whitespace around
       it. It is the account exactly as written - for all such text in the pure function,
       and through the real ``Container`` and ``Trader``, whose pin then refuses to start.

       And an account that is NOT THERE: the mode's own account absent from the file,
       written with no value, or empty, beside the other mode's - with or without an
       ``ib_account`` key in the file. The identity names the mode's own account, or
       IB_ACCOUNT, or NO account (and the trader's pin refuses to start): never the other
       mode's account and never the file's ``ib_account``. For all such files in the pure
       function, and through the real ``Container`` and ``Trader``.

    3. Two properties that FAIL today, as xfail(strict), each naming its defect:
       BUG-86 - an executor built for paper implies the trader's account is a paper account;
       BUG-87 - an absent or null mode never selects the live account.

READING THE TABLE
    It pins TODAY'S answers so that any change is seen, cell by cell. Most cells are also what
    the system should do. The ones marked BUG-87 / BUG-86 below are not: they are pinned as
    they are because the fix is the owner's decision (wave-2 register, decision 15), and the
    properties in section 3 say what is right. When the owner decides, those lines of the
    table change WITH the xfail markers.

Nothing here opens a socket or reads a file outside pytest's tmp directory.
"""
import inspect
import itertools
import re
from typing import NamedTuple, Optional
from unittest.mock import MagicMock

import pytest
import yaml
from hypothesis import given, settings
from hypothesis import example
from hypothesis import strategies as st

import trader.strategy.strategy_runtime as runtime_module
from trader.config import MMRConfig
from trader.container import Container
from trader.strategy.auto_executor import AutoExecutor
from trader.strategy.strategy_runtime import StrategyRuntime
from trader.trading.service_identity import normalise_mode, resolve_identity
from trader.trading.trading_runtime import AccountNotPinnedError, Trader

# ── fixtures that are not the unit ones ──────────────────────────────────────────────────────
# Two accounts of each kind (the file's and the variable's) and host-style ports in the file
# against the gateway container's in the variable: no cell can be right by coincidence.
PAPER_ACCOUNT, LIVE_ACCOUNT = 'DU111', 'U999'
PAPER_PORT, LIVE_PORT = 7497, 7496

BASE_YAML = f"""\
ib_server_address: 127.0.0.1
ib_paper_account: {PAPER_ACCOUNT}
ib_live_account: {LIVE_ACCOUNT}
ib_paper_port: {PAPER_PORT}
ib_live_port: {LIVE_PORT}
trading_runtime_ib_client_id: 905
strategy_runtime_ib_client_id: 907
universe_library: Universes
zmq_pubsub_server_address: tcp://127.0.0.1
zmq_pubsub_server_port: 1
zmq_rpc_server_address: tcp://127.0.0.1
zmq_rpc_server_port: 1
zmq_strategy_rpc_server_address: tcp://127.0.0.1
zmq_strategy_rpc_server_port: 1
zmq_messagebus_server_address: tcp://127.0.0.1
zmq_messagebus_server_port: 1
strategies_directory: strategies
strategy_config_file: strategy_runtime.yaml
"""

# label -> (the YAML line, the value the key then has: None when nothing is stated)
YAML_MODE = {
    'absent': ('', None),
    'null': ('trading_mode:\n', None),
    'paper': ('trading_mode: paper\n', 'paper'),
    'live': ('trading_mode: live\n', 'live'),
    'Paper': ('trading_mode: Paper\n', 'Paper'),
    ' live ': ('trading_mode: " live "\n', ' live '),
    'junk': ('trading_mode: papr\n', 'papr'),
}
# label -> the variable's value (None: not set)
TRADING_MODE = {'unset': None, 'empty': '', 'paper': 'paper', 'live': 'live', 'Paper': 'Paper'}
PAPER_TRADING = {'unset': None, 'true': 'true', 'false': 'false'}
IB_ACCOUNT = {'unset': None, 'empty': '', 'D-id': 'DU222', 'U-id': 'U888'}
IB_SERVER_PORT = {'unset': None, 'paper-port': '4004', 'live-port': '4003'}
VARIABLES = (('TRADING_MODE', TRADING_MODE), ('PAPER_TRADING', PAPER_TRADING),
             ('IB_ACCOUNT', IB_ACCOUNT), ('IB_SERVER_PORT', IB_SERVER_PORT))


class Cell(NamedTuple):
    labels: tuple
    yaml_mode: Optional[str]            # the YAML key's value, None when absent or null
    env: dict                           # variable -> value, None when not set

    def environment(self) -> dict:
        return {name: value for name, value in self.env.items() if value is not None}


def cells():
    for labels in itertools.product(YAML_MODE, *(values for _, values in VARIABLES)):
        env = {name: values[label] for (name, values), label in zip(VARIABLES, labels[1:])}
        yield Cell(labels, YAML_MODE[labels[0]][1], env)


CELLS = list(cells())


# ═════════════════════════════════════════════════════════════════════════════════════════════
# TODAY'S RULE, written out. This is the table: every cell's expected answer comes from here.
# ═════════════════════════════════════════════════════════════════════════════════════════════

REFUSED = 'REFUSED'

# The answers the owner has to decide (decision 15). Pinned so a change is seen, not because
# they are right - section 3 states what is.
MODE_WHEN_NOTHING_NAMES_ONE = 'live'                                    # BUG-87


def todays_identity(yaml_mode, trading_mode, ib_account, ib_server_port,
                    accounts=(PAPER_ACCOUNT, LIVE_ACCOUNT), ports=(PAPER_PORT, LIVE_PORT)):
    """(mode, account, port, paper flag) for one process, or REFUSED.

    Each argument is what is stated, None when nothing is: the YAML's ``trading_mode`` and
    the three variables. ``accounts`` / ``ports`` are the file's (paper, live) pairs.
    """
    # The mode: the variable when it is SET - an empty one is a value, and no mode - else the file's.
    stated = trading_mode if trading_mode is not None else yaml_mode
    if stated is None:
        mode = MODE_WHEN_NOTHING_NAMES_ONE
    elif stated.strip().lower() in ('paper', 'live'):
        mode = stated.strip().lower()
    else:
        return REFUSED
    paper = mode == 'paper'
    # A NON-EMPTY IB_ACCOUNT / IB_SERVER_PORT replaces what the mode chose, compared with nothing
    # (one half of BUG-86); otherwise the file's value for the mode, never the other mode's.
    account = ib_account if ib_account else accounts[0 if paper else 1]
    port = int(ib_server_port) if ib_server_port else ports[0 if paper else 1]
    return (mode, account, port, paper)


class Consumers(NamedTuple):
    trader: tuple                       # (account, port, paper flag) the Trader is built with
    runtime: tuple                      # (paper flag, trading_mode) the StrategyRuntime is built with
    executor_paper: bool                # AutoExecutor(paper_trading=...)


def todays_consumers(identity, trading_mode, paper_trading) -> Consumers:
    """What each object is built with, given the identity its process resolved.

    Two more inputs get past the identity (the other half of BUG-86): PAPER_TRADING replaces
    the paper FLAG of the Trader and of the runtime (which gates paper_only strategies), and
    the runtime is handed TRADING_MODE as typed - so 'Paper' is paper to the trader and not
    paper to the executor, which then asks for the live arm (the fail-closed direction).
    """
    mode, account, port, paper = identity
    flag = {'true': True, 'false': False}.get(paper_trading, paper)
    runtime_mode = trading_mode if trading_mode else mode
    return Consumers(trader=(account, port, flag), runtime=(flag, runtime_mode),
                     executor_paper=(runtime_mode == 'paper'))


def expected_identity(cell: Cell):
    return todays_identity(cell.yaml_mode, cell.env['TRADING_MODE'], cell.env['IB_ACCOUNT'], cell.env['IB_SERVER_PORT'])


# ═════════════════════════════════════════════════════════════════════════════════════════════
# The real stack, resolved once for the whole lattice
# ═════════════════════════════════════════════════════════════════════════════════════════════

class Resolved(NamedTuple):
    refusal: Optional[str]              # the Container refused to load: nothing was built
    written_back: Optional[tuple]       # (mode, account, port, paper) in the dict resolve() reads
    typed: Optional[tuple]              # the same four on the typed config
    trader: Optional[tuple]             # (ib_account, ib_server_port, paper_trading)
    pin_passes: Optional[bool]          # the REAL pin, against a gateway managing exactly that account
    runtime: Optional[tuple]            # (paper_trading, trading_mode)
    executor_paper: Optional[bool]      # the REAL AutoExecutor built by the REAL connect()


def _configuration_environment() -> frozenset:
    """Every variable either layer could read while building these objects (the upper-cased
    name of each mapped YAML key and of each constructor parameter): cleared, so the
    developer's shell cannot decide an answer."""
    names = {key.upper() for key in MMRConfig()._FLAT_KEY_MAP}
    for cls in (Trader, StrategyRuntime):
        names |= {name.upper() for name in inspect.signature(cls.__init__).parameters if name != 'self'}
    return frozenset(names | {'TRADER_CONFIG', 'MMR_APPROVER_KEY', 'MMR_LINK_RECONNECT_PROBES',
                              'MASSIVE_API_KEY', 'TWELVEDATA_API_KEY'})


def _resolve_through_the_real_stack(path: str, executor_flags: dict) -> Resolved:
    """What trader_service.py and strategy_service.py build, built the way they build it:
    ``Container(path)`` then ``resolve(Trader, simulation=False)`` / ``resolve(StrategyRuntime)``
    and ``connect()``. The environment is the caller's."""
    try:
        container = Container(path)
    except ValueError as refusal:
        return Resolved(f'{type(refusal).__name__}: {refusal}', None, None, None, None, None, None)
    config, typed = container.config(), container.typed_config()
    trader = container.resolve(Trader, simulation=False)
    runtime = container.resolve(StrategyRuntime)
    try:
        trader._assert_account_pinned([trader.ib_account])
        pin_passes = True
    except AccountNotPinnedError:
        pin_passes = False
    # connect() opens the stores (about 40 ms), so the executor's flag is kept per distinct
    # runtime: these three constructor arguments are the only ones that vary across the lattice.
    key = (runtime.paper_trading, runtime.trading_mode, runtime.ib_server_port)
    if key not in executor_flags:
        runtime.connect()
        assert isinstance(runtime.auto_executor, AutoExecutor)
        executor_flags[key] = runtime.auto_executor.paper_trading
    return Resolved(
        refusal=None,
        written_back=(config['trading_mode'], config['ib_account'], config['ib_server_port'], config['paper_trading']),
        typed=(typed.trading_mode, typed.ib.account, typed.ib.server_port, typed.paper_trading),
        trader=(trader.ib_account, trader.ib_server_port, trader.paper_trading),
        pin_passes=pin_passes,
        runtime=(runtime.paper_trading, runtime.trading_mode),
        executor_paper=executor_flags[key])


@pytest.fixture(scope='module')
def real(tmp_path_factory) -> dict:
    """labels -> Resolved, for all 1,260 cells."""
    root = tmp_path_factory.mktemp('identity')
    paths = {}
    for index, (label, (line, _)) in enumerate(YAML_MODE.items()):
        path = root / f'trader_{index}.yaml'
        path.write_text(BASE_YAML + f'duckdb_path: {root / "mmr.duckdb"}\n'
                                    f'history_duckdb_path: {root / "history.duckdb"}\n' + line)
        paths[label] = str(path)
    resolved, executor_flags = {}, {}
    with pytest.MonkeyPatch.context() as patch:
        for name in _configuration_environment():
            patch.delenv(name, raising=False)
        # connect() constructs these endpoint classes; none is bound or connected by it.
        for name in ('RPCClient', 'RPCServer', 'MessageBusClient'):
            patch.setattr(runtime_module, name, MagicMock())
        patch.setattr(runtime_module.bus, 'StrategyServiceApi', MagicMock())
        for cell in CELLS:
            for name, value in cell.env.items():
                if value is None:
                    patch.delenv(name, raising=False)
                else:
                    patch.setenv(name, value)
            resolved[cell.labels] = _resolve_through_the_real_stack(paths[cell.labels[0]], executor_flags)
    return resolved


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 1. The spelling rule
# ═════════════════════════════════════════════════════════════════════════════════════════════

SPACE = ' \t\n\r\x0b\x0c'


def _independent_reading(text: str) -> Optional[str]:
    """'paper' / 'live' / None, by a route that shares nothing with the implementation: a
    pattern over ASCII, for ASCII text."""
    match = re.fullmatch(rf'[{re.escape(SPACE)}]*(paper|live)[{re.escape(SPACE)}]*', text, re.IGNORECASE | re.ASCII)
    return match.group(1).lower() if match else None


class TestTheSpellingRule:
    def test_every_short_text_over_the_letters_of_the_two_words_is_read_or_refused_correctly(self):
        """EXHAUSTIVE: every string of up to five characters over the seven letters of the
        two words, a capital of each and a space - 111,111 texts. Exactly the ten that spell
        a mode are read as it (paper / Paper / paPer / PaPer; live / Live, alone or with one
        space on either side); every other one refuses."""
        alphabet = 'paerliv' + 'PL' + ' '
        read, refused = [], 0
        for length in range(6):
            for letters in itertools.product(alphabet, repeat=length):
                text = ''.join(letters)
                expected = _independent_reading(text)
                if expected is None:
                    with pytest.raises(ValueError):
                        normalise_mode(text)
                    refused += 1
                else:
                    assert normalise_mode(text) == expected, repr(text)
                    read.append(text)
        assert sorted(read) == sorted(['paper', 'Paper', 'paPer', 'PaPer', 'live', 'Live',
                                       ' live', 'live ', ' Live', 'Live '])
        assert refused == 111_111 - 10

    @given(mode=st.sampled_from(['paper', 'live']), cases=st.lists(st.booleans(), min_size=5, max_size=5),
           before=st.text(alphabet=SPACE, max_size=4), after=st.text(alphabet=SPACE, max_size=4))
    @settings(max_examples=300, deadline=None)
    def test_any_casing_of_a_mode_with_whitespace_around_it_is_that_mode(self, mode, cases, before, after):
        spelt = ''.join(letter.upper() if upper else letter for letter, upper in zip(mode, cases))
        assert normalise_mode(before + spelt + after) == mode

    @given(text=st.text(max_size=12))
    @settings(max_examples=500, deadline=None)
    def test_no_text_is_ever_read_as_anything_but_the_word_it_spells(self, text):
        """Over ALL text: the answer is paper or live, it is the text's own word once
        trimmed and lowered, and everything else refuses. Nothing is defaulted."""
        word = text.strip().lower()
        if word in ('paper', 'live'):
            assert normalise_mode(text) == word
        else:
            with pytest.raises(ValueError):
                normalise_mode(text)

    @pytest.mark.parametrize('near_miss', [
        '', ' ', 'papr', 'pape', 'papers', 'livee', 'liv', 'life', 'paper live', 'live,paper', 'paper-live',
        'p a p e r', 'paper.', '"paper"', "'live'", 'true', 'false', '1', '0', 'yes', 'no', 'none', 'null',
        'sandbox', 'demo', 'test', 'real', 'prod', 'production', 'simulation', 'dry-run', 'LİVE', 'ｌｉｖｅ'])
    def test_a_word_that_is_neither_refuses(self, near_miss):
        with pytest.raises(ValueError):
            normalise_mode(near_miss)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 2. The lattice: every cell, three ways, against the rule written out above
# ═════════════════════════════════════════════════════════════════════════════════════════════

def _differences(pairs) -> str:
    wrong = [f'{labels}: expected {expected!r}, got {got!r}' for labels, expected, got in pairs if expected != got]
    return f'{len(wrong)} cells differ:\n' + '\n'.join(wrong[:15]) if wrong else ''


class TestEveryCellOfTheLattice:
    def test_the_lattice_is_whole_and_every_kind_of_answer_is_in_it(self):
        assert len(CELLS) == 7 * 5 * 3 * 4 * 3 == 1260 and len({cell.labels for cell in CELLS}) == 1260
        answers = [expected_identity(cell) for cell in CELLS]
        assert answers.count(REFUSED) == 288
        resolved = [answer for answer in answers if answer is not REFUSED]
        assert {answer[0] for answer in resolved} == {'paper', 'live'}
        assert {answer[1] for answer in resolved} == {PAPER_ACCOUNT, LIVE_ACCOUNT, 'DU222', 'U888'}
        assert {answer[2] for answer in resolved} == {PAPER_PORT, LIVE_PORT, 4004, 4003}
        # paper under a live-looking account and live under a paper-looking one are both in the
        # table: the identity does not compare the account with the mode (BUG-86).
        assert ('paper', 'U888', PAPER_PORT, True) in resolved and ('live', 'DU222', LIVE_PORT, False) in resolved

    def test_the_pure_function_gives_every_cell_the_answer_written_out_here(self):
        pairs = []
        for cell in CELLS:
            document = yaml.safe_load(BASE_YAML + YAML_MODE[cell.labels[0]][0])
            try:
                got = tuple(resolve_identity(document, cell.environment()))
            except ValueError:
                got = REFUSED
            pairs.append((cell.labels, expected_identity(cell), got))
        assert not _differences(pairs)

    def test_the_real_container_refuses_exactly_the_cells_the_rule_refuses(self, real):
        pairs = [(cell.labels, expected_identity(cell) is REFUSED, real[cell.labels].refusal is not None)
                 for cell in CELLS]
        assert not _differences(pairs)
        refusals = {resolved.refusal for resolved in real.values() if resolved.refusal}
        assert all(refusal.startswith('ValueError: trading_mode must be ') for refusal in refusals)

    def test_the_real_container_resolves_every_other_cell_to_that_identity(self, real):
        """Both views: the dict ``Container.resolve`` hands constructors their values from,
        and the typed config. They never disagree with the rule or with each other."""
        accepted = [cell for cell in CELLS if expected_identity(cell) is not REFUSED]
        assert not _differences((cell.labels, expected_identity(cell), real[cell.labels].written_back)
                                for cell in accepted)
        assert not _differences((cell.labels, expected_identity(cell), real[cell.labels].typed)
                                for cell in accepted)

    def test_the_real_trader_runtime_and_executor_are_built_with_what_the_rule_says(self, real):
        accepted = [cell for cell in CELLS if expected_identity(cell) is not REFUSED]

        def expected(cell) -> Consumers:
            return todays_consumers(expected_identity(cell), cell.env['TRADING_MODE'], cell.env['PAPER_TRADING'])

        assert not _differences((cell.labels, expected(cell).trader, real[cell.labels].trader) for cell in accepted)
        assert not _differences((cell.labels, expected(cell).runtime, real[cell.labels].runtime) for cell in accepted)
        assert not _differences((cell.labels, expected(cell).executor_paper, real[cell.labels].executor_paper)
                                for cell in accepted)

    @given(yaml_mode=st.one_of(st.none(), st.sampled_from(['paper', 'live', 'Paper', ' LIVE\t', 'papr', '']),
                               st.text(max_size=6)),
           trading_mode=st.one_of(st.none(), st.sampled_from(['paper', 'live', ' Live', 'PAPER ', '', 'both']),
                                  st.text(max_size=6)),
           ib_account=st.one_of(st.none(), st.just(''), st.sampled_from(['DU222', 'U888', 'F123', 'du1'])),
           ib_server_port=st.one_of(st.none(), st.integers(min_value=1, max_value=65535).map(str)),
           accounts=st.tuples(st.sampled_from(['DU111', 'DF7', '']), st.sampled_from(['U999', 'I5', ''])),
           ports=st.tuples(st.integers(min_value=1, max_value=65535), st.integers(min_value=1, max_value=65535)))
    @settings(max_examples=600, deadline=None)
    def test_the_rule_holds_for_any_accounts_ports_and_spellings_not_only_the_lattices(
            self, yaml_mode, trading_mode, ib_account, ib_server_port, accounts, ports):
        document = {'ib_paper_account': accounts[0], 'ib_live_account': accounts[1],
                    'ib_paper_port': ports[0], 'ib_live_port': ports[1]}
        if yaml_mode is not None:
            document['trading_mode'] = yaml_mode
        env = {name: value for name, value in (('TRADING_MODE', trading_mode), ('IB_ACCOUNT', ib_account),
                                               ('IB_SERVER_PORT', ib_server_port)) if value is not None}
        expected = todays_identity(yaml_mode, trading_mode, ib_account, ib_server_port, accounts, ports)
        if expected is REFUSED:
            with pytest.raises(ValueError):
                resolve_identity(document, env)
        else:
            assert tuple(resolve_identity(document, env)) == expected


# ═════════════════════════════════════════════════════════════════════════════════════════════
# An account written badly: blank, or with whitespace around it
# ═════════════════════════════════════════════════════════════════════════════════════════════
# The lattice and the property above present an account that is absent, EMPTY or a well-formed
# id. Between "none given" and "an account" lie the ones a hand-edited .env or YAML produces:
# nothing but whitespace (' ', a tab), or an id with whitespace around it (' U888 ', 'U999\n').
#
# TODAY'S RULE has no special case for them, and that is what is stated: the text is the
# account, character for character, and ONLY the empty IB_ACCOUNT means "none given" (what
# compose forwards when .env names no account). No gateway manages an account by such a name,
# so the trader's pin refuses to start. Trimming the variable, trimming the file's account,
# or reading a blank variable as "none given" - the MODE's account is then selected - each
# turn that refusal into a service running on an account that is not the text anybody wrote.
# Before these were added only CrossHair, a manual-stage gate, reported the three reliably.

# Every character str.strip() removes, ASCII and not.
BLANK = SPACE + '\x1c\x1d\x1e\x1f\x85\xa0' + ''.join(map(chr, (
    0x1680, *range(0x2000, 0x200b), 0x2028, 0x2029, 0x202f, 0x205f, 0x3000)))
WELL_FORMED = ['DU222', 'U888', 'F123', 'du1', 'DU111', 'DF7', 'U999', 'I5']
_blank = st.text(alphabet=BLANK, min_size=1, max_size=3)
# Nothing but whitespace, or an id with whitespace on at least one side.
written_badly = st.one_of(
    _blank,
    st.builds(lambda before, account, after: before + account + after,
              _blank, st.sampled_from(WELL_FORMED), st.text(alphabet=BLANK, max_size=2)),
    st.builds(lambda account, after: account + after, st.sampled_from(WELL_FORMED), _blank))
as_written = st.one_of(st.just(''), st.sampled_from(WELL_FORMED), written_badly)


@pytest.fixture(scope='module')
def scratch(tmp_path_factory):
    return tmp_path_factory.mktemp('as_written')


class TestAnAccountIsActedOnExactlyAsWritten:
    @given(mode=st.sampled_from(['paper', 'live']), mode_named_by=st.sampled_from(['the file', 'TRADING_MODE']),
           ib_account=st.one_of(st.none(), as_written), accounts=st.tuples(as_written, as_written))
    @settings(max_examples=600, deadline=None)
    def test_the_identity_names_the_account_as_written_whatever_whitespace_it_holds(
            self, mode, mode_named_by, ib_account, accounts):
        """For ALL accounts - blank and padded ones included - in the variable and in the
        file: the rule written out at the top (a NON-EMPTY IB_ACCOUNT, else the file's
        account for the mode), with nothing trimmed and no blank text read as "none given"."""
        document = {'ib_paper_account': accounts[0], 'ib_live_account': accounts[1],
                    'ib_paper_port': PAPER_PORT, 'ib_live_port': LIVE_PORT}
        env = {}
        if mode_named_by == 'the file':
            document['trading_mode'] = mode
        else:
            env['TRADING_MODE'] = mode
        if ib_account is not None:
            env['IB_ACCOUNT'] = ib_account
        expected = todays_identity(document.get('trading_mode'), env.get('TRADING_MODE'), ib_account, None, accounts)
        assert expected is not REFUSED and tuple(resolve_identity(document, env)) == expected

    @pytest.mark.parametrize('mode, in_the_file, ib_account, account', [
        pytest.param('live', 'U999', ' ', ' ', id='IB_ACCOUNT is one space'),
        pytest.param('paper', 'DU111', '\t', '\t', id='IB_ACCOUNT is a tab'),
        pytest.param('paper', 'DU111', ' U888 ', ' U888 ', id='IB_ACCOUNT has a space on either side'),
        pytest.param('paper', ' DU111 ', None, ' DU111 ', id='the paper account in the file has a space on either side'),
        pytest.param('live', 'U999\n', None, 'U999\n', id='the live account in the file ends with a newline'),
        pytest.param('live', 'U999\n', '', 'U999\n', id='the same beside the EMPTY IB_ACCOUNT compose forwards'),
        # the accounts CrossHair answered the three wrong rules with
        pytest.param('live', 'U999', '\x85', '\x85', id='IB_ACCOUNT is a next-line character'),
        pytest.param('paper', 'DU111', chr(0x3000), chr(0x3000), id='IB_ACCOUNT is an ideographic space'),
        pytest.param('live', '\x00\x1c', None, '\x00\x1c', id='the live account in the file ends with a file separator'),
    ])
    def test_each_of_these_is_the_account_character_for_character(self, mode, in_the_file, ib_account, account):
        """Pinned by name: blank and padded accounts of the kind the three wrong rules were
        answered with."""
        document = {'trading_mode': mode, f'ib_{mode}_account': in_the_file}
        env = {} if ib_account is None else {'IB_ACCOUNT': ib_account}
        assert resolve_identity(document, env).account == account

    @given(mode=st.sampled_from(['paper', 'live']), written=written_badly,
           written_in=st.sampled_from(['IB_ACCOUNT', "the file's account for the mode", 'the variable of that key']))
    @settings(max_examples=150, deadline=None)
    def test_a_trader_never_starts_on_an_account_other_than_the_text_that_was_written(
            self, scratch, mode, written, written_in):
        """Through the real Container and the real Trader, for ALL accounts written badly:
        the text reaches the trader as it was written, and the real pin refuses a gateway
        that manages every account it could have been meant for - the id inside the
        whitespace and both of the file's own. Nothing is repaired on the way."""
        document = yaml.safe_load(BASE_YAML)
        document.update(trading_mode=mode, duckdb_path=str(scratch / 'mmr.duckdb'),
                        history_duckdb_path=str(scratch / 'history.duckdb'))
        key, env = f'ib_{mode}_account', {}
        if written_in == 'IB_ACCOUNT':
            env['IB_ACCOUNT'] = written
        elif written_in == 'the variable of that key':
            env[key.upper()] = written
        else:
            document[key] = written
        path = scratch / 'trader.yaml'
        path.write_text(yaml.safe_dump(document))
        with pytest.MonkeyPatch.context() as patch:
            for name in _configuration_environment():
                patch.delenv(name, raising=False)
            for name, value in env.items():
                patch.setenv(name, value)
            container = Container(str(path))
            trader = container.resolve(Trader, simulation=False)
        assert container.config()['ib_account'] == container.typed_config().ib.account == written
        assert trader.ib_account == written
        meant_for = sorted({written.strip(), PAPER_ACCOUNT, LIVE_ACCOUNT} - {''})
        with pytest.raises(AccountNotPinnedError):
            trader._assert_account_pinned(meant_for)


# ═════════════════════════════════════════════════════════════════════════════════════════════
# An account that is not there: the mode's own account missing, an `ib_account` in the file
# ═════════════════════════════════════════════════════════════════════════════════════════════
# Everything above writes BOTH per-mode accounts into the file and never an `ib_account` key.
# So two shapes an ordinary trader.yaml has were never presented to the rule:
#
#   * the mode's OWN account is missing - no `ib_paper_account` line, the line with no value
#     (`ib_paper_account:`), or the empty text the shipped template has (`ib_paper_account: ''`)
#     - while the other mode's account is configured. A paper-only install is exactly this
#     file for the live mode.
#   * the file has an `ib_account` key - the name of the variable and of the Trader's own
#     parameter, the natural thing to write by hand - beside IB_ACCOUNT, or beside a mode that
#     has no account.
#
# TODAY'S RULE, and what is stated: the identity names the mode's OWN account, or a non-empty
# IB_ACCOUNT, or NO account - and with none the trader's pin refuses to start. It never names
# the other mode's account and never the file's `ib_account`.
#
# No test above presents either shape. Three wrong rules were therefore held by nothing in
# this file, and elsewhere only by one differential property on the few such files it
# happened to draw (in review two of the three passed whole runs of every test, with deal's
# contracts on and off): the LIVE account selected in paper mode when the paper account is
# missing; the file's `ib_account` beating the IB_ACCOUNT variable; and a Container that
# hands the Trader the file's `ib_account` when the mode has no account - an account nobody
# selected, which the pin then ACCEPTS if the gateway manages it.

class _NotInTheFile:
    def __repr__(self) -> str:
        return 'NOT_IN_THE_FILE'


NOT_IN_THE_FILE = _NotInTheFile()
# One account key of the file: the line absent, the line with no value (None), or any text.
in_the_file = st.one_of(st.just(NOT_IN_THE_FILE), st.none(), as_written)


def _stated_by_the_file(written) -> str:
    """The account a file states under one key: none ('') when the line is absent or has no
    value, else the text."""
    return '' if written is NOT_IN_THE_FILE or written is None else written


class TestAModeNeverGetsAnAccountThatIsNotItsOwn:
    @given(mode=st.sampled_from(['paper', 'live']), mode_named_by=st.sampled_from(['the file', 'TRADING_MODE']),
           paper=in_the_file, live=in_the_file, ib_account_in_the_file=in_the_file,
           ib_account=st.one_of(st.none(), as_written))
    # Tried in every run, not only when drawn - the inputs the three wrong rules are wrong on:
    @example(mode='paper', mode_named_by='the file', paper=NOT_IN_THE_FILE, live='U999',
             ib_account_in_the_file=NOT_IN_THE_FILE, ib_account=None)
    @example(mode='paper', mode_named_by='TRADING_MODE', paper=None, live='U999',
             ib_account_in_the_file=NOT_IN_THE_FILE, ib_account='')
    @example(mode='live', mode_named_by='the file', paper='DU111', live=NOT_IN_THE_FILE,
             ib_account_in_the_file=NOT_IN_THE_FILE, ib_account=None)
    @example(mode='live', mode_named_by='TRADING_MODE', paper='DU111', live=None,
             ib_account_in_the_file=NOT_IN_THE_FILE, ib_account='')
    @example(mode='paper', mode_named_by='the file', paper='DU111', live='U999',
             ib_account_in_the_file='U_STATED', ib_account='U888')
    @example(mode='live', mode_named_by='the file', paper='DU111', live='U999',
             ib_account_in_the_file='DU_STATED', ib_account='DU222')
    @example(mode='live', mode_named_by='the file', paper='DU111', live='U999',
             ib_account_in_the_file='', ib_account='U888')
    @example(mode='paper', mode_named_by='the file', paper=None, live='U999',
             ib_account_in_the_file='DU_STATED', ib_account=None)
    @example(mode='live', mode_named_by='TRADING_MODE', paper='DU111', live=NOT_IN_THE_FILE,
             ib_account_in_the_file='U_STATED', ib_account='')
    @settings(max_examples=800, deadline=None)
    def test_the_identity_names_the_modes_own_account_or_ib_account_or_none(
            self, mode, mode_named_by, paper, live, ib_account_in_the_file, ib_account):
        """For ALL files in which each mode's account is absent, written with no value, or
        any text, and which may also hold an ``ib_account`` of any text or none - and for
        IB_ACCOUNT unset, empty or any text: the rule written out at the top, in which a mode
        whose account the file does not state has NO account. Never the other mode's, and
        never the file's ``ib_account``."""
        document = {'ib_paper_port': PAPER_PORT, 'ib_live_port': LIVE_PORT}
        for key, written in (('ib_paper_account', paper), ('ib_live_account', live),
                             ('ib_account', ib_account_in_the_file)):
            if written is not NOT_IN_THE_FILE:
                document[key] = written
        env = {}
        if mode_named_by == 'the file':
            document['trading_mode'] = mode
        else:
            env['TRADING_MODE'] = mode
        if ib_account is not None:
            env['IB_ACCOUNT'] = ib_account
        accounts = (_stated_by_the_file(paper), _stated_by_the_file(live))
        expected = todays_identity(document.get('trading_mode'), env.get('TRADING_MODE'), ib_account, None, accounts)
        assert expected is not REFUSED and tuple(resolve_identity(document, env)) == expected

    @pytest.mark.parametrize('document, env, account', [
        pytest.param({'trading_mode': 'paper', 'ib_live_account': 'U999'}, {}, '',
                     id='paper: no paper account line, the live account configured'),
        pytest.param({'trading_mode': 'paper', 'ib_paper_account': None, 'ib_live_account': 'U999'}, {}, '',
                     id='paper: the paper account written with no value'),
        pytest.param({'trading_mode': 'live', 'ib_paper_account': 'DU111'}, {}, '',
                     id='live: no live account line, the paper account configured'),
        pytest.param({'trading_mode': 'live', 'ib_paper_account': 'DU111', 'ib_live_account': None}, {}, '',
                     id='live: the live account written with no value'),
        pytest.param({'trading_mode': 'paper', 'ib_paper_account': '', 'ib_live_account': 'U999'}, {}, '',
                     id='paper: the paper account empty'),
        pytest.param({'trading_mode': 'live', 'ib_paper_account': 'DU111', 'ib_live_account': ''}, {}, '',
                     id='live: the live account empty, as the shipped template has it'),
        pytest.param({'ib_live_account': 'U999'}, {'TRADING_MODE': 'paper', 'IB_ACCOUNT': ''}, '',
                     id='TRADING_MODE=paper and the EMPTY IB_ACCOUNT compose forwards, no paper account'),
        pytest.param({'ib_paper_account': 'DU111', 'ib_live_account': None}, {'TRADING_MODE': 'live', 'IB_ACCOUNT': ''}, '',
                     id='TRADING_MODE=live and the EMPTY IB_ACCOUNT, the live account written with no value'),
        pytest.param({'trading_mode': 'paper', 'ib_account': 'U_STATED', 'ib_paper_account': 'DU111',
                      'ib_live_account': 'U999'}, {'IB_ACCOUNT': 'U888'}, 'U888',
                     id='paper: IB_ACCOUNT beside an ib_account in the file'),
        pytest.param({'trading_mode': 'live', 'ib_account': 'DU_STATED', 'ib_paper_account': 'DU111',
                      'ib_live_account': 'U999'}, {'IB_ACCOUNT': 'U888'}, 'U888',
                     id='live: IB_ACCOUNT beside an ib_account in the file'),
        pytest.param({'trading_mode': 'live', 'ib_account': None, 'ib_paper_account': 'DU111',
                      'ib_live_account': 'U999'}, {'IB_ACCOUNT': 'DU222'}, 'DU222',
                     id='live: IB_ACCOUNT beside an ib_account with no value'),
        pytest.param({'trading_mode': 'paper', 'ib_account': 'U_STATED', 'ib_paper_account': 'DU111',
                      'ib_live_account': 'U999'}, {}, 'DU111',
                     id='paper: an ib_account in the file beside the paper account'),
        pytest.param({'trading_mode': 'paper', 'ib_account': 'DU_STATED', 'ib_live_account': 'U999'}, {}, '',
                     id='paper: an ib_account in the file and no paper account'),
        pytest.param({'trading_mode': 'live', 'ib_account': 'U_STATED', 'ib_paper_account': 'DU111',
                      'ib_live_account': None}, {'IB_ACCOUNT': ''}, '',
                     id='live: an ib_account in the file, the live account with no value, the EMPTY IB_ACCOUNT'),
    ])
    def test_each_of_these_names_the_modes_own_account_or_ib_account_or_none(self, document, env, account):
        """Pinned by name: one of each shape the three wrong rules are wrong on, in both
        modes."""
        assert resolve_identity(document, env).account == account

    @given(mode=st.sampled_from(['paper', 'live']),
           paper=st.one_of(st.just(NOT_IN_THE_FILE), st.none(), st.sampled_from(['', 'DU111', 'DF7', 'DU222'])),
           live=st.one_of(st.just(NOT_IN_THE_FILE), st.none(), st.sampled_from(['', 'U999', 'I5', 'U888'])),
           ib_account_in_the_file=st.one_of(st.just(NOT_IN_THE_FILE), st.none(), st.sampled_from(WELL_FORMED),
                                            written_badly),
           ib_account=st.one_of(st.none(), st.just(''), st.sampled_from(WELL_FORMED)))
    @example(mode='paper', paper=NOT_IN_THE_FILE, live='U999', ib_account_in_the_file=NOT_IN_THE_FILE, ib_account=None)
    @example(mode='paper', paper=None, live='DU222', ib_account_in_the_file=NOT_IN_THE_FILE, ib_account='')
    @example(mode='live', paper='DU111', live=NOT_IN_THE_FILE, ib_account_in_the_file=NOT_IN_THE_FILE, ib_account=None)
    @example(mode='live', paper='U888', live=None, ib_account_in_the_file=NOT_IN_THE_FILE, ib_account='')
    @example(mode='paper', paper='DU111', live='U999', ib_account_in_the_file='DF7', ib_account='DU222')
    @example(mode='live', paper='DU111', live='U999', ib_account_in_the_file='I5', ib_account='U888')
    @example(mode='paper', paper=None, live='U999', ib_account_in_the_file='DU222', ib_account='')
    @example(mode='live', paper='DU111', live=NOT_IN_THE_FILE, ib_account_in_the_file='U888', ib_account=None)
    @example(mode='live', paper='DU111', live='', ib_account_in_the_file=NOT_IN_THE_FILE, ib_account=None)
    @example(mode='paper', paper='', live='U999', ib_account_in_the_file='DU222', ib_account='')
    @settings(max_examples=200, deadline=None)
    def test_a_trader_is_never_built_on_an_account_that_is_not_its_modes_own_or_ib_account(
            self, scratch, mode, paper, live, ib_account_in_the_file, ib_account):
        """Through the real Container and the real Trader, for ALL such files and for
        IB_ACCOUNT unset, empty or an id: the account the Container resolves - in the dict
        constructors are filled from and in the typed config - and the account the Trader is
        built with are the rule's: the mode's own, or IB_ACCOUNT, or none.

        And with none, the service does not start: the real pin refuses a gateway that
        manages EVERY account the file names - the other mode's and the file's
        ``ib_account`` among them - so there is no account it could go on to trade."""
        document = yaml.safe_load(BASE_YAML)
        del document['ib_paper_account'], document['ib_live_account']
        document.update(trading_mode=mode, duckdb_path=str(scratch / 'mmr.duckdb'),
                        history_duckdb_path=str(scratch / 'history.duckdb'))
        for key, written in (('ib_paper_account', paper), ('ib_live_account', live),
                             ('ib_account', ib_account_in_the_file)):
            if written is not NOT_IN_THE_FILE:
                document[key] = written
        expected = todays_identity(mode, None, ib_account, None,
                                   (_stated_by_the_file(paper), _stated_by_the_file(live)))
        assert expected is not REFUSED
        account = expected[1]
        path = scratch / 'trader.yaml'
        path.write_text(yaml.safe_dump(document))
        with pytest.MonkeyPatch.context() as patch:
            for name in _configuration_environment():
                patch.delenv(name, raising=False)
            if ib_account is not None:
                patch.setenv('IB_ACCOUNT', ib_account)
            container = Container(str(path))
            trader = container.resolve(Trader, simulation=False)
        assert container.config()['ib_account'] == container.typed_config().ib.account == account
        assert trader.ib_account == account
        if account == '':
            named = {text for text in (paper, live, ib_account_in_the_file) if isinstance(text, str)}
            named |= {text.strip() for text in named}
            with pytest.raises(AccountNotPinnedError, match='no ib_account configured'):
                trader._assert_account_pinned(sorted(named - {''}))


# ═════════════════════════════════════════════════════════════════════════════════════════════
# What follows from the table, stated as the harm it prevents
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestNoModeIsGuessed:
    def test_a_stated_word_that_is_neither_mode_builds_nothing(self, real):
        """junk in the file, or an EMPTY variable: no Container, so no Trader, no runtime,
        no connection - whatever the other four inputs say."""
        for cell in CELLS:
            stated = cell.env['TRADING_MODE'] if cell.env['TRADING_MODE'] is not None else cell.yaml_mode
            if stated is not None and stated.strip().lower() not in ('paper', 'live'):
                assert real[cell.labels].refusal is not None, cell.labels
                assert real[cell.labels].trader is None and real[cell.labels].runtime is None

    def test_the_variable_decides_against_any_file(self, real):
        """TRADING_MODE=paper never resolves live and TRADING_MODE=live never paper, for
        every spelling in the file, junk included - the variable is what compose, the
        entrypoint and start_mmr.sh hand a service."""
        for cell in CELLS:
            if cell.env['TRADING_MODE'] in ('paper', 'live', 'Paper'):
                assert real[cell.labels].written_back[0] == cell.env['TRADING_MODE'].lower(), cell.labels

    def test_without_ib_account_each_mode_gets_its_own_account_and_never_the_others(self, real):
        for cell in CELLS:
            resolved = real[cell.labels]
            if resolved.refusal is None and not cell.env['IB_ACCOUNT']:
                mode, account, _, paper = resolved.written_back
                assert account == (PAPER_ACCOUNT if mode == 'paper' else LIVE_ACCOUNT), cell.labels
                assert paper is (mode == 'paper')


class TestTheTraderNeverContradictsItself:
    def test_a_trader_that_passes_its_pin_holds_an_account_of_the_kind_it_believes(self, real):
        """The trader's own belief and its own account: paper accounts start with D. Holds in
        every cell - the pin is the one check there is."""
        checked = 0
        for cell in CELLS:
            resolved = real[cell.labels]
            if resolved.refusal is None and resolved.pin_passes:
                account, _, paper = resolved.trader
                assert paper is account.startswith('D'), cell.labels
                checked += 1
        assert checked > 500

    def test_with_no_override_variable_the_executor_and_the_trader_agree(self, real):
        """The part of BUG-86's property that holds: with PAPER_TRADING and IB_ACCOUNT out of
        the picture, an executor built for paper sits beside a trader that believes paper on
        a paper account."""
        checked = 0
        for cell in CELLS:
            resolved = real[cell.labels]
            if resolved.refusal is None and cell.env['PAPER_TRADING'] is None and not cell.env['IB_ACCOUNT']:
                account, _, paper = resolved.trader
                if resolved.executor_paper:
                    assert paper and account == PAPER_ACCOUNT and resolved.pin_passes, cell.labels
                    checked += 1
        assert checked > 20


# ═════════════════════════════════════════════════════════════════════════════════════════════
# 3. What must hold and does not, yet
# ═════════════════════════════════════════════════════════════════════════════════════════════

class TestWhatMustHoldAndDoesNotYet:
    @pytest.mark.xfail(strict=True, reason='BUG-86: PAPER_TRADING, IB_ACCOUNT and IB_SERVER_PORT each override what the '
                                           'mode chose for the Trader while the executor is built from trading_mode alone, '
                                           'so the trader passes its pin on a live account beside an executor that believes '
                                           'paper and never asks for the live arm (27 of 1,260 cells)')
    def test_an_executor_built_for_paper_implies_the_traders_account_is_a_paper_account(self, real):
        """For ALL combinations of the five inputs: if the trader can start (its pin passes)
        on an account that is not a paper account, no executor resolved from the same file
        and environment believes it is trading paper."""
        offending = [cell.labels for cell in CELLS
                     if real[cell.labels].refusal is None
                     and real[cell.labels].executor_paper
                     and real[cell.labels].pin_passes
                     and not real[cell.labels].trader[0].startswith('D')]
        assert not offending, f'{len(offending)} cells, e.g. {offending[:3]}'

    @pytest.mark.parametrize('yaml_label', ['absent', 'null'])
    @pytest.mark.xfail(strict=True, reason='BUG-87: with no trading_mode line, or the key with no value, and no '
                                           'TRADING_MODE in the environment, the mode defaults to live: the LIVE '
                                           'account and port are selected')
    def test_an_absent_or_null_mode_never_selects_the_live_account(self, real, yaml_label):
        """A missing or unreadable mode never selects real money: the service refuses, or
        resolves the paper account and port."""
        selected_live = []
        for cell in CELLS:
            if cell.labels[0] == yaml_label and cell.env['TRADING_MODE'] is None:
                resolved = real[cell.labels]
                if resolved.refusal is None and resolved.written_back[0] != 'paper':
                    selected_live.append((cell.labels, resolved.written_back))
        assert not selected_live, f'{len(selected_live)} cells, e.g. {selected_live[:2]}'
