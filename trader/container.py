from pathlib import Path
from trader.config import MMRConfig
from trader.trading.config_findings import KNOWN_TOP_LEVEL_KEYS, LIMIT_NAMES, config_findings
from trader.trading.service_identity import resolve_identity
from typing import Any, ClassVar, Dict, Mapping, Optional, Set, Tuple, Type

import inspect
import logging
import os
import shutil
import threading
import yaml


class ContainerResolutionError(ValueError):
    """Raised when Container.resolve cannot satisfy a constructor parameter."""


# The configuration directory of every deployed process. It holds the strategy
# roster, the sizing rules, the trading filter and the risk limits, and it is
# bind-mounted into the running container.
DEFAULT_CONFIG_DIR = '~/.config/mmr'

# A TEST RUN is given another one, and nothing else is: importing this package
# creates the directory when it is missing, copies every bundled template it
# does not hold into it and reads logging.yaml and trader.yaml there, so a
# host pytest run used to do all of that in the operator's live directory.
# tests/conftest.py names a scratch directory in CONFIG_DIR_VARIABLE before the
# first `trader` import. The variable is honoured only under the suite's own
# switch - TEST_RUN_SWITCH set to exactly '1', the switch under which a process
# already refuses the live services' ports
# (clientserver._refuse_live_ports_under_pytest).
# Anywhere else it is IGNORED, and said so once: honoured by every process it
# would be a second way to move a deployed service's policy files, and because
# a missing directory is created and filled with the templates, a stray setting
# would start a stack on template policy.
CONFIG_DIR_VARIABLE = 'MMR_CONFIG_DIR'
TEST_RUN_SWITCH = 'MMR_PYTEST'


def config_dir_in_force(environ: Mapping[str, str]) -> Tuple[str, str]:
    """``(directory, ignored)`` for a process with this environment.

    ``directory`` is the configuration directory as written (a leading ``~``
    is not expanded): DEFAULT_CONFIG_DIR, or what CONFIG_DIR_VARIABLE names
    when TEST_RUN_SWITCH is exactly ``'1'``. ``ignored`` is the variable's
    value when it was set and NOT honoured, otherwise ``''``.
    """
    asked = (environ.get(CONFIG_DIR_VARIABLE) or '').strip()
    if not asked:
        return DEFAULT_CONFIG_DIR, ''
    if environ.get(TEST_RUN_SWITCH) == '1':
        return asked, ''
    return DEFAULT_CONFIG_DIR, asked


_CONFIG_DIR_TEXT, _IGNORED_CONFIG_DIR = config_dir_in_force(os.environ)

MMR_CONFIG_DIR = Path(_CONFIG_DIR_TEXT).expanduser()


def ignored_config_dir_notice(ignored: str, directory: Path) -> str:
    """What a process says when CONFIG_DIR_VARIABLE is set outside a test run."""
    return (
        f'{CONFIG_DIR_VARIABLE}={ignored!r} is IGNORED: the variable is honoured only in a '
        f'test run ({TEST_RUN_SWITCH}=1). The configuration directory of this process is '
        f'{directory}.'
    )


if _IGNORED_CONFIG_DIR:
    # Once per process, at the import that fixes the directory. Logging is
    # normally not configured yet at this point (its own set-up imports this
    # module to find logging.yaml), so the line goes to stderr through
    # logging's handler of last resort.
    logging.getLogger(__name__).warning(
        ignored_config_dir_notice(_IGNORED_CONFIG_DIR, MMR_CONFIG_DIR))


def config_file_default(name: str) -> str:
    """The default path of a file of the configuration directory, as written:
    ``~/.config/mmr/<name>`` for every deployed process (the text the
    hard-coded defaults carried), and under the directory a test run named
    otherwise. Every default of that directory in the code is this.
    """
    return f'{_CONFIG_DIR_TEXT}/{name}'


def mmr_root() -> Path:
    """Find the MMR project root directory."""
    # Check env var first
    if os.getenv('MMR_ROOT'):
        return Path(os.getenv('MMR_ROOT'))
    # Walk up from this file to find the project root (contains config_defaults/)
    current = Path(__file__).resolve().parent
    while current != current.parent:
        if (current / 'config_defaults' / 'trader.yaml').exists():
            return current
        current = current.parent
    # Fallback to CWD
    return Path.cwd()


def _bundled_configs_dir() -> Path:
    """Return the path to the bundled config_defaults/ directory in the project."""
    return mmr_root() / 'config_defaults'


def shipped_config(name: str) -> Path:
    """The file of ``config_defaults/`` a first run installs as ``name``."""
    return _bundled_configs_dir() / name


def ensure_config_dir() -> Path:
    """Ensure ~/.config/mmr exists, copying bundled defaults if needed.

    On first run, YAMLs from the repo's ``config_defaults/`` directory
    (templates — see the header comment at the top of each file) are
    copied into ``~/.config/mmr/``. Existing files are never overwritten,
    so edits to the templates only affect fresh installs. The live
    config lives in ``~/.config/mmr/`` and is the sole source of truth
    for running services (bind-mounted into the container).

    Returns the path to ~/.config/mmr.
    """
    MMR_CONFIG_DIR.mkdir(parents=True, exist_ok=True)
    bundled = _bundled_configs_dir()
    if bundled.exists():
        for src in bundled.glob('*.yaml'):
            dest = MMR_CONFIG_DIR / src.name
            if not dest.exists():
                shutil.copy2(src, dest)
    return MMR_CONFIG_DIR


def default_config_path() -> str:
    """Return the default config file path (~/.config/mmr/trader.yaml)."""
    config_dir = ensure_config_dir()
    return str(config_dir / 'trader.yaml')


# The policy files of a process, by what each is: the trader configuration
# (account, mode, risk limits), the trading filter (deny / allow lists) and
# the position-sizing rules.
POLICY_FILES = ('trader_config', 'trading_filter', 'position_sizing')


def policy_files(trader_config: str) -> Dict[str, str]:
    """The full path of every policy file in force for a process that read
    ``trader_config`` (its trader.yaml, as its Container opened it - a leading
    ``~`` is not expanded, as the Container does not expand it).

    The trading filter and the sizing rules are NOT looked for beside that
    trader.yaml: their loaders read them from the configuration directory
    whatever file the process was started with, and this reports where they
    do (which directory a second stack's policy should come from is owner
    decision 140). It reads nothing and changes nothing.
    """
    from trader.trading.position_sizing import _default_path as sizing_path
    from trader.trading.trading_filter import _default_path as filter_path
    return {
        'trader_config': os.path.abspath(trader_config) if trader_config else '',
        'trading_filter': os.path.abspath(str(filter_path())),
        'position_sizing': os.path.abspath(str(sizing_path())),
    }


def policy_directories(files: Mapping[str, str]) -> Tuple[str, ...]:
    """The distinct directories the stated policy files are in, in the order
    of POLICY_FILES. More than one: the files are not in one directory."""
    directories: list = []
    for name in POLICY_FILES:
        path = files.get(name)
        if path and os.path.dirname(path) not in directories:
            directories.append(os.path.dirname(path))
    return tuple(directories)


def say_policy_files(service: str, trader_config: str, log: Any, level: int = logging.INFO) -> None:
    """What a service logs at start: the full path of every policy file in
    force (``policy_files`` of the trader.yaml its Container read) at
    ``level``, and a WARNING when they are not in one directory. Total: a line
    of the start log never ends a start."""
    try:
        files = policy_files(trader_config)
        log.log(level, '%s: policy files in force: trader configuration %s; trading filter %s; position sizing %s',
                service, files['trader_config'] or '(none)', files['trading_filter'], files['position_sizing'])
        directories = policy_directories(files)
        if len(directories) > 1:
            log.warning(
                '%s: the policy files in force are not in one directory (%s). The trading filter and the sizing '
                'rules are read from the configuration directory whatever trader.yaml a service is started with: '
                'a trading_filters.yaml or position_sizing.yaml beside %s is NOT in force',
                service, ', '.join(directories), files['trader_config'] or 'that trader.yaml')
    except Exception as ex:     # noqa: BLE001 - see the docstring
        log.warning('%s: the policy files in force could not be listed: %s: %s', service, type(ex).__name__, ex)


class _RecordingLoader(yaml.SafeLoader):
    """``yaml.SafeLoader`` that also records every TOP-LEVEL key the document states more
    than once, with the lines it stands on. The value kept is the last one, as
    ``yaml.safe_load`` keeps it: ``require_proposal_approval: true`` on its template line and
    ``require_proposal_approval: false`` appended below leaves the gate off without a word,
    and the parsed dictionary cannot show that it happened."""

    def __init__(self, stream):
        super().__init__(stream)
        self.duplicates: Tuple[Tuple[Any, Tuple[int, ...]], ...] = ()

    def construct_document(self, node):
        if isinstance(node, yaml.MappingNode):
            stated: Dict[object, list] = {}
            for key_node, _value in node.value:
                if not isinstance(key_node, yaml.ScalarNode) or key_node.tag == 'tag:yaml.org,2002:merge':
                    continue
                stated.setdefault(self.construct_object(key_node), []).append(key_node.start_mark.line + 1)
            self.duplicates = tuple((key, tuple(lines)) for key, lines in stated.items() if len(lines) > 1)
        return super().construct_document(node)


def load_recording_duplicates(stream) -> Tuple[Any, Tuple[Tuple[Any, Tuple[int, ...]], ...]]:
    """(the document as ``yaml.safe_load`` gives it, the top-level keys stated more than once
    as (key, the lines it stands on)). Python-object tags are refused, as by ``safe_load``."""
    loader = _RecordingLoader(stream)
    try:
        return loader.get_single_data(), loader.duplicates
    finally:
        loader.dispose()


class Container():
    _instance: ClassVar[Optional['Container']] = None
    _instance_lock: ClassVar[threading.Lock] = threading.Lock()

    # Constructor parameters whose value is the Container's own: what
    # __init__ wrote back from resolve_identity for this file and this
    # environment. resolve() never fills one of them from the environment
    # variable of its name. `paper_trading` is the flag of the resolved MODE
    # (trading_mode / TRADING_MODE); until 2026-12-15 PAPER_TRADING replaced
    # it for the Trader and the StrategyRuntime and for nothing else, so a
    # trader told PAPER_TRADING=false over a paper mode believed live, passed
    # its pin on a live account, and sat beside an executor that was built
    # from the mode and believed paper (BUG-86, owner decision 14a).
    #
    # `config_findings` is what THIS Container found in the file it read (owner
    # decision 15): a Trader refuses every opening while one stands, so neither
    # a CONFIG_FINDINGS variable nor a `config_findings:` key in the file may
    # put another answer there.
    _OWNED: ClassVar[frozenset] = frozenset({'paper_trading', 'config_findings'})

    def __init__(self, config_file: str = ''):
        if not config_file:
            config_file = default_config_path()

        if os.getenv('TRADER_CONFIG'):
            self.config_file = str(os.getenv('TRADER_CONFIG'))
        else:
            self.config_file = config_file

        if not os.path.exists(self.config_file):
            raise ValueError('configuration_file is not found {} or TRADER_CONFIG set incorrectly'.format(self.config_file))

        with open(self.config_file, 'r') as conf_file:
            # A SafeLoader: it refuses Python-object tags — guards against
            # YAML-based arbitrary-code-execution in trader.yaml. It also says
            # which top-level keys the file states more than once.
            loaded, duplicates = load_recording_duplicates(conf_file)
            self.configuration: Dict = loaded or {}
            self.type_instance_cache: Dict[Type, object] = {}

        # What this file states that nothing understands (owner decision 15,
        # BUG-90): a key no component reads, a key stated twice, a risk limit
        # or a policy value that is not one. Read here, from the document as
        # loaded, before anything is written back into it. The service STARTS;
        # a Trader resolved from this Container refuses every opening - never
        # an exit - until it is restarted on a file with none.
        #
        # Only of a document that is a mapping. A file that is a list, a word
        # or a number fails below, at the first key lookup, as it always did
        # (tests/test_identity_precedence.py pins that failure).
        self.findings: tuple = config_findings(
            self.configuration, KNOWN_TOP_LEVEL_KEYS, LIMIT_NAMES, duplicates
        ) if isinstance(self.configuration, dict) else ()

        self._resolve_lock = threading.Lock()
        # Tracks types currently being resolved (for circular-dep detection).
        self._resolving: Set[Type] = set()

        # Resolve relative paths against the project root so CLI works from any cwd
        root = mmr_root()
        for key in ('duckdb_path', 'history_duckdb_path', 'logfile', 'root_directory'):
            val = self.configuration.get(key)
            if val and isinstance(val, str):
                val = os.path.expanduser(val)
                if not os.path.isabs(val):
                    val = str(root / val)
                self.configuration[key] = val

        self.mmr_config: MMRConfig = MMRConfig.from_yaml(self.config_file)

        # Sync auto-resolved values back to the raw config dict so that
        # Container.resolve() picks them up (it reads from self.configuration).
        # The account, port, paper flag and normalised mode are the ones the
        # pure trader.trading.service_identity.resolve_identity gives for this
        # file and this environment - the function from_yaml() has just used.
        identity = resolve_identity(self.configuration, os.environ)
        self.configuration['ib_account'] = identity.account
        self.configuration['ib_server_port'] = identity.port
        self.configuration['paper_trading'] = identity.paper_trading
        self.configuration['trading_mode'] = identity.mode
        self.configuration['massive_api_key'] = self.mmr_config.massive.api_key
        self.configuration['massive_feed'] = self.mmr_config.massive.feed
        self.configuration['massive_delayed'] = self.mmr_config.massive.delayed
        self.configuration['twelvedata_api_key'] = self.mmr_config.twelvedata.api_key

        # The file this Container read, for an object built from it that has to
        # open the same file again (the Trader loads its risk limits from it:
        # RiskLimits.load). Written after the load, so a `trader_config:` key
        # in the YAML itself cannot name another file. Not part of the identity
        # (service_identity.resolve_identity).
        #
        # It is handed on by a name that reaches a constructor as it is.
        # resolve() expands a leading `~` in every string argument, which the
        # open() above did not: a name that begins with `~` is a file below a
        # directory called `~` here, and would be a path under the home
        # directory there. Such a name is handed on as `./~...` - the same
        # file, which resolve() leaves alone.
        #
        # With TRADER_CONFIG set, a constructor parameter called
        # `trader_config` does NOT receive this entry: resolve() fills it from
        # that variable (the one that chose this file above) and expands it
        # all the same. That is why Trader.connect() does not use its
        # parameter then.
        handed_on = self.config_file
        if isinstance(handed_on, str) and handed_on.startswith('~'):
            handed_on = os.path.join(os.curdir, handed_on)
        self.configuration['trader_config'] = handed_on
        # Written after the load as well: the findings a constructor is handed
        # are this Container's (see _OWNED), whatever the file says under that
        # name.
        self.configuration['config_findings'] = self.findings

    @classmethod
    def create(cls, config_file: str = '') -> 'Container':
        with cls._instance_lock:
            cls._instance = cls(config_file)
            return cls._instance

    @classmethod
    def instance(cls) -> 'Container':
        with cls._instance_lock:
            if cls._instance is None:
                # Auto-create with default config for backward compatibility
                cls._instance = cls()
            return cls._instance

    def _coerce_env_value(self, raw: str, param: inspect.Parameter):
        """Best-effort coerce an env-var string into the annotated type.

        Unannotated or ``str`` params pass through unchanged. For ``int``,
        ``float``, and ``bool`` we convert; a malformed value raises
        ContainerResolutionError with context on which parameter and what
        value failed, instead of the cryptic TypeError you'd otherwise get
        when the constructor runs.
        """
        ann = param.annotation
        if ann is inspect.Parameter.empty or ann is str:
            return raw
        try:
            if ann is int:
                return int(raw)
            if ann is float:
                return float(raw)
            if ann is bool:
                # Explicit spellings only. Anything else used to become False,
                # silently — including 'True ' with a trailing space or a CR,
                # 'enabled' and 'y' — and an env var OVERRIDES the YAML, so
                # REQUIRE_PROPOSAL_APPROVAL='True\r' switched the gate off.
                text = raw.strip().lower()
                if text in ('1', 'true', 'yes', 'on'):
                    return True
                if text in ('0', 'false', 'no', 'off'):
                    return False
                raise ValueError("expected one of 1/true/yes/on or 0/false/no/off")
        except (TypeError, ValueError) as ex:
            raise ContainerResolutionError(
                f'env var {param.name.upper()}={raw!r} cannot be coerced to {ann.__name__}: {ex}'
            ) from ex
        return raw

    def _say_owned_variable(self, name: str, raw: str, stated) -> None:
        """Once per Container and variable value, at ERROR: the environment
        states a value for a Container-owned parameter that disagrees with the
        one in force. The variable is not read either way."""
        in_force = self.configuration.get(name)
        if stated == in_force:
            return
        said = self.__dict__.setdefault('_owned_variables_said', set())
        if (name, raw) in said:
            return
        said.add((name, raw))
        if name == 'paper_trading':
            logging.error(
                '%s=%s is no longer read: the mode is %s (trading_mode / TRADING_MODE)',
                name.upper(), raw, self.configuration.get('trading_mode'))
        else:
            logging.error('%s=%s is not read: the value in force is %r', name.upper(), raw, in_force)

    def resolve(self, t: Type, **extra_args):
        """Build an instance of ``t`` by resolving constructor parameters from
        extra_args, env vars, and the configuration dict — in that order.

        A parameter named in ``_OWNED`` is never filled from the environment:
        its value is the one ``__init__`` wrote back into the configuration."""
        with self._resolve_lock:
            if t in self._resolving:
                chain = ' → '.join(x.__name__ for x in self._resolving) + f' → {t.__name__}'
                raise ContainerResolutionError(f'circular dependency while resolving {chain}')
            self._resolving.add(t)

        try:
            args: Dict[str, object] = {}
            missing_required: list = []
            for param in inspect.signature(t.__init__).parameters.values():
                if param.name == 'self':
                    continue
                # Skip *args and **kwargs — they're never "required" in the
                # sense that the caller has to supply them, even though
                # their ``default`` is Parameter.empty.
                if param.kind in (
                    inspect.Parameter.VAR_POSITIONAL,
                    inspect.Parameter.VAR_KEYWORD,
                ):
                    continue
                _env_val = os.getenv(param.name.upper())
                _owned = param.name in self._OWNED
                if _owned and _env_val is not None and _env_val != '':
                    # Not read. A malformed value still refuses the constructor
                    # (a variable somebody exported and nobody can read is not
                    # passed over in silence); one that disagrees with the
                    # write-back is said once.
                    self._say_owned_variable(param.name, _env_val, self._coerce_env_value(_env_val, param))
                if extra_args and param.name in extra_args.keys():
                    args[param.name] = extra_args[param.name]
                elif not _owned and _env_val is not None and _env_val != '':
                    # An empty-string env var is treated as UNSET so it can't
                    # clobber a valid YAML value. IB_ACCOUNT='' (a common
                    # docker-compose default) must not blank out the configured
                    # account and brick trading.
                    args[param.name] = self._coerce_env_value(_env_val, param)
                elif param.name in self.configuration and self.configuration[param.name] is not None:
                    args[param.name] = self.configuration[param.name]
                elif param.default is inspect.Parameter.empty:
                    # Required param with no source — capture it so we can
                    # report all at once instead of erroring on the first.
                    missing_required.append(param.name)

            if missing_required:
                raise ContainerResolutionError(
                    f'cannot resolve {t.__name__}: missing required constructor parameter(s) '
                    f'{missing_required!r}; provide them via extra_args, env vars '
                    f'(UPPERCASED), or the configuration file.'
                )

            # Expand ~ in string values that look like paths
            for key, value in args.items():
                if isinstance(value, str) and value.startswith('~'):
                    args[key] = os.path.expanduser(value)
            return t(**args)
        finally:
            with self._resolve_lock:
                self._resolving.discard(t)

    def config(self) -> Dict:
        return self.configuration

    def typed_config(self) -> MMRConfig:
        return self.mmr_config

    def resolve_cache(self, t: Type, **extra_args):
        with self._resolve_lock:
            if t in self.type_instance_cache:
                return self.type_instance_cache[t]
        instance = self.resolve(t, **extra_args)
        with self._resolve_lock:
            # Another thread may have won the race; prefer whichever landed first.
            self.type_instance_cache.setdefault(t, instance)
            return self.type_instance_cache[t]
