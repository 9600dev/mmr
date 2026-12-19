"""Which account, port and mode a process acts on - one pure, enumerable answer.

WHY THIS MODULE EXISTS
    The rule that picks the IB account and port a service connects to, and whether it
    believes it is trading paper, lived inline at the bottom of ``MMRConfig.from_yaml`` and
    was read back field by field in ``Container.__init__``. It was reached only through a
    file on disk and the process environment, so it had examples and nothing else: the suite
    called ``from_yaml`` 79 times and never once with ``TRADING_MODE`` in the environment -
    the input compose, the container entrypoint and ``scripts/start_services.sh`` all use. Eleven wrong
    versions of the precedence passed every test that executed the code (the environment's
    mode ignored, each write-back dropped, the paper flag inverted, the live account
    written back in every mode).

    Extracted, the rule is a function of two mappings - the parsed YAML and the environment
    - with a finite set of inputs that matter. That makes it contract-checked by ``deal`` at
    runtime, symbolically checked by CrossHair, mutation-tested, and ENUMERATED: every cell
    of (mode in the YAML) x TRADING_MODE x PAPER_TRADING x IB_ACCOUNT x IB_SERVER_PORT is
    pinned in ``tests/invariants/test_service_identity.py`` and compared, cell by cell, with
    what the inline code answered before the extraction
    (``tests/identity_lattice_14b.tsv``; the 72 cells in which nothing names a mode were
    recorded again with owner decision 14b).

WHAT IS STATED HERE IS TODAY'S RULE, HAZARDS INCLUDED
    The contracts below describe what the code does, not what it should do. One part of it
    is a registered defect and is the owner's to change (decision 15 of the wave-2
    register):

    * ``IB_ACCOUNT`` and ``IB_SERVER_PORT`` replace what the mode chose and are compared
      with nothing, so the identity can name a live account under the paper mode (one half
      of BUG-86; the trader's account pin is what then refuses it - the paper flag it pins
      by is this identity's, and ``PAPER_TRADING`` no longer replaces it).

THE RULE
    For each key, ``from_yaml`` takes the environment variable of the UPPER-CASED name when
    it is set - an empty string counts as set - and the YAML value otherwise.

    mode      ``trading_mode``, as text, trimmed and lowered; exactly ``paper`` or ``live``,
              anything else raises. Absent (or null) everywhere: ``paper`` (owner decision
              14b, 2026-12-13; it was ``live`` until then, BUG-87) - real money is never
              selected by omission. An EMPTY ``TRADING_MODE`` is a value, and refuses.
    account   a non-empty ``IB_ACCOUNT`` variable; otherwise ``ib_paper_account`` or
              ``ib_live_account``, by mode. A YAML ``ib_account`` is never the answer.
    port      a non-empty ``IB_SERVER_PORT`` variable; otherwise ``ib_paper_port`` or
              ``ib_live_port``, by mode. A YAML ``ib_server_port`` is never the answer -
              but it is still read as a whole number, and refuses to start when it is not.
    paper     ``mode == 'paper'``, and nothing else.

WHAT THIS IS NOT
    It is the identity ONE process resolves. ``Container.resolve`` still lets the
    environment variable of a constructor parameter beat these values - the raw
    ``TRADING_MODE`` reaches the runtime as typed, and so decides the executor's flag - with
    one exception since owner decision 14a (2026-12-15): ``paper_trading`` is the Container's
    own, always this identity's flag, and a ``PAPER_TRADING`` that disagrees is said at ERROR
    and not read. What trader_service resolved is not compared with what strategy_service
    did HERE: the executor asks the trader (``get_trading_identity``) before each opening and
    applies paper rules only when its own mode is paper and the trader states mode paper on a
    paper account (``signal_decision.opening_rules``).
"""

from collections.abc import Mapping
from typing import Any, NamedTuple

import deal

MODES = ('paper', 'live')

# The values of trader/config.py's dataclass defaults, which this function is handed no
# other way (config.py imports this module). tests/test_identity_precedence.py holds the two
# to each other.
DEFAULT_MODE = 'paper'          # owner decision 14b: what an absent or null mode means (it was 'live', BUG-87)
DEFAULT_PAPER_PORT = 7497       # TWS / the gateway's host-side mapping
DEFAULT_LIVE_PORT = 7496


class ServiceIdentity(NamedTuple):
    """What (yaml, env) select. ``Container.__init__`` writes these four back under
    ``trading_mode`` / ``ib_account`` / ``ib_server_port`` / ``paper_trading``, which is how
    a constructor resolved by the Container is given them."""
    mode: str               # 'paper' or 'live'
    account: str            # may be '' (nothing configured): the trader's pin refuses it
    port: int
    paper_trading: bool


@deal.pre(lambda text: isinstance(text, str))
@deal.raises(ValueError)
@deal.ensure(lambda text, result: result in MODES,
             message='a mode is paper or live and nothing else')
@deal.ensure(lambda text, result: result == text.strip().lower(),
             message='the mode is the text itself, trimmed and lowered: no spelling of one mode is read as the other')
def normalise_mode(text: str) -> str:
    """``'paper'`` or ``'live'`` for any casing of either with whitespace around it;
    ``ValueError`` for everything else, the empty string included.

    The account and the port follow from this, and every test of the result used to be
    ``== 'paper'`` with LIVE as the else branch: 'Paper', 'paper ' and an empty
    ``TRADING_MODE`` all selected the live account. Refusing is the only safe reading of a
    word that is neither.
    """
    mode = text.strip().lower()
    if mode not in MODES:
        raise ValueError(
            f"trading_mode must be 'paper' or 'live', got {text!r} — "
            f"refusing to guess which account to trade")
    return mode


def _stated(yaml: Mapping[str, Any], env: Mapping[str, str], key: str) -> Any:
    """What is stated for ``key``, by ``from_yaml``'s rule: the environment variable of the
    upper-cased name when it is SET (an empty string is a value here), else the YAML's.
    ``None`` when neither names one."""
    in_environment = env.get(key.upper())
    return in_environment if in_environment is not None else yaml.get(key)


def _text(value: Any, default: str) -> str:
    return default if value is None else str(value)


def _whole(value: Any, default: int) -> int:
    return default if value is None else int(value)


@deal.pre(lambda yaml, env: isinstance(yaml, Mapping) and isinstance(env, Mapping))
# The mode refusal is a ValueError; a port that is not a whole number raises whatever
# int() raises for it (ValueError for text and NaN, TypeError for a list, OverflowError
# for infinity). All three end startup.
@deal.raises(ValueError, TypeError, OverflowError)
@deal.ensure(lambda yaml, env, result: result.mode in MODES,
             message='resolved a mode that is neither paper nor live')
@deal.ensure(lambda yaml, env, result: result.paper_trading is (result.mode == 'paper'),
             message='the paper flag is the mode, and nothing else')
@deal.ensure(
    lambda yaml, env, result: (env.get('TRADING_MODE') is None
                               or result.mode == str(env['TRADING_MODE']).strip().lower()),
    message='TRADING_MODE in the environment, when set, is the mode')
@deal.ensure(
    lambda yaml, env, result: (env.get('TRADING_MODE') is not None or yaml.get('trading_mode') is None
                               or result.mode == str(yaml['trading_mode']).strip().lower()),
    message='without TRADING_MODE the YAML key is the mode')
@deal.ensure(
    lambda yaml, env, result: (env.get('TRADING_MODE') is not None or yaml.get('trading_mode') is not None
                               or result.mode == DEFAULT_MODE),
    message='a mode that nothing names is paper')
@deal.ensure(
    lambda yaml, env, result: not env.get('IB_ACCOUNT') or result.account == env['IB_ACCOUNT'],
    message='a non-empty IB_ACCOUNT is the account, whatever the mode')
@deal.ensure(
    lambda yaml, env, result: bool(env.get('IB_ACCOUNT')) or result.account == _text(
        _stated(yaml, env, 'ib_paper_account' if result.mode == 'paper' else 'ib_live_account'), ''),
    message="without IB_ACCOUNT the account is the one configured for the mode, never the other mode's")
@deal.ensure(
    lambda yaml, env, result: not env.get('IB_SERVER_PORT') or result.port == int(env['IB_SERVER_PORT']),
    message='a non-empty IB_SERVER_PORT is the port, whatever the mode')
@deal.ensure(
    lambda yaml, env, result: bool(env.get('IB_SERVER_PORT')) or result.port == (
        _whole(_stated(yaml, env, 'ib_paper_port'), DEFAULT_PAPER_PORT) if result.mode == 'paper'
        else _whole(_stated(yaml, env, 'ib_live_port'), DEFAULT_LIVE_PORT)),
    message="without IB_SERVER_PORT the port is the one configured for the mode, never the other mode's")
def resolve_identity(yaml: Mapping[str, Any], env: Mapping[str, str]) -> ServiceIdentity:
    """The mode, account, port and paper flag that the parsed trader.yaml ``yaml`` and the
    environment ``env`` select - or the refusal ``MMRConfig.from_yaml`` raises for them.

    Read in the order ``from_yaml`` reads its keys, so that when two things are wrong the
    error is the same one.
    """
    # `ib_server_port` is read as a whole number like every such key - so a YAML value that
    # is not one, or an EMPTY variable, refuses to start - and is then used only when the
    # VARIABLE is non-empty (below).
    stated_port = _stated(yaml, env, 'ib_server_port')
    if stated_port is not None:
        int(stated_port)
    paper_account = _text(_stated(yaml, env, 'ib_paper_account'), '')
    live_account = _text(_stated(yaml, env, 'ib_live_account'), '')
    paper_port = _whole(_stated(yaml, env, 'ib_paper_port'), DEFAULT_PAPER_PORT)
    live_port = _whole(_stated(yaml, env, 'ib_live_port'), DEFAULT_LIVE_PORT)
    mode = normalise_mode(_text(_stated(yaml, env, 'trading_mode'), DEFAULT_MODE))
    paper_trading = mode == 'paper'

    account_in_environment = env.get('IB_ACCOUNT')
    if account_in_environment:
        account = account_in_environment
    else:
        account = paper_account if paper_trading else live_account

    port_in_environment = env.get('IB_SERVER_PORT')
    if port_in_environment:
        port = int(port_in_environment)
    else:
        port = paper_port if paper_trading else live_port

    return ServiceIdentity(mode=mode, account=account, port=port, paper_trading=paper_trading)
