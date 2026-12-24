"""What no LLM is given: account numbers, logins, passwords, keys, addresses, and the name of the person at this machine.

Everything that MMR hands to an LLM through a trigger goes through here: the whole prompt of one that is called, every
answer of its one tool, and what ``triggers wait`` prints. What an LLM needs of an account number is which kind of
account it is, and that stands in its place.

Known are: what the settings and the environment say is an account, a login, a password or a key; the login of this
machine and its home; the full name that the machine and git have. A name that somebody writes into their own words
in another way is not known to be one.
"""

from __future__ import annotations

import functools
import getpass
import json
import os
import re
import subprocess
from pathlib import Path
from typing import Any, Iterator, Mapping, NamedTuple, Pattern, Set, Tuple

# As IBKR writes them: U1234567, a paper one DU1234567 or DUA123456, F and I of advisors. Not an ISIN (US and ten digits).
_ACCOUNT = re.compile(r'(?<![A-Za-z0-9])(D?)[UFI][A-Z]?\d{5,9}(?![A-Za-z0-9])')
_ADDRESS = re.compile(r'[\w.+-]+@[\w-]+(?:\.[\w-]+)*\.[A-Za-z]{2,}')
_HOME = re.compile(r'''/(?:Users|home)/(?:[^/\s"'\\:,;)]|\\u[0-9a-fA-F]{4})+''')
_ARGUMENT = re.compile(r'''(--[\w-]*(?:key|token|password|secret)[=\s]+)(?!<)(?:"(?:[^"\\]|\\.)*"|'[^']*'|\S+)''', re.IGNORECASE)
MOST = 20_000_000                        # bytes of an answer that are looked through
_SECRET = re.compile(r'account|passw|user_?id|user_?name|login|(?:^|_)key(?:$|_)|api_?key|token|secret|credential', re.IGNORECASE)
# Values of such settings that say nothing of anybody, and logins that are nobody's name.
_WORDS = frozenset('none null true false yes disabled enabled default paper live local changeme password secret token success message data title error status'.split())
_LOGINS = frozenset('root trader admin administrator user users ubuntu debian runner docker nobody guest test home node app service'.split())


class _Known(NamedTuple):
    values: Pattern[str]
    names: Pattern[str]
    home: str


def _is_a_word(value: str) -> bool:
    """One of the language in which orders are given: taken out, "never open a short" would be "open a short". ``NVDA`` as well."""
    from trader.triggers.briefing import WORDS
    return value.lower() in _WORDS or value.isalpha() and (len(value) < 6 or re.search(rf'(?<!\w){re.escape(value)}(?!\w)', WORDS, re.IGNORECASE) is not None)


def _values(settings: Mapping[str, Any]) -> Iterator[str]:
    return (value.strip() for name, value in settings.items() if _SECRET.search(name) and isinstance(value, str) and len(value.strip()) >= 4 and not _is_a_word(value.strip()))


def _settings() -> Iterator[Mapping[str, Any]]:
    """Of this process, of ``trader.yaml``, and of the ``.env`` that the gateway logs in with."""
    import trader
    import yaml
    from trader.container import default_config_path
    yield os.environ
    try:
        stated = yaml.safe_load(Path(os.environ.get('TRADER_CONFIG') or default_config_path()).expanduser().read_text())
        yield stated if isinstance(stated, dict) else {}
    except (OSError, ValueError, yaml.YAMLError):
        pass
    try:
        lines = (Path(trader.__file__).parents[1] / '.env').read_text().splitlines()
        yield {name.strip(): value.strip().strip('\'"') for name, given, value in (line.partition('=') for line in lines) if given and not name.lstrip().startswith('#')}
    except (OSError, ValueError):
        pass


def _names() -> Tuple[Set[str], Set[str]]:
    """The login, where it is not a word of the texts that go out themselves, and full names."""
    from trader.triggers.briefing import WORDS
    full: Set[str] = set()
    try:
        login = getpass.getuser()
    except (KeyError, OSError):                              # a container whose user has no name
        login = ''
    try:
        import pwd
        full.add(pwd.getpwuid(os.getuid()).pw_gecos.partition(',')[0])
    except (ImportError, KeyError):
        pass
    try:
        full.add(subprocess.run(['git', 'config', '--global', 'user.name'], capture_output=True, text=True, timeout=5).stdout.strip())
    except (OSError, subprocess.SubprocessError):
        pass
    a_word = len(login) < 4 or login.lower() in _LOGINS or re.search(rf'(?<!\w){re.escape(login)}(?!\w)', WORDS, re.IGNORECASE)
    return (set() if a_word else {login}), {name.strip() for name in full if ' ' in name.strip() and name.strip().lower() not in ('system administrator',)}


def _known() -> _Known:
    """Read again when a setting has changed: a runner lives for days, and a key is given anew."""
    return _known_of(tuple(sorted({value for settings in _settings() for value in _values(settings)})))


@functools.lru_cache(maxsize=2)
def _known_of(values: Tuple[str, ...]) -> _Known:
    logins, full = _names()

    def either(values: Any) -> str:
        return '|'.join(re.escape(value) for value in sorted(values, key=len, reverse=True))
    try:
        at = re.escape(getpass.getuser())
    except (KeyError, OSError):
        at = 'nobody'
    secrets = either(values)
    return _Known(re.compile(rf'(?<![A-Za-z0-9])(?:{secrets})(?![A-Za-z0-9])' if secrets else r'(?!)'),
                  re.compile('|'.join(filter(None, [rf'(?<!\w){at}@[\w.-]+', rf'(?<!\w)(?:{either(logins)})(?!\w)' if logins else '',
                                                    rf'(?<!\w)(?i:{either(full)})(?!\w)' if full else '']))), str(Path.home()))


def _account(found: Any) -> str:
    return '<paper account>' if found[1] else '<live account>'


def without(text: str) -> str:
    known = _known()
    text = _ARGUMENT.sub(r'\1<not shown>', text)
    text = known.values.sub(lambda found: _account(match) if (match := _ACCOUNT.fullmatch(found[0])) else '<not shown>', text)
    text = _ACCOUNT.sub(_account, text)
    if known.home != '/':
        text = text.replace(known.home, '~')
    return known.names.sub('<a person>', _ADDRESS.sub('<an address>', _HOME.sub('~', text)))


def written(what: str, text: str) -> str:
    """Words of a person that an LLM is to act on: they are given as they are, or not at all. Of an instruction that
    something was taken out of nobody knows what it still says."""
    if without(text) != text:
        raise ValueError(f'{what} would tell an LLM an account number, a login, a key, an address, a home directory or a name: write it without. It would read: {without(text)[:200]!r}')
    return text


def stripped(document: Any) -> Any:
    """The same of every text in a document, before it is written as JSON. A number stays the number that it is."""
    if isinstance(document, str):
        return without(document)
    if isinstance(document, dict):
        return {(without(key) if isinstance(key, str) else key): stripped(value) for key, value in document.items()}
    if isinstance(document, (list, tuple)):
        return [stripped(each) for each in document]
    return document


def answer(text: str) -> str:
    """The answer of a command: a document stays one, whatever is taken out of it."""
    try:
        document = json.loads(text)
    except ValueError:
        return without(text)
    clean = stripped(document)
    return text if clean == document else json.dumps(clean, ensure_ascii=False)
