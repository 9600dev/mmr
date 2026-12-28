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
from typing import Any, Dict, Iterator, Mapping, NamedTuple, Optional, Pattern, Set, Tuple, cast

# As IBKR writes them: U1234567, a paper one DU1234567 or DUA123456, F and I of advisors. Not an ISIN (US and ten digits).
_ACCOUNT = re.compile(r'(?<![A-Za-z0-9])(D?)[UFI][A-Z]?\d{5,9}(?![A-Za-z0-9])')
_ADDRESS = re.compile(r'[\w.+-]+@[\w-]+(?:\.[\w-]+)*\.[A-Za-z]{2,}')
_HOME = re.compile(r'''/(?:Users|home)/(?:[^/\s"'\\:,;)]|\\u[0-9a-fA-F]{4})+''')
# A whole word of a shell, however it is quoted: 'it'"'"'s one'.
_ARGUMENT = re.compile(r'''(--[\w-]*(?:key|token|password|secret)[=\s]+)(?!<not shown>)(?:"(?:[^"\\]|\\.)*"|'[^']*'|\\.|[^\s'"\\])+''', re.IGNORECASE)
_NEVER = re.compile(r'passw|secret|(?:^|_)token$|api_?key|approver_?key|credential', re.IGNORECASE)       # fields whose value is told to nobody
MOST = 20_000_000                        # bytes of an answer that are looked through
_SECRET = re.compile(r'account|passw|user_?id|user_?name|login|(?:^|_)key(?:$|_)|api_?key|token|secret|credential', re.IGNORECASE)
# Values of such settings that say nothing of anybody (`trader` is the password that docker-compose.yml gives VNC where none is stated), and logins that are nobody's name.
_WORDS = frozenset('none null true false yes disabled enabled default paper live local changeme password secret token success message data title error status trader'.split())
_FIELD = re.compile(r'[A-Za-z_]+')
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
    """Every one of them. A number of four digits is one that stands in every other text."""
    return (value.strip() for name, value in settings.items() if _SECRET.search(name) and isinstance(value, str) and len(value.strip()) >= (6 if value.strip().isdigit() else 4)
            and value.strip().lower() not in _WORDS)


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


def _known(strict: bool = False) -> _Known:
    """Read again when a setting has changed: a runner lives for days, and a key is given anew. ``strict``: a password
    that is a word of the trade is one as well, for a text that can be written anew."""
    return _known_of(tuple(sorted({value for settings in _settings() for value in _values(settings) if strict or not _is_a_word(value)})))


@functools.lru_cache(maxsize=4)
def _known_of(values: Tuple[str, ...]) -> _Known:
    logins, full = _names()

    def either(some: Any) -> str:
        return '|'.join(re.escape(value) for value in sorted(some, key=len, reverse=True))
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


def without(text: str, known: Optional[_Known] = None) -> str:
    known = known or _known()
    text = _ARGUMENT.sub(r'\1<not shown>', text)
    text = known.values.sub(lambda found: _account(match) if (match := _ACCOUNT.fullmatch(found[0])) else '<not shown>', text)
    text = _ACCOUNT.sub(_account, text)
    if known.home != '/':
        text = text.replace(known.home, '~')
    return known.names.sub('<a person>', _ADDRESS.sub('<an address>', _HOME.sub('~', text)))


def written(what: str, text: str) -> str:
    """Words of a person that an LLM is to act on: they are given as they are, or not at all. Of an instruction that
    something was taken out of nobody knows what it still says."""
    if (left := without(text, _known(strict=True))) != text:
        raise ValueError(f'{what} would tell an LLM an account number, a login, a password, a key, an address, a home directory or a name: write it without. It would read: {left[:200]!r}')
    return text


def stripped(document: Any) -> Any:
    """The same of every text in a document, before it is written as JSON. A number stays the number that it is, and the name of a field its name."""
    known, seen = _known(), cast(Dict[str, str], {})                               # the settings are read once for a document, and a text that comes six thousand times is looked at once

    def clean(text: str) -> str:
        if text not in seen:
            seen[text] = without(text, known)
        return seen[text]

    def field(name: Any) -> Any:                             # the name of a field stays, but one can be that of an agent, and an agent that of a person
        return name if not isinstance(name, str) else known.names.sub('<a person>', name) if _FIELD.fullmatch(name) else clean(name)

    def of(value: Any) -> Any:
        if isinstance(value, str):
            return clean(value)
        if isinstance(value, dict):
            return {field(name): '<not shown>' if isinstance(name, str) and each and isinstance(each, (str, int, float)) and _NEVER.search(name) else of(each) for name, each in value.items()}
        if isinstance(value, (list, tuple)):
            return [of(each) for each in value]
        return value
    return of(document)


def answer(text: str) -> str:
    """The answer of a command: a document stays one, whatever is taken out of it."""
    try:
        document = json.loads(text)
    except ValueError:
        return without(text)
    clean = stripped(document)
    return text if clean == document else json.dumps(clean, ensure_ascii=False)
