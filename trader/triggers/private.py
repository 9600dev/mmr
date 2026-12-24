"""What no LLM is given: account numbers, logins, passwords, keys, addresses, and the name of the person at this machine.

Everything that MMR hands to a called LLM goes through here: the whole prompt, and every answer of its
one tool. What it needs of an account number is which kind of account it is, and that stands in its place.
"""

from __future__ import annotations

import functools
import getpass
import os
import re
from pathlib import Path
from typing import Any, Mapping, Pattern, Tuple

# As IBKR writes them: U1234567, a paper one DU1234567 or DUA123456, F and I of advisors. Not an ISIN (US and ten digits).
_ACCOUNT = re.compile(r'(?<![A-Za-z0-9])(D?)[UFI][A-Z]?\d{5,9}(?![A-Za-z0-9])')
_ADDRESS = re.compile(r'[\w.+-]+@[\w-]+(?:\.[\w-]+)*\.[A-Za-z]{2,}')
_HOME = re.compile(r'''/(?:Users|home)/(?:[^/\s"'\\:,;)]|\\u[0-9a-fA-F]{4})+''')
_SECRET = re.compile(r'account|password|passwd|userid|username|login|api_?key|token|secret', re.IGNORECASE)


def _values(settings: Mapping[str, Any]) -> Tuple[str, ...]:
    """Of settings with such a name. A value without a digit may be a word (``token: none``), and is one that stands in every text."""
    return tuple(value for name, value in settings.items()
                 if _SECRET.search(name) and isinstance(value, str) and len(value) >= 6 and re.search(r'\d', value))


@functools.lru_cache(maxsize=1)
def _of_this_machine() -> Tuple[Pattern[str], str, Pattern[str]]:
    import yaml
    from trader.container import default_config_path
    try:
        stated = yaml.safe_load(Path(os.environ.get('TRADER_CONFIG') or default_config_path()).expanduser().read_text())
    except (OSError, ValueError, yaml.YAMLError):
        stated = None
    known = {*_values(stated if isinstance(stated, dict) else {}), *_values(os.environ)}
    try:
        who = getpass.getuser()
    except (KeyError, OSError):                              # a container whose user has no name
        who = 'nobody'
    return (re.compile('|'.join(re.escape(value) for value in sorted(known, key=len, reverse=True)) or r'(?!)'), str(Path.home()),
            re.compile(rf'(?<!\w){re.escape(who)}@[\w.-]+'))


def _account(found: Any) -> str:
    return '<paper account>' if found[1] else '<live account>'


def without(text: str) -> str:
    known, home, at = _of_this_machine()
    text = known.sub(lambda found: _account(match) if (match := _ACCOUNT.fullmatch(found[0])) else '<not shown>', text)
    text = _ACCOUNT.sub(_account, text)
    if home != '/':
        text = text.replace(home, '~')
    return at.sub('<a person>', _ADDRESS.sub('<an address>', _HOME.sub('~', text)))


def stripped(document: Any) -> Any:
    """The same of every text in a document, before it is written as JSON."""
    if isinstance(document, str):
        return without(document)
    if isinstance(document, dict):
        return {(without(key) if isinstance(key, str) else key): stripped(value) for key, value in document.items()}
    if isinstance(document, (list, tuple)):
        return [stripped(each) for each in document]
    return document
