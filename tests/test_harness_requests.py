"""``scripts/harness_requests.py`` says what kind of thing is in a request of a harness, and never the thing."""

import json

import pytest

from scripts import harness_requests as script


@pytest.mark.parametrize('text, says, status', [
    ('hello', 'nothing of this person', 0), ('of DUX0000001 at /Users/somebody/x', 'FOUND a number of an account (1 times); a home directory (1 times)', 1), ('mail a@example.com', 'FOUND an address (1 times)', 1)])
def test_what_it_prints(monkeypatch, capsys, text, says, status):
    monkeypatch.setattr(script.shutil, 'which', lambda name: name)
    monkeypatch.setattr(script, 'recorded', lambda _name: [('/v1/messages', json.dumps({'tools': [{'name': 'mmr'}], 'messages': [text]}))])
    monkeypatch.setattr(script, 'of_this_person', lambda: {})
    assert script.main(['claude']) == status
    said = capsys.readouterr().out
    assert says in said and 'tools: mmr' in said and 'DUX0000001' not in said and 'somebody' not in said and 'example' not in said


@pytest.mark.parametrize('installed, asked, status', [(False, ['codex'], 2), (False, [], 0), (True, ['codex'], 2)])
def test_what_was_not_looked_at_is_no_good_news(monkeypatch, capsys, installed, asked, status):
    monkeypatch.setattr(script.shutil, 'which', lambda name: name if installed else None)
    monkeypatch.setattr(script, 'recorded', lambda _name: [])
    assert script.main(asked) == status and 'NOT CHECKED' in capsys.readouterr().out
