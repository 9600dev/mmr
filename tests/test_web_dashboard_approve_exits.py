"""The dashboard's Approve button and exits: what reaches the broker (BUG-342).

The dashboard's approve route now reads one more field of the reply
(``warnings``: the working exits the approved order cancelled) and adds it to
the message it shows. That is a report made AFTER ``MMR.approve`` has
answered; it must not change one order or one cancel.

Each scenario here is an EXIT approved on the page, in the states the change
newly reports on (an exit that replaced a working stop; a position-crossing
order whose closing part went out), and beside them the plain ones. It is run
twice over the stack ``tests/test_approve_exit_orders.py`` builds - the real
SDK, proposal store, ``TraderServiceApi`` and ``Trader`` (order lock, intent
journal, position-crossing split, reduction coordination, placement
chokepoint) over a broker that acknowledges and never fills: once through the
dashboard's route, once through ``MMR.approve`` called directly, which is all
the route did before. What the broker received (every order and every cancel,
in order), the proposal rows and the orders left working must be the same in
both, and equal to the values written out below.

``test_what_the_broker_receives`` asserts nothing about the page, so it passes
on the tree before the change as well, and records what it saw
(``record_property('trace', ...)``, visible with ``--junitxml``): the two
trees' traces can be laid side by side. What the page says is asserted
separately, in ``test_what_the_page_says``.
"""
from __future__ import annotations

from urllib.parse import parse_qs, urlsplit

import pytest
from fastapi.testclient import TestClient

import web.app as webapp
from test_approve_exit_orders import Stack, _trace, cancelled, placed

STRATEGY = 'orb_audit'
STOP_WORDS = ('cancelled working STP SELL {quantity} AUDIT stop 8 (order 1) — '
              'reducing orders may not exceed the position')


def _stop(quantity, owner=''):
    return placed(1, 'SELL', 'STP', quantity, stop=8.0, tif='GTC', owner=f'{owner}|mmr:protective-*')


# name -> (held, a working stop (quantity, owner) or None, the proposal, the gate is there,
#          what the broker receives, the rows afterwards, the orders left working,
#          the page's message)
EXITS = {
    'a plain close': (
        100, None, dict(action='SELL', quantity=100), True,
        [placed(1, 'SELL', 'MKT', 100)],
        [[1, 'SELL', 'EXECUTED', [1]]], [1],
        '#1 approved & submitted'),
    'a partial close': (
        100, None, dict(action='SELL', quantity=40), True,
        [placed(1, 'SELL', 'MKT', 40)],
        [[1, 'SELL', 'EXECUTED', [1]]], [1],
        '#1 approved & submitted'),
    # The measured case of BUG-342: 100 held, a stop for the 100, SELL 40
    # approved - the stop is cancelled and 60 shares are left with none.
    'a partial close beside a working stop': (
        100, (100, ''), dict(action='SELL', quantity=40), True,
        [_stop(100), cancelled(1), placed(2, 'SELL', 'MKT', 40)],
        [[1, 'SELL', 'EXECUTED', [2]]], [2],
        '#1 approved & submitted. Replaced: ' + STOP_WORDS.format(quantity=100)),
    'the closing part of a position-crossing order whose opening part is refused, beside a stop': (
        2, (2, ''), dict(action='SELL', quantity=3), False,
        [_stop(2), cancelled(1), placed(2, 'SELL', 'MKT', 2)],
        [[1, 'SELL', 'FAILED', [2]]], [2],
        '#1 approve failed: PARTIAL: flip split: reduction 2 submitted, but the opening remainder of 1 '
        'was refused: risk gate unavailable — refusing exposure-increasing order (fail-closed; exit-class '
        'orders are exempt). Replaced: ' + STOP_WORDS.format(quantity=2)),
    "a strategy's close beside that strategy's stop": (
        100, (100, STRATEGY), dict(action='SELL', quantity=100, metadata={'strategy': STRATEGY}), True,
        [_stop(100, STRATEGY), cancelled(1), placed(2, 'SELL', 'MKT', 100, owner=f'{STRATEGY}|mmr:proposal:1')],
        [[1, 'SELL', 'EXECUTED', [2]]], [2],
        '#1 approved & submitted. Replaced: ' + STOP_WORDS.format(quantity=100)),
}


@pytest.fixture
def stacks(tmp_path):
    made = []

    def make(name, **kwargs) -> Stack:
        folder = tmp_path / name
        folder.mkdir()
        made.append(Stack(folder, **kwargs))
        return made[-1]

    yield make
    for one in made:
        one.close()


def _prepared(stacks, where, name) -> tuple[Stack, int]:
    held, stop, proposal, gate, *_ = EXITS[name]
    s = stacks(where, held=held)
    if stop is not None:
        quantity, owner = stop
        s.working_stop(quantity, owner=owner)
    proposal_id = s.propose(**proposal)
    if not gate:
        s.server.risk_gate = None          # nothing can authorise an opening remainder
    return s, proposal_id


def _approved_on_the_page(monkeypatch, s: Stack, proposal_id: int) -> str:
    """Press the dashboard's Approve button for ``proposal_id``; the message it answers with."""
    monkeypatch.setattr(webapp, '_mmr', s.sdk)
    monkeypatch.setattr(webapp, '_get_mmr', lambda: s.sdk)
    monkeypatch.setattr(webapp, '_ACCESS_TOKEN', '')
    response = TestClient(webapp.app).post(
        f'/proposals/{proposal_id}/approve', data={'csrf_token': webapp._CSRF_TOKEN}, follow_redirects=False)
    assert response.status_code == 303
    return parse_qs(urlsplit(response.headers['location']).query)['flash'][0]


@pytest.mark.parametrize('name', list(EXITS))
def test_what_the_broker_receives(stacks, monkeypatch, record_property, name):
    """An exit approved on the page sends what ``MMR.approve`` sends, and no more."""
    *_, wire, rows, working, _said = EXITS[name]
    page, page_id = _prepared(stacks, 'page', name)
    direct, direct_id = _prepared(stacks, 'direct', name)

    _approved_on_the_page(monkeypatch, page, page_id)
    reply = direct.sdk.approve(direct_id)

    _trace(record_property, page.wire, rows=page.rows(), working=page.working(),
           direct=dict(wire=direct.wire, rows=direct.rows(), working=direct.working(),
                       success=reply.is_success(), replaced=list(reply.warnings or [])))
    assert page.wire == direct.wire == wire
    assert page.rows() == direct.rows() == rows
    assert page.working() == direct.working() == working


@pytest.mark.parametrize('name', list(EXITS))
def test_what_the_page_says(stacks, monkeypatch, name):
    """...and the page names the working exits that order cancelled, in the
    words of the trader's reply; with none cancelled the message is what it was."""
    *_, said = EXITS[name]
    page, page_id = _prepared(stacks, 'page', name)

    assert _approved_on_the_page(monkeypatch, page, page_id) == said
