"""``mmr proposals show N`` can check the conId the proposal is pinned to.

Found on the paper stack on 2026-12-20 and seen again on 2026-12-21: the
review block's ``con_id_check`` read

    not checked: the local catalogue could not be asked what conId 4036812 is
    (Not connected. Call .connect() first.)

for every proposal, with trader_service running. The check asks
trader_service's catalogue what the pinned conId is
(``MMR._pinned_conid_review``), and ``proposals`` is one of the command line's
local commands: ``main`` never connected the SDK for it. The field the
operator is told to read before approving - a conId the CALLER pins is not
checked at ``propose`` - therefore said nothing, and a pin that names another
instrument was not shown as ``DIFFERS``.

``main`` now connects for ``proposals show``, as it does for ``propose``,
``session`` and ``reject``. The listing and ``proposals expire`` read no
catalogue and stay local. With trader_service down the command still shows
the proposal: the field then says why it could not check, and the command
prints no connection warning of its own.
"""
from __future__ import annotations

import json

import pytest

from agent_surface_harness import (RecordingSdk, no_role_from_the_shell,  # noqa: F401 (fixture)
                                   run_mmr)
from agent_surface_harness import nothing_leaves_the_process  # noqa: F401 (fixture: a test starts no process)
from approve_pipeline_fakes import AMD, CATALOGUE, FX, NVDA, RecordingRpc, make_sdk

DETAIL = {'id': 3, 'symbol': 'AMD', 'action': 'BUY', 'status': 'PENDING',
          'trusted': {'symbol': 'AMD', 'con_id': 4391, 'con_id_check': 'names AMD'},
          'untrusted': {'reasoning': '', 'thesis': '', 'source': 'manual', 'metadata': {}}}


def _connects(sdk: RecordingSdk) -> list:
    return [call.kwargs for call in sdk.calls if call.name == 'connect']


# --------------------------------------------------------------------------- which action connects

@pytest.mark.parametrize('argv', [['proposals', 'show', '3'], ['--json', 'proposals', 'show', '3']],
                         ids=['for people', '--json'])
def test_proposals_show_connects_to_trader_service_before_it_builds_the_review_block(argv):
    sdk = RecordingSdk(proposal_detail=DETAIL)

    result = run_mmr(argv, sdk)

    assert _connects(sdk) == [{'probe': True}]
    order = [call.name for call in sdk.calls if call.name in ('connect', 'proposal_detail')]
    assert order == ['connect', 'proposal_detail']
    assert 'names AMD' in result.flat and result.returncode == 0


@pytest.mark.parametrize('argv', [['proposals'], ['proposals', '--all'], ['proposals', 'expire', '--dry-run']],
                         ids=['the listing', 'every status', 'expire'])
def test_the_other_proposals_actions_stay_local(argv):
    sdk = RecordingSdk(proposals=[], expire_proposals=[])

    run_mmr(argv, sdk)

    assert _connects(sdk) == []


# --------------------------------------------------------------------------- trader_service is down

class _Down(RecordingSdk):
    def connect(self, probe: bool = False):
        super().connect(probe=probe)
        raise ConnectionError('trader_service is not reachable at 127.0.0.1:42001')


@pytest.mark.parametrize('json_mode', [False, True], ids=['for people', '--json'])
def test_with_the_service_down_the_proposal_is_still_shown_and_nothing_else_is_printed(json_mode):
    unchecked = 'not checked: the local catalogue could not be asked what conId 4391 is (trader_service is not reachable)'
    detail = dict(DETAIL, trusted=dict(DETAIL['trusted'], con_id_check=unchecked))
    sdk = _Down(proposal_detail=detail)

    result = run_mmr((['--json'] if json_mode else []) + ['proposals', 'show', '3'], sdk)

    assert result.returncode == 0
    assert 'not checked: the local catalogue could not be asked' in result.flat
    # The review block says why; the command adds no warning of its own.
    assert 'Some commands may fail' not in result.flat
    assert 'could not connect to trader_service' not in result.flat
    if json_mode:
        json.loads(result.stdout[result.stdout.index('{'):])


def test_propose_still_warns_when_the_service_is_down():
    """The commands that connected before say what they said."""
    sdk = _Down(propose=(7, None, None), proposal_detail=None)

    result = run_mmr(['propose', 'AMD', 'BUY', '--market', '--quantity', '1'], sdk)

    assert 'could not connect to trader_service' in result.flat


# --------------------------------------------------------------------------- what the connected check says

@pytest.fixture
def desk(tmp_path):
    return make_sdk(str(tmp_path / 'proposals.duckdb'), RecordingRpc(CATALOGUE, fx=dict(FX)))


def test_on_a_connected_sdk_the_check_names_the_instrument(desk):
    proposal_id, _, _ = desk.propose('AMD', 'BUY', quantity=10)

    assert desk.proposal_detail(proposal_id)['trusted']['con_id_check'] == 'names AMD'


def test_on_a_connected_sdk_a_pin_that_names_another_instrument_is_shown_as_differs(desk):
    proposal_id, _, _ = desk.propose('AMD', 'BUY', quantity=10, metadata={'con_id': NVDA.con_id})

    assert desk.proposal_detail(proposal_id)['trusted']['con_id_check'] == (
        f'DIFFERS: conId {NVDA.con_id} is NVDA STK USD')
    assert AMD.con_id != NVDA.con_id
