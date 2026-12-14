"""Operator sizing settings must round-trip through the selected config directory."""
import os
from pathlib import Path

import yaml

from trader.trading.position_sizing import PositionSizingConfig


def test_default_save_and_load_use_selected_operator_config_directory(tmp_path, monkeypatch):
    from trader import container

    selected_config_dir = tmp_path / 'operator-config'
    selected_config_dir.mkdir()
    working_directory = Path.cwd()
    assert selected_config_dir != working_directory
    fallback_path = working_directory / 'position_sizing.yaml'
    fallback_before = fallback_path.read_bytes() if fallback_path.exists() else None
    # Neither public method receives an explicit path. The user's real config
    # discovery/copy routine is never called by this test.
    monkeypatch.setattr(container, 'ensure_config_dir', lambda: selected_config_dir)
    config = PositionSizingConfig(
        base_position_usd=875.0,
        max_position_usd=2500.0,
        max_position_pct=0.02,
        max_positions=3,
        risk_level='conservative',
        volatility_adjustment=False,
    )

    try:
        config.save()

        saved_path = selected_config_dir / 'position_sizing.yaml'
        assert saved_path.is_file()
        saved = yaml.safe_load(saved_path.read_text())
        assert saved['base_position_usd'] == 875.0
        assert saved['risk_level'] == 'conservative'
        assert saved['volatility_adjustment'] is False

        # The loaded settings must come from disk, rather than the object that
        # was just saved or the built-in defaults.
        config.base_position_usd = 9999.0
        loaded = PositionSizingConfig.load()
        assert loaded.base_position_usd == 875.0
        assert loaded.max_position_usd == 2500.0
        assert loaded.max_position_pct == 0.02
        assert loaded.max_positions == 3
        assert loaded.risk_level == 'conservative'
        assert loaded.volatility_adjustment is False
        assert Path.cwd() == working_directory
        assert (fallback_path.read_bytes() if fallback_path.exists() else None) == fallback_before
    finally:
        # A failing implementation/mutant must not leave an operator file
        # changed. Keeping cwd stable also lets mutmut locate its source tree.
        fallback_after = fallback_path.read_bytes() if fallback_path.exists() else None
        if fallback_after != fallback_before:
            if fallback_before is None:
                fallback_path.unlink()
            else:
                fallback_path.write_bytes(fallback_before)


def test_default_save_with_no_replaced_look_up_lands_in_the_test_runs_scratch_directory():
    """The test above is kept out of the operator's live ``~/.config/mmr`` by replacing ONE
    function, which the sizing code happens to look up at the moment of the call. With that
    replacement taken away the save must still not land there (BUG-452): under pytest the
    configuration directory is the scratch one ``tests/conftest.py`` names.

    The path is judged BEFORE anything is saved, so a tree without the override fails here
    and writes nothing."""
    import config_dir_guard
    from trader.trading import position_sizing

    live = Path(config_dir_guard.guarded_directory()).resolve()
    scratch = Path(os.environ[config_dir_guard.CONFIG_DIR_ENV]).resolve()
    target = position_sizing._default_path().resolve()
    assert target == scratch / 'position_sizing.yaml'
    assert live != target.parent and live not in target.parents

    before = target.read_bytes() if target.exists() else None
    try:
        PositionSizingConfig(base_position_usd=875.0, max_positions=3).save()
        saved = yaml.safe_load(target.read_text())
        assert saved['base_position_usd'] == 875.0 and saved['max_positions'] == 3
        assert PositionSizingConfig.load().base_position_usd == 875.0
        assert config_dir_guard.changes() == []          # the live directory is as it was
    finally:
        # The scratch directory is the whole session's: later tests read the template.
        if before is None:
            target.unlink(missing_ok=True)
        else:
            target.write_bytes(before)
